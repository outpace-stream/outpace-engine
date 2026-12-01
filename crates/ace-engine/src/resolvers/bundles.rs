//! Bundle sources (#615, `docs/protocol/open-resolver-v1.md` §6): bundle files read as
//! resolution sources, from `file://` entries in `OUTPACE_RESOLVERS` and from the bundles
//! imported with `outpace descriptors import`.
//!
//! A file is validated as a whole, in one streaming pass, when it is first used and again
//! whenever it changes (size, modification time or inode). Only an index of entry offsets stays
//! in memory; each lookup reads and decodes the one matching line and checks it again, exactly
//! as an answer from a resolver ([`ace_resolve::Checker`]). A file that is malformed in any way
//! answers nothing. Bundle answers carry the provenance `bundle` and never enter the
//! catalog-only stores.
//!
//! Imported bundles live in `<data dir>/bundles/`, one file per import. The file name records
//! how the user imported it: the expected signer (or `unsigned`) and whether it is trusted for
//! content ids. An import replaces any earlier import of the same file, in either trust mode,
//! and a signed import replaces the earlier import by the same signer unless it is older.

use super::{Miss, Relayed, Resolver, Resolvers, TransportRules};
use ace_resolve::bundle::{self, BundleError, Index};
use ace_resolve::record::RecordSet;
use ace_resolve::{Name, Outcome, Refused, SourceTrust, Vouch};
use std::fmt;
use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::SystemTime;

/// The imported bundles' directory under the data directory.
pub const IMPORTED_SUBDIR: &str = "bundles";
/// Most bundles the imported store holds.
pub const MAX_IMPORTED: usize = 8;
const SIGNED_PREFIX: &str = "signed-";
const UNSIGNED_PREFIX: &str = "unsigned-";
const ATTESTED_ONLY: &str = ".attested-only";
/// Held while an import lists, writes and removes files in the store.
const IMPORT_LOCK: &str = ".import.lock";
/// Read buffer for a validating pass.
const READ_BUFFER: usize = 64 * 1024;

/// One bundle file and how the user trusts it.
#[derive(Clone, PartialEq, Eq)]
pub struct BundleConfig {
    pub(crate) path: PathBuf,
    /// The key the bundle must be signed by. Without one, its entries have "unsigned bundle"
    /// provenance, signed or not.
    pub(crate) signer: Option<[u8; 32]>,
    pub(crate) trust: SourceTrust,
}

impl fmt::Debug for BundleConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BundleConfig")
            .field("signer", &self.signer.map(|key| hex::encode(&key[..4])))
            .field("vouches", &self.trust.vouches)
            .field("pinned", &self.trust.pinned.as_ref().map(|keys| keys.len()))
            .finish_non_exhaustive()
    }
}

impl BundleConfig {
    pub fn signer(&self) -> Option<[u8; 32]> {
        self.signer
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Whether the user trusts this bundle for content ids on its own.
    pub fn vouches(&self) -> bool {
        self.trust.vouches
    }
}

/// What identifies one version of a file: a change to any of these means it must be
/// validated again. Every entry read is also compared with the digest its scan recorded
/// ([`bundle::Located::matches`]), so a change this misses is still caught.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Stamp {
    len: u64,
    modified: Option<SystemTime>,
    /// Inode and status-change time on unix: the change time cannot be set back from user
    /// space.
    inode: u64,
    changed: (i64, i64),
}

impl Stamp {
    fn of(metadata: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        let (inode, changed) = {
            use std::os::unix::fs::MetadataExt;
            (metadata.ino(), (metadata.ctime(), metadata.ctime_nsec()))
        };
        #[cfg(not(unix))]
        let (inode, changed) = (0, (0, 0));
        Self {
            len: metadata.len(),
            modified: metadata.modified().ok(),
            inode,
            changed,
        }
    }
}

/// A validated file: its index, and the open handle entries are read through, so a file
/// replaced after validation is never read under the old index.
struct Opened {
    stamp: Stamp,
    file: File,
    index: Index,
}

#[derive(Default)]
struct FileState {
    opened: Option<Opened>,
    /// The file version whose failure was last logged, so each failure is logged once.
    logged: Option<Option<Stamp>>,
}

/// One bundle file of a source, with its validated index.
pub(crate) struct BundleFile {
    pub(crate) config: BundleConfig,
    state: Mutex<FileState>,
}

/// One file's answer to a lookup.
pub(crate) enum Lookup {
    /// The entry, and the bundle's `created` time.
    Found(Box<RecordSet>, Option<u64>),
    Absent,
    Unavailable,
}

impl BundleFile {
    pub(crate) fn new(config: BundleConfig) -> Self {
        Self {
            config,
            state: Mutex::default(),
        }
    }

    /// Look `name` up, validating the file first if it is new or changed. Blocking.
    fn lookup(&self, source: usize, file: usize, name: &Name, now: u64) -> Lookup {
        let mut state = self.state.lock().unwrap();
        let stamp = match std::fs::metadata(&self.config.path) {
            Ok(metadata) => Stamp::of(&metadata),
            Err(error) => {
                state.opened = None;
                log_once(
                    &mut state,
                    None,
                    source,
                    file,
                    &format!("cannot be read: {}", error.kind()),
                );
                return Lookup::Unavailable;
            }
        };
        if state.opened.as_ref().map(|opened| opened.stamp) != Some(stamp) {
            state.opened = None;
            match self.open(now) {
                Ok(opened) => {
                    crate::alog!(
                        "[bundle] source={source} file={file} validated: entries={} signature={}",
                        opened.index.len(),
                        signature_label(&opened.index, self.config.signer)
                    );
                    state.logged = None;
                    state.opened = Some(opened);
                }
                Err(error) => {
                    log_once(
                        &mut state,
                        Some(stamp),
                        source,
                        file,
                        &format!("is rejected as a whole: {error}"),
                    );
                    return Lookup::Unavailable;
                }
            }
        }
        let opened = state.opened.as_mut().expect("opened above");
        let Some(located) = opened.index.locate(name) else {
            return Lookup::Absent;
        };
        let mut line = vec![0; located.len as usize];
        let read = opened
            .file
            .seek(SeekFrom::Start(located.offset))
            .and_then(|_| opened.file.read_exact(&mut line));
        match read.map(|()| bundle::read_entry(&located, &line, name)) {
            Ok(Ok(Some(set))) => Lookup::Found(Box::new(set), opened.index.created),
            // An index key shared by another name: this file has no entry for `name`.
            Ok(Ok(None)) => Lookup::Absent,
            _ => {
                // Changed under the handle: validate it again on the next lookup.
                state.opened = None;
                Lookup::Unavailable
            }
        }
    }

    fn open(&self, now: u64) -> Result<Opened, BundleError> {
        let io = |error: io::Error| BundleError::Io(error.kind());
        let file = File::open(&self.config.path).map_err(io)?;
        let metadata = file.metadata().map_err(io)?;
        if !metadata.is_file() {
            return Err(BundleError::Io(io::ErrorKind::InvalidInput));
        }
        if metadata.len() > bundle::MAX_FILE_BYTES {
            return Err(BundleError::FileTooLarge);
        }
        let index = bundle::scan(
            BufReader::with_capacity(READ_BUFFER, &file),
            &TransportRules,
            now,
            self.config.signer.as_ref(),
        )?;
        Ok(Opened {
            stamp: Stamp::of(&metadata),
            file,
            index,
        })
    }
}

fn log_once(state: &mut FileState, stamp: Option<Stamp>, source: usize, file: usize, what: &str) {
    if state.logged == Some(stamp) {
        return;
    }
    state.logged = Some(stamp);
    crate::alog!(
        "[bundle] source={source} file={file} {what}; it answers nothing until it changes"
    );
}

fn signature_label(index: &Index, signer: Option<[u8; 32]>) -> String {
    match (signer, index.signed_by) {
        (Some(key), _) => format!("signer:{}", hex::encode(&key[..4])),
        (None, Some(_)) => "present-not-expected".to_owned(),
        (None, None) => "none".to_owned(),
    }
}

/// Resolve `name` through `resolver`'s bundle files, in order: the first answer that passes
/// every check and has a voucher wins.
pub(super) async fn resolve(
    resolver: &Resolver,
    resolvers: &Resolvers,
    name: &Name,
) -> Outcome<Relayed, Miss> {
    let now = (resolvers.clock)();
    let files = std::sync::Arc::clone(&resolver.files);
    let source = resolver.label;
    let requested = name.clone();
    // Held by the blocking read until it ends, even if this lookup is dropped meanwhile.
    let Ok(permit) = std::sync::Arc::clone(&resolvers.bundle_work)
        .acquire_owned()
        .await
    else {
        return Outcome::Unavailable(Miss("bundle lookup failed"));
    };
    let lookups = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        files
            .iter()
            .enumerate()
            .map(|(index, file)| file.lookup(source, index + 1, &requested, now))
            .collect::<Vec<_>>()
    })
    .await;
    let Ok(lookups) = lookups else {
        return Outcome::Unavailable(Miss("bundle lookup failed"));
    };
    let mut miss = None;
    for (index, (file, lookup)) in resolver.files.iter().zip(lookups).enumerate() {
        let (set, created) = match lookup {
            Lookup::Found(set, created) => (set, created),
            Lookup::Absent => continue,
            Lookup::Unavailable => {
                miss = Some(Miss("bundle unavailable"));
                continue;
            }
        };
        // Past `created` plus 30 days the bundle no longer vouches on its own (spec §6.3);
        // an attestation by a trusted key still can. With pinned attesters the bundle never
        // vouches on its own anyway (a pinned attestation is required), so they stay in force.
        let expired_vouch;
        let trust = if bundle::vouches_at(created, now) || file.config.trust.pinned.is_some() {
            &file.config.trust
        } else {
            expired_vouch = SourceTrust {
                vouches: false,
                ..file.config.trust.clone()
            };
            &expired_vouch
        };
        match resolvers
            .checker
            .accept(name, &set, &TransportRules, now, trust)
        {
            Ok(accepted) => {
                log_answer(source, index + 1, &file.config, &set, accepted.vouch);
                // A relay (#614) tells its clients they may reuse a bundle answer briefly, but
                // never keeps it itself: deleting a bundle must revoke its answers at once, and
                // a kept copy could be served stale after that.
                let ttl = accepted.checked.cap_ttl(RELAY_TTL.as_secs(), now);
                return Outcome::Found(Relayed {
                    set: *set,
                    vouch: accepted.vouch,
                    ttl: std::time::Duration::from_secs(ttl),
                    storable: false,
                    stale: false,
                    stale_window: None,
                });
            }
            // Not misbehaviour: nobody the user trusts vouches for it (spec §7.2).
            Err(Refused::NotVouched) => miss = Some(Miss("no trusted voucher")),
            Err(refused) => {
                // Expired entries are expected in an old bundle; anything else is unusual.
                crate::alog!(
                    "[bundle] source={source} file={} has an entry that does not answer: {refused}",
                    index + 1
                );
                miss = Some(Miss("entry failed its checks"));
            }
        }
    }
    match miss {
        Some(miss) => Outcome::Unavailable(miss),
        None => Outcome::NotFound {
            ttl: None,
            reason: Miss("not in the bundle"),
        },
    }
}

/// How long a relay (#614) may reuse a bundle answer.
const RELAY_TTL: std::time::Duration = std::time::Duration::from_secs(300);

fn log_answer(source: usize, file: usize, config: &BundleConfig, set: &RecordSet, vouch: Vouch) {
    let voucher = match vouch {
        Vouch::SelfChecked => "hash".to_owned(),
        Vouch::Publisher => "publisher".to_owned(),
        Vouch::Source => match config.signer {
            Some(key) => format!("bundle-signer:{}", hex::encode(&key[..4])),
            None => "unsigned-bundle".to_owned(),
        },
        Vouch::Attester(key) => format!("attester:{}", hex::encode(&key[..4])),
    };
    crate::alog!(
        "[bundle] source={source} file={file} answered: vouched_by={voucher} claimed_origin={} hops={}",
        set.claim.origin.token(),
        set.claim.hops
    );
}

/// The imported bundles' directory for `data_dir`.
pub fn imported_dir(data_dir: &Path) -> PathBuf {
    data_dir.join(IMPORTED_SUBDIR)
}

/// The file name an import is stored under.
fn file_name(signer: Option<&[u8; 32]>, bytes: &[u8], vouches: bool) -> String {
    use sha2::Digest;
    let id = match signer {
        Some(key) => format!("{SIGNED_PREFIX}{}", hex::encode(key)),
        None => format!(
            "{UNSIGNED_PREFIX}{}",
            hex::encode(&sha2::Sha256::digest(bytes)[..8])
        ),
    };
    let trust = if vouches { "" } else { ATTESTED_ONLY };
    format!("{id}{trust}.{}", bundle::EXTENSION)
}

/// How an imported file was imported, from its name; `None` for any other file.
fn parse_file_name(name: &str) -> Option<(Option<[u8; 32]>, bool)> {
    let stem = name.strip_suffix(bundle::EXTENSION)?.strip_suffix('.')?;
    let (id, vouches) = match stem.strip_suffix(ATTESTED_ONLY) {
        Some(id) => (id, false),
        None => (stem, true),
    };
    if let Some(key) = id.strip_prefix(SIGNED_PREFIX) {
        return Some((Some(bundle::parse_key(key)?), vouches));
    }
    let hash = id.strip_prefix(UNSIGNED_PREFIX)?;
    (hash.len() == 16 && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
        .then_some((None, vouches))
}

/// The imported bundles in `dir`, in file-name order (signed before unsigned). A missing
/// directory holds none; files with other names are ignored.
pub fn list_imported(dir: &Path) -> io::Result<Vec<BundleConfig>> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut found = Vec::new();
    for entry in entries {
        let entry = entry?;
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if let Some((signer, vouches)) = parse_file_name(&name) {
            found.push((
                name,
                BundleConfig {
                    path: entry.path(),
                    signer,
                    trust: SourceTrust {
                        vouches,
                        pinned: None,
                    },
                },
            ));
        }
    }
    found.sort_by(|a, b| a.0.cmp(&b.0));
    found.truncate(MAX_IMPORTED);
    Ok(found.into_iter().map(|(_, config)| config).collect())
}

/// A finished import.
#[derive(Debug)]
pub struct Imported {
    pub path: PathBuf,
    pub entries: usize,
    /// A signature line that verified without an expected key: integrity only.
    pub signed_by: Option<[u8; 32]>,
    /// Earlier imports this one replaced (same file or same signer).
    pub replaced: usize,
    /// Earlier imports that should have been replaced but could not be removed, and why.
    pub not_removed: Vec<(PathBuf, io::Error)>,
    /// The header's `created`, which bounds how long the bundle vouches on its own.
    pub created: Option<u64>,
    /// Entries for `acestream:` names.
    pub content_ids: usize,
}

impl Imported {
    /// For a bundle trusted for content ids (`vouches`) whose window to vouch on its own is
    /// already over at `now` (spec §6.3), what to tell the user.
    pub fn stale_vouch(&self, vouches: bool, now: u64) -> Option<String> {
        if !vouches || self.content_ids == 0 || bundle::vouches_at(self.created, now) {
            return None;
        }
        Some(format!(
            "this bundle was made {} and no longer vouches for content ids on its own (it does for 30 days after it is made); its {} content-id entr{} answer only with an attestation by a trusted key",
            describe_age(self.created, now),
            self.content_ids,
            if self.content_ids == 1 { "y" } else { "ies" }
        ))
    }
}

/// Why an import failed. Nothing was stored.
#[derive(Debug)]
pub enum ImportError {
    Io(io::Error),
    Bundle(BundleError),
    Full,
    /// The same signer's bundle already imported is newer (its `created`); `--force` imports
    /// the older one anyway.
    Older {
        stored: Option<u64>,
        imported: Option<u64>,
        now: u64,
    },
}

impl fmt::Display for ImportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "{error}"),
            Self::Bundle(error) => write!(f, "the bundle is rejected as a whole: {error}"),
            Self::Full => write!(
                f,
                "the imported store already holds {MAX_IMPORTED} bundles; delete one from it first"
            ),
            Self::Older {
                stored,
                imported,
                now,
            } => write!(
                f,
                "the bundle from this signer already imported is newer (made {}) than this one (made {}); pass --force to import it anyway",
                describe_age(*stored, *now),
                describe_age(*imported, *now)
            ),
        }
    }
}

impl std::error::Error for ImportError {}

impl From<io::Error> for ImportError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Validate the bundle at `source` exactly as a lookup would (spec §6.3) and store a copy in
/// the imported store `dir`. With `signer`, it must be signed by that key. Nothing is stored
/// unless the whole file is valid.
///
/// It replaces any earlier import of the same bytes, in either trust mode, and a signed import
/// replaces the earlier import by the same signer; an older one (by `created`) than the stored
/// one is refused unless `force`.
pub fn import(
    dir: &Path,
    source: &Path,
    signer: Option<[u8; 32]>,
    vouches: bool,
    force: bool,
    now: u64,
) -> Result<Imported, ImportError> {
    use sha2::Digest;
    let mut bytes = Vec::new();
    File::open(source)?
        .take(bundle::MAX_FILE_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > bundle::MAX_FILE_BYTES {
        return Err(ImportError::Bundle(BundleError::FileTooLarge));
    }
    let index = bundle::scan(bytes.as_slice(), &TransportRules, now, signer.as_ref())
        .map_err(ImportError::Bundle)?;
    create_private_dir(dir)?;
    // One import at a time: listing, writing and removing are one step for other importers.
    let lock = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(IMPORT_LOCK))?;
    lock.lock()?;
    let name = file_name(signer.as_ref(), &bytes, vouches);
    let digest = sha2::Sha256::digest(&bytes);
    let existing = list_imported_all(dir)?;
    let mut replaced = Vec::new();
    for (file, config) in &existing {
        let same_signer = signer.is_some() && config.signer == signer;
        // Checked also for the file this import overwrites (same signer and trust mode).
        if same_signer && !force {
            let stored = File::open(&config.path)
                .map_err(ImportError::Io)
                .and_then(|file| {
                    bundle::read_created(BufReader::new(file)).map_err(ImportError::Bundle)
                });
            // An unreadable stored bundle is replaced, not compared.
            if let Ok(stored) = stored {
                if index.created < stored {
                    return Err(ImportError::Older {
                        stored,
                        imported: index.created,
                        now,
                    });
                }
            }
        }
        if *file != name && (same_signer || same_file(&config.path, &bytes, &digest)) {
            replaced.push(&config.path);
        }
    }
    let kept = existing.len()
        - replaced.len()
        - usize::from(existing.iter().any(|(file, _)| *file == name));
    if kept >= MAX_IMPORTED {
        return Err(ImportError::Full);
    }
    let target = dir.join(&name);
    write_private(dir, &target, &bytes)?;
    // The new file is in place: a removal that fails leaves one extra bundle, not a failure.
    let mut not_removed = Vec::new();
    for path in &replaced {
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => not_removed.push(((*path).clone(), error)),
        }
    }
    if !replaced.is_empty() {
        sync_dir(dir);
    }
    drop(lock);
    Ok(Imported {
        path: target,
        entries: index.len(),
        signed_by: index.signed_by.filter(|_| signer.is_none()),
        replaced: replaced.len() - not_removed.len(),
        not_removed,
        created: index.created,
        content_ids: index.content_ids,
    })
}

/// When a bundle was made, relative to `now`, for messages.
pub fn describe_age(created: Option<u64>, now: u64) -> String {
    let Some(created) = created else {
        return "at no stated time".to_owned();
    };
    if created > now {
        return format!("{} in the future", describe_span(created - now));
    }
    format!("{} ago", describe_span(now - created))
}

/// A duration in seconds, for messages.
pub fn describe_span(seconds: u64) -> String {
    const DAY: u64 = 86_400;
    match seconds {
        0..120 => format!("{seconds} s"),
        120..7200 => format!("{} min", seconds / 60),
        7200..172_800 => format!("{} h", seconds / 3600),
        _ => format!("{} days", seconds / DAY),
    }
}

/// Whether the file at `path` holds exactly `bytes`: sizes first, then the digest. A file that
/// can't be read is not the same file.
fn same_file(path: &Path, bytes: &[u8], digest: &[u8]) -> bool {
    use sha2::Digest;
    let Ok(file) = File::open(path) else {
        return false;
    };
    if file.metadata().map(|metadata| metadata.len()).ok() != Some(bytes.len() as u64) {
        return false;
    }
    let mut hasher = sha2::Sha256::new();
    let mut file = file.take(bundle::MAX_FILE_BYTES + 1);
    let mut buffer = vec![0; READ_BUFFER];
    loop {
        match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => hasher.update(&buffer[..read]),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => return false,
        }
    }
    hasher.finalize().as_slice() == digest
}

/// Make renames and removals in `dir` durable. Best effort: some filesystems (network ones)
/// refuse to sync a directory, and the files themselves were synced already.
fn sync_dir(dir: &Path) {
    #[cfg(unix)]
    if let Ok(dir) = File::open(dir) {
        let _ = dir.sync_all();
    }
    #[cfg(not(unix))]
    let _ = dir;
}

/// Every imported file with its name, without the [`MAX_IMPORTED`] cut.
fn list_imported_all(dir: &Path) -> io::Result<Vec<(String, BundleConfig)>> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if let Some((signer, vouches)) = parse_file_name(&name) {
            found.push((
                name,
                BundleConfig {
                    path: entry.path(),
                    signer,
                    trust: SourceTrust {
                        vouches,
                        pinned: None,
                    },
                },
            ));
        }
    }
    Ok(found)
}

fn create_private_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(dir)
    }
}

/// Prefix of the temporary files [`write_private`] renames into place.
const TEMPORARY_PREFIX: &str = ".outpace-write-";
/// A temporary file older than this was left by a write that never finished.
const STALE_TEMPORARY: std::time::Duration = std::time::Duration::from_secs(3600);

/// Write `bytes` to `target` in `dir` through an owner-private temporary file in the same
/// directory and an atomic rename: a reader sees the old file or the new one, never part of
/// one, and a failed write leaves the old one as it was. Temporary files that earlier writes
/// left behind are removed once stale.
pub(crate) fn write_private(dir: &Path, target: &Path, bytes: &[u8]) -> io::Result<()> {
    remove_stale_temporaries(dir);
    let temporary = dir.join(format!(
        "{TEMPORARY_PREFIX}{}-{:016x}.tmp",
        std::process::id(),
        rand::random::<u64>()
    ));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let result = (|| {
        let mut file = options.open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temporary, target)?;
        sync_dir(dir);
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    result
}

/// Write `bytes` to `path` as an owner-private file, replacing it atomically (bundles show
/// what their creator watched, and a failed export must not truncate an earlier one).
pub fn write_private_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let dir = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    write_private(dir, path, bytes)
}

fn remove_stale_temporaries(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !name.starts_with(TEMPORARY_PREFIX) || !name.ends_with(".tmp") {
            continue;
        }
        let stale = entry
            .metadata()
            .and_then(|metadata| metadata.modified())
            .ok()
            .and_then(|modified| modified.elapsed().ok())
            .is_some_and(|age| age >= STALE_TEMPORARY);
        if stale {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

#[cfg(test)]
mod tests;
