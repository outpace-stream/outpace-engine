//! `key:` names (#616, `docs/protocol/open-resolver-v1.md` §2.5, §3.4): stream names a
//! broadcaster owns through an ed25519 key, so they need no catalog and no trusted resolver.
//!
//! - **Ids.** A name is `key:<64 hex>[/<label>]`. Engine URLs put ids in a single path segment,
//!   so the engine also takes, and itself builds, the route form `key:<64 hex>[~<label>]`
//!   ([`route_id`]); `~` is never part of a label. Both spellings parse to the same [`Name`].
//! - **Lookup state** ([`KeyNames`]): where the BEP-44 lookups start, a small cache of content
//!   by hash, and the last accepted answer per name, so a client that holds a pointer with a
//!   higher `seq` keeps using it (spec §7.2). The lookup itself runs in the ace provider.
//! - **Publishing** ([`Publisher`]): a broadcast that opts in gets the name
//!   `key:<daemon key>/<label>`. The key's seed is kept in the data directory
//!   ([`SEED_FILE`]), so the name survives restarts. One task per keyed broadcast signs a
//!   pointer, puts it into the DHT, and re-puts it before DHT nodes drop it.
//!
//! Nothing here logs a name, a key or a content hash except a broadcast's own name, which its
//! operator configured and the CLI prints.

use ace_resolve::name::valid_label;
use ace_resolve::record::{
    pointer_value, ContentHash, Pointer, RecordSet, ACESTREAM_TRANSPORT, MAX_SEQ,
};
use ace_resolve::Name;
use ace_swarm::dht::item::{put_mutable_from, ItemError, MutableItem, Nodes, PutReport};
use sha1::{Digest, Sha1};
use std::collections::{BTreeMap, VecDeque};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[cfg(test)]
mod tests;

/// The file in the data directory holding the broadcast key's ed25519 seed, as 64 hex digits.
pub const SEED_FILE: &str = "key-name.ed25519";
/// How long a DHT lookup for a `key:` name may walk. Mainline BEP-44 lookups usually settle in
/// 1 to 5 s; the walk also stops after [`ace_swarm::dht::item::GET_ENOUGH_REPLIES`] agreeing
/// replies, and never sends more than the walk's query cap.
pub const DHT_LOOKUP_BUDGET: Duration = Duration::from_secs(8);
/// When the first open resolver starts after the DHT for a `key:` name, and the gap to each
/// next one. The publisher writes to the DHT, so it holds the newest pointer; resolvers are
/// caches that may lag. A DHT lookup that ends early (nothing found, DHT unusable) lets them
/// start at once.
pub const RESOLVER_STAGGER: Duration = Duration::from_secs(3);
/// Content cached by hash: immutable, so safe to reuse while a pointer names it.
const CONTENT_ENTRIES: usize = 32;
const CONTENT_BYTES: usize = 1024 * 1024;
/// Accepted answers kept per name, for "keep the higher `seq`".
const HELD_ENTRIES: usize = 64;

/// The `key:` prefix, compared without case like every namespace.
fn key_body(id: &str) -> Option<&str> {
    let prefix = id.get(..4)?;
    prefix.eq_ignore_ascii_case("key:").then(|| &id[4..])
}

/// Whether `id` is meant as a `key:` name (valid or not).
pub fn is_key_id(id: &str) -> bool {
    key_body(id).is_some()
}

/// Parse a `key:` name in either spelling: `key:<hex>[/<label>]` or the route form
/// `key:<hex>[~<label>]`. The hex may be in either case; the label may not.
pub fn parse_id(id: &str) -> Option<Name> {
    let body = key_body(id)?;
    let canonical = match body.split_once('~') {
        Some((key, label)) if !key.contains('/') => format!("key:{key}/{label}"),
        Some(_) => return None,
        None => format!("key:{body}"),
    };
    match Name::parse(&canonical) {
        Ok(name @ Name::Key { .. }) => Some(name),
        _ => None,
    }
}

/// The route form of a `key:` name: one URL path segment, unchanged by percent-encoding.
pub fn route_id(name: &Name) -> Option<String> {
    match name {
        Name::Key { label: None, .. } => Some(name.to_string()),
        Name::Key {
            key,
            label: Some(label),
        } => Some(format!("key:{}~{label}", hex::encode(key))),
        _ => None,
    }
}

/// The engine id for a `key:` name in either spelling: its route form.
pub fn engine_id(id: &str) -> Result<String, &'static str> {
    parse_id(id)
        .as_ref()
        .and_then(route_id)
        .ok_or("a key name is key:<64 hex>[/<label>], with a lowercase label")
}

/// The current Unix time in seconds.
pub(crate) fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// Per-process state for resolving `key:` names.
#[derive(Debug, Default)]
pub struct KeyNames {
    nodes: Nodes,
    contents: Mutex<VecDeque<(ContentHash, Arc<Vec<u8>>)>>,
    held: Mutex<VecDeque<RecordSet>>,
}

impl KeyNames {
    /// Lookups start from `nodes`: the mainline DHT in production.
    pub fn new(nodes: Nodes) -> Self {
        Self {
            nodes,
            ..Self::default()
        }
    }

    pub fn nodes(&self) -> &Nodes {
        &self.nodes
    }

    /// A payload cached under `hash`.
    pub fn content(&self, hash: &ContentHash) -> Option<Arc<Vec<u8>>> {
        let contents = self.contents.lock().unwrap();
        contents
            .iter()
            .find(|(cached, _)| cached == hash)
            .map(|(_, payload)| Arc::clone(payload))
    }

    /// Cache a payload already checked against `hash`, within [`CONTENT_ENTRIES`] and
    /// [`CONTENT_BYTES`], oldest first out.
    pub fn remember_content(&self, hash: ContentHash, payload: Arc<Vec<u8>>) {
        if payload.len() > CONTENT_BYTES {
            return;
        }
        let mut contents = self.contents.lock().unwrap();
        contents.retain(|(cached, _)| *cached != hash);
        let mut bytes: usize = contents.iter().map(|(_, p)| p.len()).sum();
        while contents.len() >= CONTENT_ENTRIES || bytes + payload.len() > CONTENT_BYTES {
            let Some((_, oldest)) = contents.pop_front() else {
                break;
            };
            bytes -= oldest.len();
        }
        contents.push_back((hash, payload));
    }

    /// The last answer accepted for `name`, if any. The caller checks it again before use.
    pub fn held(&self, name: &Name) -> Option<RecordSet> {
        self.held
            .lock()
            .unwrap()
            .iter()
            .find(|set| set.name == *name)
            .cloned()
    }

    /// Keep `set` as the last accepted answer for its name, within [`HELD_ENTRIES`].
    pub fn hold(&self, set: RecordSet) {
        let mut held = self.held.lock().unwrap();
        held.retain(|kept| kept.name != set.name);
        if held.len() >= HELD_ENTRIES {
            held.pop_front();
        }
        held.push_back(set);
    }
}

/// How a publisher paces itself. Production uses [`PublishTimings::DEFAULT`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublishTimings {
    /// How long each pointer stays valid (`x` = signing time + this). Short, as the spec
    /// advises for live streams: a stopped broadcast's name stops answering within it.
    pub validity: Duration,
    /// Sign a new pointer (with a higher `seq`) once less than this validity remains.
    pub resign_before: Duration,
    /// Re-put the pointer this often. BEP-44 nodes drop items after about two hours.
    pub republish: Duration,
    /// After a put no node acknowledged, try again after this, doubling up to `republish`.
    pub retry: Duration,
    /// The walk budget of one put (the put then waits at most `PUT_ACK_WAIT` for answers).
    pub put_budget: Duration,
}

impl PublishTimings {
    pub const DEFAULT: Self = Self {
        validity: Duration::from_secs(2 * 24 * 60 * 60),
        resign_before: Duration::from_secs(24 * 60 * 60),
        republish: Duration::from_secs(45 * 60),
        retry: Duration::from_secs(30),
        put_budget: Duration::from_secs(20),
    };
}

/// What a keyed broadcast last did, for its status.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PublishStatus {
    /// The broadcast's `key:` name.
    pub name: String,
    /// The `seq` of the pointer being published, once signed.
    pub seq: Option<u64>,
    /// When a put was last acknowledged by at least one DHT node (Unix seconds).
    pub published_at: Option<u64>,
    /// Nodes that acknowledged the last put.
    pub acknowledged: usize,
    /// Why the last put failed, when it did.
    pub error: Option<&'static str>,
}

/// Why a broadcast cannot have the key name it asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimError {
    /// The label is not a valid `key:` label (lowercase letters, digits, `.`, `_`, `-`).
    InvalidLabel,
    /// Another broadcast of this daemon already uses the label.
    InUse,
}

impl ClaimError {
    pub fn code(self) -> &'static str {
        match self {
            Self::InvalidLabel => "invalid_key_label",
            Self::InUse => "key_label_in_use",
        }
    }
}

/// Publishes the `key:` names of this daemon's broadcasts.
pub struct Publisher {
    seed: [u8; 32],
    public: [u8; 32],
    nodes: Nodes,
    timings: PublishTimings,
    /// The highest `seq` signed or seen per label (`""` for no label), so `seq` never goes
    /// back within the process. Across restarts the time-derived `seq` keeps it rising.
    seqs: Mutex<BTreeMap<String, u64>>,
    /// Label → the broadcast using it and its claim token.
    claims: Mutex<BTreeMap<String, (String, u64)>>,
    /// Broadcast → its claim token and publishing status.
    status: Mutex<BTreeMap<String, (u64, PublishStatus)>>,
    next_token: std::sync::atomic::AtomicU64,
}

impl std::fmt::Debug for Publisher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Publisher").finish_non_exhaustive()
    }
}

impl Publisher {
    pub fn new(seed: [u8; 32], nodes: Nodes, timings: PublishTimings) -> Self {
        Self {
            public: ace_resolve::bundle::public_key(&seed),
            seed,
            nodes,
            timings,
            seqs: Mutex::default(),
            claims: Mutex::default(),
            status: Mutex::default(),
            next_token: std::sync::atomic::AtomicU64::new(1),
        }
    }

    /// The publisher's ed25519 public key.
    pub fn public_key(&self) -> [u8; 32] {
        self.public
    }

    /// The `key:` name for `label`.
    pub fn name(&self, label: Option<&str>) -> String {
        match label {
            Some(label) => format!("key:{}/{label}", hex::encode(self.public)),
            None => format!("key:{}", hex::encode(self.public)),
        }
    }

    /// Reserve `label` for `broadcast`, which may already hold it (a recreated broadcast
    /// takes its label over). Returns the claim's token for [`Self::release`].
    pub fn claim(&self, broadcast: &str, label: Option<&str>) -> Result<u64, ClaimError> {
        if label.is_some_and(|label| !valid_label(label)) {
            return Err(ClaimError::InvalidLabel);
        }
        let mut claims = self.claims.lock().unwrap();
        let slot = label.unwrap_or_default().to_owned();
        if claims
            .get(&slot)
            .is_some_and(|(owner, _)| owner != broadcast)
        {
            return Err(ClaimError::InUse);
        }
        let token = self
            .next_token
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        claims.retain(|_, (owner, _)| owner != broadcast);
        claims.insert(slot, (broadcast.to_owned(), token));
        self.status.lock().unwrap().insert(
            broadcast.to_owned(),
            (
                token,
                PublishStatus {
                    name: self.name(label),
                    ..PublishStatus::default()
                },
            ),
        );
        Ok(token)
    }

    /// Release the claim `token` of `broadcast` (it was deleted or stopped). A newer claim by
    /// the same broadcast is kept.
    pub fn release(&self, broadcast: &str, token: u64) {
        self.claims
            .lock()
            .unwrap()
            .retain(|_, (owner, held)| owner != broadcast || *held != token);
        let mut status = self.status.lock().unwrap();
        if status
            .get(broadcast)
            .is_some_and(|(held, _)| *held == token)
        {
            status.remove(broadcast);
        }
    }

    /// `broadcast`'s key name and publishing status, when it has one.
    pub fn status(&self, broadcast: &str) -> Option<PublishStatus> {
        self.status
            .lock()
            .unwrap()
            .get(broadcast)
            .map(|(_, status)| status.clone())
    }

    fn set_status(&self, broadcast: &str, update: impl FnOnce(&mut PublishStatus)) {
        if let Some((_, status)) = self.status.lock().unwrap().get_mut(broadcast) {
            update(status);
        }
    }

    /// The next `seq` for `label` at Unix time `now`: the time itself, as BEP-44 suggests, and
    /// always above every `seq` signed or seen for the label in this process. Time-derived
    /// sequence numbers keep rising across restarts without being saved; a put that finds a
    /// higher one in the DHT (a clock that went back) raises the floor with [`Self::saw`].
    pub fn next_seq(&self, label: Option<&str>, now: u64) -> u64 {
        let mut seqs = self.seqs.lock().unwrap();
        let held = seqs
            .entry(label.unwrap_or_default().to_owned())
            .or_insert(0);
        *held = now.max(held.saturating_add(1)).min(MAX_SEQ);
        *held
    }

    /// Note a `seq` the DHT already holds for `label`.
    pub fn saw(&self, label: Option<&str>, seq: u64) {
        let mut seqs = self.seqs.lock().unwrap();
        let held = seqs
            .entry(label.unwrap_or_default().to_owned())
            .or_insert(0);
        *held = (*held).max(seq);
    }

    /// Sign the pointer for `transport` under `label` at `now`: content hash, the AceStream
    /// peer locator (SHA-1 of the transport, which outpace broadcasts serve over BEP-9) and,
    /// for a live transport, its infohash as the swarm hint.
    pub fn sign(
        &self,
        label: Option<&str>,
        transport: &[u8],
        infohash: Option<[u8; 20]>,
        now: u64,
    ) -> Option<(MutableItem, u64)> {
        let expires = now.saturating_add(self.timings.validity.as_secs());
        let value = pointer_value(
            &ContentHash::of(transport),
            ACESTREAM_TRANSPORT,
            expires,
            Some(Sha1::digest(transport).into()),
            infohash,
        )?;
        let seq = self.next_seq(label, now);
        let pointer = Pointer::sign(&self.seed, label, seq, value).ok()?;
        let item = MutableItem {
            key: self.public,
            salt: label.unwrap_or_default().as_bytes().to_vec(),
            seq: i64::try_from(pointer.seq).ok()?,
            value: pointer.value,
            sig: pointer.signature,
        };
        Some((item, expires))
    }

    /// Publish `broadcast`'s pointer until cancelled: sign, put, then re-put every
    /// `republish`, signing a new pointer once its validity runs low. One timer per broadcast;
    /// no task besides this one.
    pub async fn run(
        self: Arc<Self>,
        broadcast: String,
        label: Option<String>,
        transport: Arc<Vec<u8>>,
        infohash: Option<[u8; 20]>,
    ) {
        let label = label.as_deref();
        let mut current: Option<(MutableItem, u64)> = None;
        let mut retry = self.timings.retry;
        loop {
            let now = unix_now();
            let resign = current.as_ref().is_none_or(|(_, expires)| {
                expires.saturating_sub(now) < self.timings.resign_before.as_secs()
            });
            if resign {
                current = self.sign(label, &transport, infohash, now);
            }
            let Some((item, _)) = &current else {
                crate::alog!("[keyname] {broadcast}: cannot sign a pointer; not publishing");
                return;
            };
            let seq = item.seq as u64;
            self.set_status(&broadcast, |status| status.seq = Some(seq));
            let delay = match put_mutable_from(&self.nodes, item, None, self.timings.put_budget)
                .await
            {
                Ok(PutReport { acknowledged, .. }) if acknowledged > 0 => {
                    crate::alog!(
                        "[keyname] {broadcast}: published seq {seq} to {acknowledged} DHT node(s)"
                    );
                    self.set_status(&broadcast, |status| {
                        status.published_at = Some(unix_now());
                        status.acknowledged = acknowledged;
                        status.error = None;
                    });
                    retry = self.timings.retry;
                    self.timings.republish
                }
                Ok(report) => {
                    crate::alog!(
                        "[keyname] {broadcast}: no DHT node acknowledged the pointer ({} sent); retrying in {}s",
                        report.sent,
                        retry.as_secs()
                    );
                    self.set_status(&broadcast, |status| {
                        status.acknowledged = 0;
                        status.error = Some("no_dht_acknowledgement");
                    });
                    next_retry(&mut retry, self.timings.republish)
                }
                Err(ItemError::StaleSeq { held }) => {
                    // The DHT holds a newer pointer for this name (a clock that went back, or
                    // the key used elsewhere): sign above it.
                    crate::alog!(
                        "[keyname] {broadcast}: the DHT holds a higher seq; signing above it"
                    );
                    self.saw(label, u64::try_from(held).unwrap_or(MAX_SEQ));
                    current = None;
                    self.set_status(&broadcast, |status| status.error = Some("stale_seq"));
                    next_retry(&mut retry, self.timings.republish)
                }
                Err(ItemError::SeqConflict) => {
                    crate::alog!(
                        "[keyname] {broadcast}: another value holds this seq (is the key used elsewhere?); signing a new one"
                    );
                    self.saw(label, seq);
                    current = None;
                    self.set_status(&broadcast, |status| status.error = Some("seq_conflict"));
                    next_retry(&mut retry, self.timings.republish)
                }
                Err(error) => {
                    crate::alog!("[keyname] {broadcast}: put refused: {error}");
                    self.set_status(&broadcast, |status| status.error = Some("put_refused"));
                    next_retry(&mut retry, self.timings.republish)
                }
            };
            tokio::time::sleep(delay).await;
        }
    }
}

/// The current retry delay, doubling the next one up to `max`.
fn next_retry(retry: &mut Duration, max: Duration) -> Duration {
    let now = *retry;
    *retry = (*retry * 2).min(max);
    now
}

/// The seed file under `data_dir`.
pub fn seed_path(data_dir: &Path) -> PathBuf {
    data_dir.join(SEED_FILE)
}

/// Read the broadcast key's seed from `data_dir`, creating it on first use. The file is
/// created owner-only (`0600`) on unix and refused if anyone else may read it; on Windows it
/// inherits the data directory's ACL, which `outpace service install` makes private.
pub fn load_or_create_seed(data_dir: &Path) -> io::Result<[u8; 32]> {
    let path = seed_path(data_dir);
    match read_seed(&path) {
        Ok(seed) => return Ok(seed),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    std::fs::create_dir_all(data_dir)?;
    let seed: [u8; 32] = rand::random();
    let tmp = data_dir.join(format!(".{SEED_FILE}.{:016x}.tmp", rand::random::<u64>()));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let written = (|| {
        let mut file = options.open(&tmp)?;
        file.write_all(format!("{}\n", hex::encode(seed)).as_bytes())?;
        file.sync_all()?;
        drop(file);
        // Never replace a seed another process wrote meanwhile: its name may be published.
        if path.exists() {
            return Err(io::Error::from(io::ErrorKind::AlreadyExists));
        }
        std::fs::rename(&tmp, &path)
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    match written {
        Ok(()) => Ok(seed),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => read_seed(&path),
        Err(error) => Err(error),
    }
}

fn read_seed(path: &Path) -> io::Result<[u8; 32]> {
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the key-name seed is not a regular file",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "the key-name seed is readable by other users: make it owner-only (chmod 600)",
            ));
        }
    }
    let text = std::fs::read_to_string(path)?;
    let bytes = hex::decode(text.trim())
        .ok()
        .filter(|bytes| bytes.len() == 32)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "the key-name seed is not 64 hex digits",
            )
        })?;
    let mut seed = [0; 32];
    seed.copy_from_slice(&bytes);
    Ok(seed)
}
