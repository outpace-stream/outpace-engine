//! Bundle files (spec §6): record sets in a file, for offline, serverless sharing (#615).
//!
//! A bundle is JSON Lines: a header, up to [`MAX_ENTRIES`] record sets (the same objects the
//! API returns, decoded and checked by [`RecordSet::decode`] and [`verify_set`]), and an
//! optional ed25519 signature line over every byte before it. [`scan`] validates a whole bundle
//! in one streaming pass and keeps only an index of entry offsets, keyed by a fixed-size hash
//! of each name, so a reader never holds more than one line in memory. [`Writer`] produces one.
//!
//! A bundle that is malformed in any way is rejected as a whole (spec §6.3). An entry whose
//! pointer or attestation has expired, or is not yet valid, is still well-formed: it stays in
//! the index and simply does not answer, because its time checks fail again at lookup.
//!
//! The crate stays network-neutral and silent: callers open files and log.

use crate::json;
use crate::name::Name;
use crate::record::{verify_set, DecodeError, PayloadRules, RecordSet, VerifyError};
use base64ct::{Base64, Encoding};
use ed25519_dalek::{Signer, SigningKey};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io::{self, BufRead, Write};

/// The header's `format` (spec §6.1).
pub const FORMAT: &str = "open-resolver-bundle";
/// The only bundle version this crate reads and writes.
pub const VERSION: u64 = 1;
/// Largest header line, without its LF.
pub const MAX_HEADER_BYTES: usize = 4 * 1024;
/// Largest entry or signature line, without its LF.
pub const MAX_LINE_BYTES: usize = 2 * 1024 * 1024;
/// Most entries one bundle holds.
pub const MAX_ENTRIES: usize = 16_384;
/// Largest bundle file.
pub const MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;
/// The bundle signing domain (spec §6.2).
pub const SIGNATURE_DOMAIN: &[u8] = b"open-resolver-v1 bundle\0";
/// The recommended file extension, without the dot.
pub const EXTENSION: &str = "resolver-bundle";
/// How long after the header's `created` a bundle still vouches, on its own, for its
/// `acestream:` entries (spec §6.3): the age limit of a saved catalog descriptor.
pub const SOURCE_VOUCH_MAX_AGE: u64 = 30 * 24 * 60 * 60;

/// Whether a bundle created at `created` still vouches, on its own, for its `acestream:`
/// entries at `now` (spec §6.3). A bundle without `created`, or created in the future beyond
/// the clock skew, never does; attestations and self-checking entries are unaffected.
pub fn vouches_at(created: Option<u64>, now: u64) -> bool {
    created.is_some_and(|created| {
        created <= now.saturating_add(crate::record::CLOCK_SKEW)
            && now <= created.saturating_add(SOURCE_VOUCH_MAX_AGE)
    })
}

/// The limits a scan enforces. Only tests shrink them.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub(crate) header: usize,
    pub(crate) line: usize,
    pub(crate) entries: usize,
    pub(crate) file: u64,
}

impl Limits {
    pub(crate) const SPEC: Self = Self {
        header: MAX_HEADER_BYTES,
        line: MAX_LINE_BYTES,
        entries: MAX_ENTRIES,
        file: MAX_FILE_BYTES,
    };
}

/// An index key: the first 16 bytes of the SHA-256 of a normalised name. Fixed-size, so an
/// index of 16,384 entries stays under about 1 MiB whatever the names are.
pub type NameKey = [u8; 16];

/// The index key of `name`.
pub fn name_key(name: &Name) -> NameKey {
    let digest = Sha256::digest(name.to_string().as_bytes());
    let mut key = [0; 16];
    key.copy_from_slice(&digest[..16]);
    key
}

/// Where one entry line sits in its bundle, without its LF, and a digest of the bytes the scan
/// validated there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Located {
    pub offset: u64,
    pub len: u32,
    digest: [u8; 16],
}

impl Located {
    /// Whether `line`, read back from this position, is exactly the line the scan validated.
    /// A file changed in place after its scan, even keeping its size and times, fails this.
    pub fn matches(&self, line: &[u8]) -> bool {
        line.len() == self.len as usize && line_digest(line) == self.digest
    }
}

fn line_digest(line: &[u8]) -> [u8; 16] {
    let digest = Sha256::digest(line);
    let mut out = [0; 16];
    out.copy_from_slice(&digest[..16]);
    out
}

/// A bundle that passed every check: its entry offsets and what its signature established.
#[derive(Debug, Default)]
pub struct Index {
    entries: HashMap<NameKey, Located>,
    /// The header's `created` time, which bounds how long the bundle vouches on its own
    /// ([`vouches_at`]).
    pub created: Option<u64>,
    /// The key of a signature line that verified, whether or not a key was expected.
    pub signed_by: Option<[u8; 32]>,
    /// The expected signer, when the scan was given one (it then verified).
    pub signer: Option<[u8; 32]>,
    /// Bytes scanned, the whole file.
    pub bytes: u64,
    /// Entries for `acestream:` names, the ones that need a voucher.
    pub content_ids: usize,
}

impl Index {
    /// Where the entry for `name` is, if the bundle has one.
    pub fn locate(&self, name: &Name) -> Option<Located> {
        self.entries.get(&name_key(name)).copied()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Every entry, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = Located> + '_ {
        self.entries.values().copied()
    }
}

/// Why a bundle was rejected. Lines are counted from 1; no message carries a name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BundleError {
    /// Reading the file failed.
    Io(io::ErrorKind),
    /// The file is larger than [`MAX_FILE_BYTES`].
    FileTooLarge,
    /// A line is empty, holds a CR, or the last line has no LF.
    Framing { line: usize },
    /// A line is over its limit.
    LineTooLong { line: usize },
    /// The header is missing, malformed, or names another format or version.
    Header,
    /// More than [`MAX_ENTRIES`] entries.
    TooManyEntries,
    /// An entry is not a valid record set.
    Entry { line: usize },
    /// An entry fails its namespace's checks.
    Check { line: usize, error: VerifyError },
    /// Two entries have the same name.
    DuplicateName { line: usize },
    /// A malformed signature line.
    SignatureLine { line: usize },
    /// A line after the signature line.
    AfterSignature { line: usize },
    /// The signature does not verify.
    BadSignature,
    /// A signer was expected but the bundle has no signature.
    Unsigned,
    /// The bundle is signed by a key other than the expected one.
    WrongSigner,
}

impl fmt::Display for BundleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(kind) => write!(f, "cannot read the bundle: {kind}"),
            Self::FileTooLarge => write!(f, "the bundle is larger than {MAX_FILE_BYTES} bytes"),
            Self::Framing { line } => write!(
                f,
                "line {line}: lines end with a single LF, with no CR and no blank line"
            ),
            Self::LineTooLong { line } => write!(f, "line {line} is over its size limit"),
            Self::Header => write!(f, "line 1 is not an {FORMAT} version {VERSION} header"),
            Self::TooManyEntries => write!(f, "the bundle has more than {MAX_ENTRIES} entries"),
            Self::Entry { line } => write!(f, "line {line} is not a valid record set"),
            Self::Check { line, error } => write!(f, "line {line} fails its checks: {error}"),
            Self::DuplicateName { line } => {
                write!(f, "line {line} repeats the name of an earlier entry")
            }
            Self::SignatureLine { line } => write!(f, "line {line} is a malformed signature line"),
            Self::AfterSignature { line } => {
                write!(
                    f,
                    "line {line} follows the signature line, which must be last"
                )
            }
            Self::BadSignature => f.write_str("the bundle signature does not verify"),
            Self::Unsigned => f.write_str("the bundle is not signed, but a signer key is expected"),
            Self::WrongSigner => f.write_str("the bundle is signed by a different key"),
        }
    }
}

impl std::error::Error for BundleError {}

#[derive(Deserialize)]
struct WireHeader {
    format: String,
    version: u64,
    created: Option<u64>,
}

/// The `created` time of the bundle whose header `reader` starts with, reading the header only.
/// For comparing two bundles' ages; it validates nothing else.
pub fn read_created(mut reader: impl BufRead) -> Result<Option<u64>, BundleError> {
    let mut buffer = Vec::new();
    let line = read_line(
        &mut reader,
        &mut buffer,
        MAX_HEADER_BYTES,
        MAX_HEADER_BYTES as u64 + 1,
    )
    .map_err(|_| BundleError::Header)?
    .ok_or(BundleError::Header)?;
    let header: WireHeader = json::decode(line).map_err(|_| BundleError::Header)?;
    if header.format != FORMAT || header.version != VERSION {
        return Err(BundleError::Header);
    }
    Ok(header.created)
}

/// Validate a whole bundle read from `reader` at Unix time `now`, and index its entries.
/// With `expected`, the bundle must carry a valid signature by that key.
pub fn scan(
    reader: impl BufRead,
    rules: &impl PayloadRules,
    now: u64,
    expected: Option<&[u8; 32]>,
) -> Result<Index, BundleError> {
    scan_with(reader, rules, now, expected, Limits::SPEC)
}

pub(crate) fn scan_with(
    mut reader: impl BufRead,
    rules: &impl PayloadRules,
    now: u64,
    expected: Option<&[u8; 32]>,
    limits: Limits,
) -> Result<Index, BundleError> {
    let mut index = Index::default();
    let mut hasher = Sha256::new();
    let mut buffer = Vec::new();
    let mut offset: u64 = 0;
    let mut signature: Option<SignatureLine> = None;
    let mut number = 0;
    loop {
        number += 1;
        let limit = if number == 1 {
            limits.header
        } else {
            limits.line
        };
        let read = read_line(
            &mut reader,
            &mut buffer,
            limit,
            limits.file - offset.min(limits.file),
        )
        .map_err(|error| match error {
            LineError::Io(kind) => BundleError::Io(kind),
            LineError::TooLong => BundleError::LineTooLong { line: number },
            LineError::FileTooLarge => BundleError::FileTooLarge,
            LineError::NoNewline => BundleError::Framing { line: number },
        })?;
        let Some(line) = read else {
            break;
        };
        if line.is_empty() || line.contains(&b'\r') {
            return Err(BundleError::Framing { line: number });
        }
        let start = offset;
        offset += line.len() as u64 + 1;
        if signature.is_some() {
            return Err(BundleError::AfterSignature { line: number });
        }
        if number == 1 {
            let header: WireHeader = json::decode(line).map_err(|_| BundleError::Header)?;
            if header.format != FORMAT || header.version != VERSION {
                return Err(BundleError::Header);
            }
            index.created = header.created;
        } else if let Some(parsed) = signature_line(line, number)? {
            signature = Some(parsed);
            continue;
        } else {
            if index.entries.len() >= limits.entries {
                return Err(BundleError::TooManyEntries);
            }
            let set = RecordSet::decode(line).map_err(|_| BundleError::Entry { line: number })?;
            match verify_set(&set.name, &set, rules, now) {
                // Time checks never reject a bundle: the entry just does not answer (§6.3).
                Ok(_) | Err(VerifyError::Expired) => {}
                Err(error) => {
                    return Err(BundleError::Check {
                        line: number,
                        error,
                    })
                }
            }
            let located = Located {
                offset: start,
                len: line.len() as u32,
                digest: line_digest(line),
            };
            if index.entries.insert(name_key(&set.name), located).is_some() {
                return Err(BundleError::DuplicateName { line: number });
            }
            if matches!(set.name, Name::AceStream(_)) {
                index.content_ids += 1;
            }
        }
        hasher.update(line);
        hasher.update(b"\n");
    }
    if number == 1 {
        return Err(BundleError::Header);
    }
    index.bytes = offset;
    if let Some((key, sig)) = signature {
        let digest = hasher.finalize();
        let mut message = Vec::with_capacity(SIGNATURE_DOMAIN.len() + digest.len());
        message.extend_from_slice(SIGNATURE_DOMAIN);
        message.extend_from_slice(&digest);
        crate::record::verify_strict(&key, &message, &sig)
            .map_err(|_| BundleError::BadSignature)?;
        index.signed_by = Some(key);
    }
    if let Some(expected) = expected {
        match index.signed_by {
            None => return Err(BundleError::Unsigned),
            Some(key) if key != *expected => return Err(BundleError::WrongSigner),
            Some(_) => index.signer = Some(*expected),
        }
    }
    Ok(index)
}

/// A signature line's key and signature.
type SignatureLine = ([u8; 32], [u8; 64]);

enum LineError {
    Io(io::ErrorKind),
    TooLong,
    FileTooLarge,
    NoNewline,
}

/// Read one LF-terminated line into `buffer` and return it without the LF, or `None` at the
/// end. Never buffers more than `limit` bytes, nor reads past `remaining` bytes of the file.
fn read_line<'a>(
    reader: &mut impl BufRead,
    buffer: &'a mut Vec<u8>,
    limit: usize,
    remaining: u64,
) -> Result<Option<&'a [u8]>, LineError> {
    buffer.clear();
    loop {
        let available = match reader.fill_buf() {
            Ok(available) => available,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(LineError::Io(error.kind())),
        };
        if available.is_empty() {
            return if buffer.is_empty() {
                Ok(None)
            } else {
                Err(LineError::NoNewline)
            };
        }
        let (taken, done) = match available.iter().position(|byte| *byte == b'\n') {
            Some(position) => (position + 1, true),
            None => (available.len(), false),
        };
        let content = taken - usize::from(done);
        if (buffer.len() + taken) as u64 > remaining {
            return Err(LineError::FileTooLarge);
        }
        if buffer.len() + content > limit {
            return Err(LineError::TooLong);
        }
        buffer.extend_from_slice(&available[..content]);
        reader.consume(taken);
        if done {
            return Ok(Some(buffer.as_slice()));
        }
    }
}

/// The key and signature of a signature line, `None` for any other line. A line with a
/// `bundle_signature` member is never an entry: it must be exactly
/// `{"bundle_signature":{"key":...,"sig":...}}`.
fn signature_line(line: &[u8], number: usize) -> Result<Option<SignatureLine>, BundleError> {
    // Cheap pre-filter: only a line holding this token, or a JSON escape that could spell it,
    // can be a signature line. Every other line is decided after decoding.
    const TOKEN: &[u8] = b"\"bundle_signature\"";
    const ESCAPE: &[u8] = b"\\u";
    if !line.windows(TOKEN.len()).any(|window| window == TOKEN)
        && !line.windows(ESCAPE.len()).any(|window| window == ESCAPE)
    {
        return Ok(None);
    }
    let malformed = BundleError::SignatureLine { line: number };
    let map: serde_json::Map<String, serde_json::Value> =
        json::decode(line).map_err(|_| malformed)?;
    let Some(value) = map.get("bundle_signature") else {
        return Ok(None);
    };
    let fields = value.as_object().ok_or(malformed)?;
    if map.len() != 1 || fields.len() != 2 {
        return Err(malformed);
    }
    let key = fields
        .get("key")
        .and_then(serde_json::Value::as_str)
        .and_then(parse_key)
        .ok_or(malformed)?;
    let sig = fields
        .get("sig")
        .and_then(serde_json::Value::as_str)
        .filter(|sig| sig.len() == 88)
        .and_then(|sig| {
            let bytes = Base64::decode_vec(sig).ok()?;
            (Base64::encode_string(&bytes) == sig).then_some(bytes)
        })
        .and_then(|bytes| <[u8; 64]>::try_from(bytes).ok())
        .ok_or(malformed)?;
    Ok(Some((key, sig)))
}

/// A 64-hex lowercase ed25519 public key.
pub fn parse_key(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 || text.bytes().any(|b| b.is_ascii_uppercase()) {
        return None;
    }
    match Name::parse(&format!("key:{text}")) {
        Ok(Name::Key { key, label: None }) => Some(key),
        _ => None,
    }
}

/// Decode the entry line read back from `located` and check it is for `requested`. `None`
/// when it names something else (an index key collision). A line other than the one the scan
/// validated is refused.
pub fn read_entry(
    located: &Located,
    line: &[u8],
    requested: &Name,
) -> Result<Option<RecordSet>, DecodeError> {
    if !located.matches(line) {
        return Err(DecodeError::Json);
    }
    let set = RecordSet::decode(line)?;
    Ok((set.name == *requested).then_some(set))
}

/// Why a [`Writer`] refused an entry.
#[derive(Debug)]
pub enum WriteError {
    Io(io::Error),
    /// The entry line, or the file with it, would be over its limit.
    TooLarge,
    TooManyEntries,
    DuplicateName,
}

impl fmt::Display for WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "cannot write the bundle: {error}"),
            Self::TooLarge => f.write_str("the entry would exceed a bundle size limit"),
            Self::TooManyEntries => write!(f, "a bundle holds at most {MAX_ENTRIES} entries"),
            Self::DuplicateName => f.write_str("the bundle already has an entry for that name"),
        }
    }
}

impl std::error::Error for WriteError {}

impl From<io::Error> for WriteError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Writes a bundle: the header on creation, then entries, then an optional signature. It
/// enforces the bundle limits and unique names; checking each entry is the caller's job, so
/// that a written bundle is one [`scan`] accepts.
pub struct Writer<W: Write> {
    out: W,
    hasher: Sha256,
    names: HashSet<NameKey>,
    bytes: u64,
}

impl<W: Write> Writer<W> {
    /// Start a bundle on `out`, with its `created` time: no later than when any `acestream:`
    /// entry it vouches for on its own was resolved (spec §6.1).
    pub fn new(out: W, created: Option<u64>) -> io::Result<Self> {
        let mut writer = Self {
            out,
            hasher: Sha256::new(),
            names: HashSet::new(),
            bytes: 0,
        };
        let header = match created {
            Some(created) => {
                format!("{{\"format\":\"{FORMAT}\",\"version\":{VERSION},\"created\":{created}}}")
            }
            None => format!("{{\"format\":\"{FORMAT}\",\"version\":{VERSION}}}"),
        };
        writer.line(header.as_bytes())?;
        Ok(writer)
    }

    /// Entries written so far.
    pub fn len(&self) -> usize {
        self.names.len()
    }

    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    /// Whether the bundle already has an entry for `name`.
    pub fn contains(&self, name: &Name) -> bool {
        self.names.contains(&name_key(name))
    }

    /// Append one record set.
    pub fn push(&mut self, set: &RecordSet) -> Result<(), WriteError> {
        if self.names.len() >= MAX_ENTRIES {
            return Err(WriteError::TooManyEntries);
        }
        let key = name_key(&set.name);
        if self.names.contains(&key) {
            return Err(WriteError::DuplicateName);
        }
        let line = serde_json::to_vec(&set.to_json()).map_err(io::Error::other)?;
        // Leave room for a signature line, about 160 bytes.
        if line.len() > MAX_LINE_BYTES || self.bytes + line.len() as u64 + 1 > MAX_FILE_BYTES - 256
        {
            return Err(WriteError::TooLarge);
        }
        self.line(&line)?;
        self.names.insert(key);
        Ok(())
    }

    /// Finish the bundle, signed with the ed25519 key whose seed is `seed` when given, and
    /// return the output.
    pub fn finish(mut self, seed: Option<&[u8; 32]>) -> io::Result<W> {
        if let Some(seed) = seed {
            let key = SigningKey::from_bytes(seed);
            let digest = self.hasher.finalize_reset();
            let mut message = Vec::with_capacity(SIGNATURE_DOMAIN.len() + digest.len());
            message.extend_from_slice(SIGNATURE_DOMAIN);
            message.extend_from_slice(&digest);
            let sig = key.sign(&message);
            let line = format!(
                "{{\"bundle_signature\":{{\"key\":\"{}\",\"sig\":\"{}\"}}}}\n",
                crate::record::hex(key.verifying_key().as_bytes()),
                Base64::encode_string(&sig.to_bytes())
            );
            self.out.write_all(line.as_bytes())?;
        }
        self.out.flush()?;
        Ok(self.out)
    }

    fn line(&mut self, line: &[u8]) -> io::Result<()> {
        self.out.write_all(line)?;
        self.out.write_all(b"\n")?;
        self.hasher.update(line);
        self.hasher.update(b"\n");
        self.bytes += line.len() as u64 + 1;
        Ok(())
    }
}

/// The ed25519 public key of the signing seed `seed`.
pub fn public_key(seed: &[u8; 32]) -> [u8; 32] {
    SigningKey::from_bytes(seed).verifying_key().to_bytes()
}

#[cfg(test)]
mod tests;
