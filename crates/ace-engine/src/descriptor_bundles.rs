//! `outpace descriptors export` and `outpace descriptors import` (#615): descriptor bundles
//! (`docs/protocol/open-resolver-v1.md` §6) for offline, serverless sharing.
//!
//! Export writes one bundle from the local stores, each entry with its own provenance:
//!
//! - the saved catalog descriptors (`descriptor_fallback`) as `acestream:` entries with an
//!   empty chain and the origin `catalog`. Only rows that kept the catalog's raw transport can
//!   be exported; rows saved by an older version gain it on the catalog's next answer;
//! - the entries of the imported bundles, with the origin `bundle`. Content-id entries come only
//!   from bundles imported as trusted for content ids, so an export never vouches for a mapping
//!   this client would not use itself.
//!
//! Every entry is checked exactly as an importer will check it, and the finished bundle is
//! validated as a whole before it is written, so an export is never one an import rejects.
//! Import validates the same way and stores a copy in the imported store
//! ([`crate::resolvers::bundles`]).

use crate::ace_provider::descriptor_fallback;
use crate::resolvers::bundles::{self, BundleConfig};
use crate::resolvers::TransportRules;
use ace_resolve::bundle::{self as format, Writer};
use ace_resolve::record::{
    verify_set, Claim, ContentRecord, Origin, RecordSet, VerifyError, ACESTREAM_TRANSPORT,
};
use ace_resolve::Name;
use std::fmt;
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;

/// What an export wrote and left out.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ExportSummary {
    /// Saved catalog descriptors written.
    pub catalog: usize,
    /// Imported bundle entries written.
    pub imported: usize,
    /// Saved catalog descriptors without a kept transport.
    pub without_transport: usize,
    /// Entries that no longer pass their checks (an expired attestation, for example).
    pub unusable: usize,
    /// Imported entries for a name already written, or from a bundle not trusted for content
    /// ids.
    pub skipped: usize,
    /// Imported bundles that could not be read or failed validation.
    pub unreadable_bundles: usize,
}

/// Why an export failed.
#[derive(Debug)]
pub enum ExportError {
    Io(io::Error),
    /// The bundle is over a size or count limit.
    Write(format::WriteError),
    /// The finished bundle failed validation: a bug, never written.
    SelfCheck(format::BundleError),
}

impl fmt::Display for ExportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "{error}"),
            Self::Write(error) => write!(f, "{error}"),
            Self::SelfCheck(error) => {
                write!(f, "the exported bundle failed its own check: {error}")
            }
        }
    }
}

impl std::error::Error for ExportError {}

impl From<io::Error> for ExportError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<format::WriteError> for ExportError {
    fn from(error: format::WriteError) -> Self {
        Self::Write(error)
    }
}

/// Build a bundle from the stores under `descriptor_dir` and `imported_dir`, signed with the
/// ed25519 seed `seed` when given, at Unix time `now`.
pub fn export(
    descriptor_dir: &Path,
    imported_dir: &Path,
    seed: Option<&[u8; 32]>,
    now: u64,
) -> Result<(Vec<u8>, ExportSummary), ExportError> {
    let mut summary = ExportSummary::default();
    let mut writer = Writer::new(Vec::new(), Some(now))?;
    let saved = descriptor_fallback::read_for_export(descriptor_dir)?;
    summary.without_transport = saved.without_transport;
    for row in saved.rows {
        let name = Name::AceStream(row.key);
        let set = RecordSet {
            name: name.clone(),
            chain: Vec::new(),
            content: ContentRecord::new(ACESTREAM_TRANSPORT, row.transport.to_vec()),
            claim: Claim {
                origin: Origin::Catalog,
                hops: 0,
            },
        };
        if verify_set(&name, &set, &TransportRules, now).is_err() {
            summary.unusable += 1;
            continue;
        }
        writer.push(&set)?;
        summary.catalog += 1;
    }
    for config in bundles::list_imported(imported_dir)? {
        if export_imported(&config, &mut writer, &mut summary, now).is_err() {
            summary.unreadable_bundles += 1;
        }
    }
    let bytes = writer.finish(seed)?;
    let expected = seed.map(format::public_key);
    format::scan(bytes.as_slice(), &TransportRules, now, expected.as_ref())
        .map_err(ExportError::SelfCheck)?;
    Ok((bytes, summary))
}

/// Copy the usable entries of one imported bundle into `writer`.
fn export_imported(
    config: &BundleConfig,
    writer: &mut Writer<Vec<u8>>,
    summary: &mut ExportSummary,
    now: u64,
) -> Result<(), format::BundleError> {
    let io = |error: io::Error| format::BundleError::Io(error.kind());
    let mut file = std::fs::File::open(config.path()).map_err(io)?;
    let index = format::scan(
        BufReader::new(&file),
        &TransportRules,
        now,
        config.signer().as_ref(),
    )?;
    let mut located: Vec<_> = index.iter().collect();
    located.sort_by_key(|entry| entry.offset);
    for entry in located {
        let mut line = vec![0; entry.len as usize];
        file.seek(SeekFrom::Start(entry.offset)).map_err(io)?;
        file.read_exact(&mut line).map_err(io)?;
        if !entry.matches(&line) {
            return Err(format::BundleError::Entry { line: 0 });
        }
        let Ok(mut set) = RecordSet::decode(&line) else {
            return Err(format::BundleError::Entry { line: 0 });
        };
        let vouched = matches!(set.name, Name::AceStream(_));
        if writer.contains(&set.name) || (vouched && !config.vouches()) {
            summary.skipped += 1;
            continue;
        }
        match verify_set(&set.name.clone(), &set, &TransportRules, now) {
            Ok(checked) if !checked.in_skew_window(now) => {}
            Ok(_) | Err(VerifyError::Expired) => {
                summary.unusable += 1;
                continue;
            }
            Err(_) => return Err(format::BundleError::Entry { line: 0 }),
        }
        set.claim.origin = Origin::Bundle;
        writer
            .push(&set)
            .map_err(|_| format::BundleError::TooManyEntries)?;
        summary.imported += 1;
    }
    Ok(())
}

/// Read a signing key file: the 32-byte ed25519 seed, raw or as 64 hex characters.
pub fn read_signing_seed(path: &Path) -> io::Result<[u8; 32]> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(256)
        .read_to_end(&mut bytes)?;
    if let Ok(seed) = <[u8; 32]>::try_from(bytes.as_slice()) {
        return Ok(seed);
    }
    let text = std::str::from_utf8(&bytes).unwrap_or_default().trim();
    let mut seed = [0; 32];
    if text.len() == 64 && hex::decode_to_slice(text, &mut seed).is_ok() {
        return Ok(seed);
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "the signing key file must hold a 32-byte ed25519 seed, raw or as 64 hex characters",
    ))
}

/// Write `bytes` to `path` as an owner-private file (bundles show what their creator watched).
pub fn write_private_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

#[cfg(test)]
mod tests;
