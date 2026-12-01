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
//! The header's `created` is the oldest time any included `acestream:` entry was vouched for:
//! a saved descriptor's catalog answer, or an imported bundle's own `created`. A bundle vouches
//! on its own for 30 days after `created` (spec §6.3), so re-exporting never extends how long a
//! mapping answers. Entries past that age are left out.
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
use std::collections::HashSet;
use std::fmt;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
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
    /// Entries that no longer pass their checks (an expired attestation, for example), or
    /// that the bundle they came from no longer vouches for (older than 30 days).
    pub unusable: usize,
    /// Imported entries for a name already written, or from a bundle not trusted for content
    /// ids.
    pub skipped: usize,
    /// Imported bundles that could not be read or failed validation.
    pub unreadable_bundles: usize,
    /// Imported bundles left out because their entries would take the export over its entry
    /// or size limit.
    pub oversized_bundles: usize,
    /// When the export stops vouching on its own for its content-id entries (`created` plus
    /// 30 days), if it has any that rest on it.
    pub vouches_until: Option<u64>,
}

/// Room kept for the header line in the size budget.
const HEADER_RESERVE: u64 = 4 * 1024;
/// Room [`Writer`] keeps for a signature line.
const SIGNATURE_RESERVE: u64 = 256;

/// What the export will hold so far, against the bundle limits.
#[derive(Default)]
struct Budget {
    entries: usize,
    bytes: u64,
}

impl Budget {
    /// The encoded size of `entries`, or `None` when one does not encode.
    fn measure(entries: &[Pending]) -> Option<u64> {
        entries.iter().try_fold(0u64, |total, entry| {
            let line = serde_json::to_vec(&entry.set.to_json()).ok()?;
            Some(total + line.len() as u64 + 1)
        })
    }

    /// Add `entries` if the result stays within the limits.
    fn admit(&mut self, entries: &[Pending]) -> bool {
        let Some(bytes) = Self::measure(entries) else {
            return false;
        };
        let fits = self.entries + entries.len() <= format::MAX_ENTRIES
            && HEADER_RESERVE + self.bytes + bytes <= format::MAX_FILE_BYTES - SIGNATURE_RESERVE;
        if fits {
            self.entries += entries.len();
            self.bytes += bytes;
        }
        fits
    }
}

/// Why an export failed.
#[derive(Debug)]
pub enum ExportError {
    Io(io::Error),
    /// The bundle would be over a size or count limit. Nothing is written.
    Write(format::WriteError),
    /// The finished bundle failed validation: a bug, never written.
    SelfCheck(format::BundleError),
}

impl fmt::Display for ExportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "{error}"),
            Self::Write(error) => write!(
                f,
                "{error}; nothing was written (import fewer bundles or export from a smaller store)"
            ),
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

/// One entry to write, and when its `acestream:` mapping was vouched for (`None` for an entry
/// that checks itself or rests only on its attestations' own times).
struct Pending {
    set: RecordSet,
    vouched_at: Option<u64>,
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
    let mut pending = Vec::new();
    let mut names = HashSet::new();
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
        if !format::vouches_at(Some(row.at), now)
            || verify_set(&name, &set, &TransportRules, now).is_err()
        {
            summary.unusable += 1;
            continue;
        }
        names.insert(name);
        pending.push(Pending {
            set,
            vouched_at: Some(row.at),
        });
        summary.catalog += 1;
    }
    // The saved descriptors are at most 512 small rows: always within the limits.
    let mut budget = Budget::default();
    if !budget.admit(&pending) {
        return Err(ExportError::Write(format::WriteError::TooLarge));
    }
    for config in bundles::list_imported(imported_dir)? {
        // A bundle's entries go in whole or not at all: one that fails part-way adds nothing.
        let mut from_bundle = Vec::new();
        let mut counts = ExportSummary::default();
        match export_imported(&config, &names, &mut from_bundle, &mut counts, now) {
            // A bundle that would take the export over a limit is left out whole.
            Ok(()) if !budget.admit(&from_bundle) => summary.oversized_bundles += 1,
            Ok(()) => {
                names.extend(
                    from_bundle
                        .iter()
                        .map(|entry: &Pending| entry.set.name.clone()),
                );
                summary.imported += counts.imported;
                summary.unusable += counts.unusable;
                summary.skipped += counts.skipped;
                pending.append(&mut from_bundle);
            }
            Err(_) => summary.unreadable_bundles += 1,
        }
    }
    let oldest = pending.iter().filter_map(|entry| entry.vouched_at).min();
    let created = oldest.unwrap_or(now).min(now);
    summary.vouches_until = oldest.map(|_| created.saturating_add(format::SOURCE_VOUCH_MAX_AGE));
    let mut writer = Writer::new(Vec::new(), Some(created))?;
    for entry in &pending {
        writer.push(&entry.set)?;
    }
    let bytes = writer.finish(seed)?;
    let expected = seed.map(format::public_key);
    format::scan(bytes.as_slice(), &TransportRules, now, expected.as_ref())
        .map_err(ExportError::SelfCheck)?;
    Ok((bytes, summary))
}

/// Collect the usable entries of one imported bundle into `out`, skipping names in `names`.
fn export_imported(
    config: &BundleConfig,
    names: &HashSet<Name>,
    out: &mut Vec<Pending>,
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
    let vouches = config.vouches() && format::vouches_at(index.created, now);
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
        // Content-id entries only from a bundle trusted for them, even if one carries an
        // attestation: which attesters an importer trusts is the importer's setting, and a
        // signed export would put this client's signature behind the mapping. Self-checking
        // entries need no voucher.
        let vouched = matches!(set.name, Name::AceStream(_));
        if names.contains(&set.name) || (vouched && !config.vouches()) {
            summary.skipped += 1;
            continue;
        }
        if vouched && !vouches {
            // Past its bundle's 30 days: this client would not use it either.
            summary.unusable += 1;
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
        out.push(Pending {
            vouched_at: if vouched { index.created } else { None },
            set,
        });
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

#[cfg(test)]
mod tests;
