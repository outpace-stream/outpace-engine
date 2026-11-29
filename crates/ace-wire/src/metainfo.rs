//! Strict, bounded decoding of exported torrent metainfo.
//!
//! This is deliberately separate from encrypted `AceStreamTransport` decoding. Identity
//! covers the original encoded `info` value, never a reserialized dictionary.
//!
//! A single-file `info` carries `length`; a multi-file `info` carries a `files` list
//! instead (never both). Multi-file geometry is torrent-wide: pieces span the concatenation
//! of every listed file in order, BEP 47 padding entries included, and each file's offset is
//! the checked sum of the lengths before it. File paths are validated display-only text:
//! they never name anything on disk and are never logged.

use crate::bencode::Bencode;
use crate::{Result, WireError};
use sha1::{Digest, Sha1};
use std::collections::BTreeMap;
use std::ops::Range;

const MAX_BYTES: usize = 1_048_576;
const MAX_DEPTH: usize = 32;
const MAX_VALUES: usize = 65_536;
const BLOCK_LENGTH: u64 = 16_384;
const MAX_PIECE_LENGTH: u64 = 8 * 1_048_576;
const MAX_TRACKERS: usize = 128;
const MAX_TRACKER_BYTES: usize = 2_048;
/// Upper bound on `info.files` entries; the shared value budget bounds it further.
pub const MAX_FILES: usize = 8_192;
const MAX_PATH_COMPONENTS: usize = 64;
const MAX_PATH_COMPONENT_BYTES: usize = 255;

/// Validated geometry, piece integrity and discovery data for a VOD torrent.
#[derive(Debug, PartialEq, Eq)]
pub struct Metainfo {
    /// Content protection from the authoritative info dictionary.
    pub protection: crate::protection::Protection,
    pub infohash: [u8; 20],
    pub piece_length: u64,
    /// Torrent-wide byte length: the single file, or every `info.files` entry in order
    /// (padding included).
    pub total_length: u64,
    pub piece_hashes: Vec<[u8; 20]>,
    pub trackers: Vec<String>,
    /// `info.files` in raw order, or `None` for a single-file `info.length` torrent.
    pub files: Option<Vec<MetainfoFile>>,
}

/// One raw `info.files` entry, positioned inside the torrent-wide byte span.
#[derive(Clone, PartialEq, Eq)]
pub struct MetainfoFile {
    /// Offset of the first byte inside the torrent-wide span.
    pub offset: u64,
    /// Byte length; zero-length entries are valid.
    pub length: u64,
    /// BEP 47 padding entry (`attr` contains `p`). Its bytes occupy piece space but are
    /// not content.
    pub padding: bool,
    /// Validated, display-only path components. Never used to build a filesystem path.
    pub path: Vec<String>,
}

impl std::fmt::Debug for MetainfoFile {
    // Names are user content: keep them out of logs and panic messages.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetainfoFile")
            .field("offset", &self.offset)
            .field("length", &self.length)
            .field("padding", &self.padding)
            .field("path_components", &self.path.len())
            .finish()
    }
}

/// Decode one complete exported metainfo file. No prefix recovery or framing guesses.
pub fn decode_metainfo(bytes: &[u8]) -> Result<Metainfo> {
    if bytes.len() > MAX_BYTES {
        return Err(WireError::Invalid("metainfo too large"));
    }
    let mut parser = Parser {
        bytes,
        pos: 0,
        values: 0,
        info_span: None,
    };
    let root = parser.value(0)?;
    if parser.pos != bytes.len() {
        return Err(WireError::Invalid("trailing metainfo bytes"));
    }
    let info = root
        .get(b"info")
        .filter(|v| matches!(v, Bencode::Dict(_)))
        .ok_or(WireError::Invalid("metainfo missing info dictionary"))?;
    let (total_length, files) = match (info.get(b"length"), info.get(b"files")) {
        (Some(_), Some(_)) => {
            return Err(WireError::Invalid("metainfo has both length and files"));
        }
        (_, Some(files)) => {
            let files = decode_files(files)?;
            let total = files
                .last()
                .map(|file| file.offset + file.length)
                .unwrap_or_default();
            if total == 0 {
                return Err(WireError::Invalid("multi-file metainfo has no content"));
            }
            (total, Some(files))
        }
        (_, None) => (positive(info, b"length")?, None),
    };
    let piece_length = positive(info, b"piece length")?;
    if piece_length > MAX_PIECE_LENGTH
        || !piece_length.is_multiple_of(BLOCK_LENGTH)
        || piece_length / BLOCK_LENGTH > u16::MAX as u64
    {
        return Err(WireError::Invalid("unsupported metainfo piece geometry"));
    }
    let pieces = info
        .get(b"pieces")
        .and_then(Bencode::as_bytes)
        .ok_or(WireError::Invalid("metainfo missing binary pieces"))?;
    if pieces.is_empty()
        || !pieces.len().is_multiple_of(20)
        || pieces.len() as u64 / 20 != total_length.div_ceil(piece_length)
    {
        return Err(WireError::Invalid(
            "metainfo piece count does not match length",
        ));
    }
    let span = parser
        .info_span
        .ok_or(WireError::Invalid("metainfo missing info span"))?;
    Ok(Metainfo {
        protection: crate::protection::classify(info.get(b"premium"))?,
        infohash: Sha1::digest(&bytes[span]).into(),
        piece_length,
        total_length,
        piece_hashes: pieces.as_chunks::<20>().0.to_vec(),
        trackers: trackers(&root)?,
        files,
    })
}

/// Decode `info.files` in raw order with checked, contiguous offsets.
fn decode_files(value: &Bencode) -> Result<Vec<MetainfoFile>> {
    let Bencode::List(entries) = value else {
        return Err(WireError::Invalid("invalid metainfo files"));
    };
    if entries.is_empty() || entries.len() > MAX_FILES {
        return Err(WireError::Invalid("invalid metainfo file count"));
    }
    let mut offset = 0u64;
    let mut files = Vec::with_capacity(entries.len());
    for entry in entries {
        if !matches!(entry, Bencode::Dict(_)) {
            return Err(WireError::Invalid("invalid metainfo file entry"));
        }
        let length = entry
            .get(b"length")
            .and_then(Bencode::as_int)
            .and_then(|value| u64::try_from(value).ok())
            .ok_or(WireError::Invalid("invalid metainfo file length"))?;
        let padding = match entry.get(b"attr") {
            None => false,
            Some(Bencode::Bytes(attr)) => attr.contains(&b'p'),
            Some(_) => return Err(WireError::Invalid("invalid metainfo file attr")),
        };
        let path = entry
            .get(b"path")
            .ok_or(WireError::Invalid("missing metainfo file path"))
            .and_then(decode_path)?;
        let end = offset
            .checked_add(length)
            .filter(|end| *end <= i64::MAX as u64)
            .ok_or(WireError::Invalid("metainfo file offsets overflow"))?;
        files.push(MetainfoFile {
            offset,
            length,
            padding,
            path,
        });
        offset = end;
    }
    Ok(files)
}

/// Accept only strict UTF-8 components that cannot address anything outside one name:
/// no separators, NUL or other control characters, and no `.`/`..`.
fn decode_path(value: &Bencode) -> Result<Vec<String>> {
    let Bencode::List(components) = value else {
        return Err(WireError::Invalid("invalid metainfo file path"));
    };
    if components.is_empty() || components.len() > MAX_PATH_COMPONENTS {
        return Err(WireError::Invalid("invalid metainfo file path"));
    }
    components
        .iter()
        .map(|component| {
            let bytes = component
                .as_bytes()
                .filter(|bytes| !bytes.is_empty() && bytes.len() <= MAX_PATH_COMPONENT_BYTES)
                .ok_or(WireError::Invalid("invalid metainfo path component"))?;
            let text = std::str::from_utf8(bytes)
                .map_err(|_| WireError::Invalid("metainfo path is not utf-8"))?;
            if text == "."
                || text == ".."
                || text
                    .chars()
                    .any(|c| c == '/' || c == '\\' || c.is_control())
            {
                return Err(WireError::Invalid("unsafe metainfo path component"));
            }
            Ok(text.to_owned())
        })
        .collect()
}

fn positive(info: &Bencode, key: &[u8]) -> Result<u64> {
    info.get(key)
        .and_then(Bencode::as_int)
        .filter(|value| *value > 0)
        .map(|value| value as u64)
        .ok_or(WireError::Invalid(
            "missing or non-positive metainfo length",
        ))
}

fn trackers(root: &Bencode) -> Result<Vec<String>> {
    let mut urls = Vec::new();
    let mut count = 0;
    if let Some(announce) = root.get(b"announce") {
        add_tracker(announce, &mut urls, &mut count)?;
    }
    if let Some(tiers) = root.get(b"announce-list") {
        let Bencode::List(tiers) = tiers else {
            return Err(WireError::Invalid("invalid announce-list"));
        };
        for tier in tiers {
            let Bencode::List(entries) = tier else {
                return Err(WireError::Invalid("invalid announce tier"));
            };
            for entry in entries {
                add_tracker(entry, &mut urls, &mut count)?;
            }
        }
    }
    Ok(urls)
}

fn add_tracker(value: &Bencode, urls: &mut Vec<String>, count: &mut usize) -> Result<()> {
    *count += 1;
    if *count > MAX_TRACKERS {
        return Err(WireError::Invalid("too many metainfo trackers"));
    }
    let bytes = value
        .as_bytes()
        .filter(|value| !value.is_empty() && value.len() <= MAX_TRACKER_BYTES)
        .ok_or(WireError::Invalid("invalid metainfo tracker"))?;
    let url = std::str::from_utf8(bytes).map_err(|_| WireError::Invalid("tracker is not utf-8"))?;
    let authority = ["http://", "https://", "udp://"]
        .iter()
        .find_map(|prefix| url.strip_prefix(prefix))
        .and_then(|rest| rest.split(['/', '?', '#']).next())
        .filter(|authority| !authority.is_empty());
    if authority.is_none()
        || bytes
            .iter()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
    {
        return Err(WireError::Invalid("invalid metainfo tracker URL"));
    }
    if !urls.iter().any(|existing| existing == url) {
        urls.push(url.to_owned());
    }
    Ok(())
}

/// A dedicated strict parser keeps the permissive peer-message bencode API unchanged.
/// Values and keys share a budget; all byte copies are bounded by the input limit.
struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
    values: usize,
    info_span: Option<Range<usize>>,
}

impl Parser<'_> {
    fn value(&mut self, depth: usize) -> Result<Bencode> {
        self.values += 1;
        if self.values > MAX_VALUES {
            return Err(WireError::Invalid("too many metainfo values"));
        }
        match self.peek()? {
            b'i' => {
                self.pos += 1;
                let token = self.until(b'e')?;
                let digits = token.strip_prefix(b"-").unwrap_or(token);
                if !decimal(digits) || token == b"-0" {
                    return Err(WireError::Invalid("noncanonical metainfo integer"));
                }
                let value = std::str::from_utf8(token)
                    .ok()
                    .and_then(|token| token.parse::<i64>().ok())
                    .ok_or(WireError::Invalid("metainfo integer overflow"))?;
                Ok(Bencode::Int(value))
            }
            b'0'..=b'9' => {
                let token = self.until(b':')?;
                if !decimal(token) {
                    return Err(WireError::Invalid("noncanonical metainfo string length"));
                }
                let len = token.iter().try_fold(0usize, |len, digit| {
                    len.checked_mul(10)?.checked_add((digit - b'0') as usize)
                });
                let end = len
                    .and_then(|len| self.pos.checked_add(len))
                    .ok_or(WireError::Invalid("metainfo string length overflow"))?;
                let bytes = self.bytes.get(self.pos..end).ok_or(WireError::Truncated)?;
                self.pos = end;
                Ok(Bencode::Bytes(bytes.to_vec()))
            }
            b'l' | b'd' if depth >= MAX_DEPTH => {
                Err(WireError::Invalid("metainfo nesting too deep"))
            }
            b'l' => {
                self.pos += 1;
                let mut items = Vec::new();
                while self.peek()? != b'e' {
                    items.push(self.value(depth + 1)?);
                }
                self.pos += 1;
                Ok(Bencode::List(items))
            }
            b'd' => {
                self.pos += 1;
                let mut items = BTreeMap::new();
                while self.peek()? != b'e' {
                    if !self.peek()?.is_ascii_digit() {
                        return Err(WireError::Invalid("metainfo key is not a byte string"));
                    }
                    let Bencode::Bytes(key) = self.value(depth + 1)? else {
                        unreachable!("byte-string token checked above")
                    };
                    if items.contains_key(&key) {
                        return Err(WireError::Invalid("duplicate metainfo key"));
                    }
                    let start = self.pos;
                    let value = self.value(depth + 1)?;
                    if depth == 0 && key == b"info" {
                        self.info_span = Some(start..self.pos);
                    }
                    items.insert(key, value);
                }
                self.pos += 1;
                Ok(Bencode::Dict(items))
            }
            _ => Err(WireError::Invalid("unexpected metainfo token")),
        }
    }

    fn peek(&self) -> Result<u8> {
        self.bytes
            .get(self.pos)
            .copied()
            .ok_or(WireError::Truncated)
    }

    fn until(&mut self, delimiter: u8) -> Result<&[u8]> {
        let start = self.pos;
        let len = self.bytes[start..]
            .iter()
            .position(|byte| *byte == delimiter)
            .ok_or(WireError::Truncated)?;
        self.pos += len + 1;
        Ok(&self.bytes[start..start + len])
    }
}

fn decimal(bytes: &[u8]) -> bool {
    !bytes.is_empty()
        && (bytes.len() == 1 || bytes[0] != b'0')
        && bytes.iter().all(u8::is_ascii_digit)
}
