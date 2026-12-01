//! Acceptance rules for `application/x-acestream-transport` payloads in the open resolver
//! protocol (`docs/protocol/open-resolver-v1.md` §4.2).
//!
//! These rules are stricter than the transport decoder the catalog path uses: every payload a
//! resolver, relay or bundle delivers must carry an end-to-end integrity anchor (a usable RSA
//! source key for live, piece hashes for VOD), and the descriptor kinds that have none (HLS
//! origins, multi-file and metainfo-shaped descriptors) are rejected outright.

use crate::bencode::Bencode;
use crate::transport::{decode_transport_source, TransportSource};

/// Largest accepted payload, in bytes (spec §4.2 "Maximum size").
pub const MAX_PAYLOAD_BYTES: usize = 1024 * 1024;
/// The AceStream wire chunk size every accepted descriptor uses.
pub const CHUNK_LENGTH: i64 = 16_384;
/// Largest accepted piece length.
pub const MAX_PIECE_LENGTH: i64 = 8 * 1024 * 1024;

/// How an accepted payload is classified.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PayloadClass {
    /// No `pieces`: pieces are checked against the source key's signatures.
    Live,
    /// Root-level `pieces`: pieces are checked against their SHA-1 hashes.
    Vod,
}

/// Why a payload was not accepted. Every variant is a rejection: no rule is ever relaxed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rejection {
    TooLarge,
    /// Not a version-2 wrapped transport whose body decrypts, unpads and decodes to exactly
    /// one bencoded dictionary.
    Malformed,
    /// An HLS origin descriptor: no integrity anchor.
    Hls,
    /// A `files` key: multi-file descriptors are not supported.
    MultiFile,
    /// An `info` key: metainfo geometry is not carried by this media type.
    Metainfo,
    /// `pieces` present but not a non-empty multiple of 20 bytes.
    InvalidPieces,
    /// `premium` is `1`: protected content is out of scope.
    Protected,
    /// `premium` is neither absent, `0` nor `1`.
    InvalidProtection,
    /// `piece_length` / `chunk_length` missing or out of range.
    Geometry,
    /// `name`, `bitrate`, `authmethod` or `pubkey` missing or of the wrong type.
    Identity,
    /// A live descriptor whose `authmethod` is not `RSA` or whose `pubkey` fails the strict
    /// source-key rule.
    SourceKey,
    /// A VOD descriptor whose `length` is missing or disagrees with its piece count.
    VodLength,
}

impl std::fmt::Display for Rejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::TooLarge => "payload too large",
            Self::Malformed => "malformed transport",
            Self::Hls => "HLS origin descriptors are not accepted",
            Self::MultiFile => "multi-file descriptors are not accepted",
            Self::Metainfo => "metainfo descriptors are not accepted",
            Self::InvalidPieces => "invalid piece table",
            Self::Protected => "protected content",
            Self::InvalidProtection => "invalid protection marker",
            Self::Geometry => "invalid piece geometry",
            Self::Identity => "missing swarm identity fields",
            Self::SourceKey => "live descriptor without a usable source key",
            Self::VodLength => "VOD length does not match its piece table",
        })
    }
}

impl std::error::Error for Rejection {}

/// Apply every §4.2 acceptance rule to a wrapped transport.
pub fn accept_acestream_transport(payload: &[u8]) -> Result<PayloadClass, Rejection> {
    if payload.len() > MAX_PAYLOAD_BYTES {
        return Err(Rejection::TooLarge);
    }
    // Magic, version 00 02, whole AES blocks, every PKCS#7 byte, exactly one bencoded
    // dictionary with no trailing bytes. A malformed `pieces` table also fails here.
    let descriptor = match decode_transport_source(payload) {
        Ok(TransportSource::Swarm(descriptor)) => descriptor,
        Ok(TransportSource::Hls(_)) => return Err(Rejection::Hls),
        Err(crate::WireError::Hls(_)) => return Err(Rejection::Hls),
        Err(crate::WireError::Invalid("invalid VOD pieces")) => {
            return Err(Rejection::InvalidPieces)
        }
        Err(_) => return Err(Rejection::Malformed),
    };
    let raw = &descriptor.raw;
    // Classification comes first: an `hls` type is rejected even when malformed otherwise.
    if raw.get(b"type").and_then(Bencode::as_bytes) == Some(b"hls") {
        return Err(Rejection::Hls);
    }
    if raw.get(b"files").is_some() {
        return Err(Rejection::MultiFile);
    }
    if raw.get(b"info").is_some() {
        return Err(Rejection::Metainfo);
    }
    let class = match raw.get(b"pieces") {
        None => PayloadClass::Live,
        Some(Bencode::Bytes(pieces)) if !pieces.is_empty() && pieces.len() % 20 == 0 => {
            PayloadClass::Vod
        }
        Some(_) => return Err(Rejection::InvalidPieces),
    };
    match raw.get(b"premium") {
        None | Some(Bencode::Int(0)) => {}
        Some(Bencode::Int(1)) => return Err(Rejection::Protected),
        Some(_) => return Err(Rejection::InvalidProtection),
    }
    let piece_length = positive(raw, b"piece_length").ok_or(Rejection::Geometry)?;
    let chunk_length = positive(raw, b"chunk_length").ok_or(Rejection::Geometry)?;
    if chunk_length != CHUNK_LENGTH
        || piece_length % CHUNK_LENGTH != 0
        || piece_length > MAX_PIECE_LENGTH
    {
        return Err(Rejection::Geometry);
    }
    let identity = raw.get(b"name").and_then(Bencode::as_bytes).is_some()
        && raw.get(b"bitrate").and_then(Bencode::as_int).is_some()
        && raw.get(b"authmethod").is_some()
        && raw.get(b"pubkey").is_some();
    if !identity {
        return Err(Rejection::Identity);
    }
    match class {
        PayloadClass::Live => {
            let rsa = raw.get(b"authmethod").and_then(Bencode::as_bytes) == Some(b"RSA");
            let key = raw.get(b"pubkey").and_then(Bencode::as_bytes);
            if !rsa
                || key
                    .and_then(crate::live_auth::check_source_pubkey)
                    .is_none()
            {
                return Err(Rejection::SourceKey);
            }
        }
        PayloadClass::Vod => {
            let length = positive(raw, b"length").ok_or(Rejection::VodLength)?;
            let pieces = descriptor.pieces.len() as u64;
            if (length as u64).div_ceil(piece_length as u64) != pieces {
                return Err(Rejection::VodLength);
            }
        }
    }
    Ok(class)
}

fn positive(raw: &Bencode, key: &[u8]) -> Option<i64> {
    raw.get(key)
        .and_then(Bencode::as_int)
        .filter(|value| *value > 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::live_auth::LiveSourceAuth;
    use crate::transport::encode_transport;
    use std::collections::BTreeMap;

    fn dict(entries: Vec<(&str, Bencode)>) -> Bencode {
        Bencode::Dict(
            entries
                .into_iter()
                .map(|(key, value)| (key.as_bytes().to_vec(), value))
                .collect::<BTreeMap<_, _>>(),
        )
    }

    fn bytes(value: &[u8]) -> Bencode {
        Bencode::Bytes(value.to_vec())
    }

    fn live(pubkey: Vec<u8>) -> Vec<(&'static str, Bencode)> {
        vec![
            ("authmethod", bytes(b"RSA")),
            ("bitrate", Bencode::Int(1_000_000)),
            ("chunk_length", Bencode::Int(CHUNK_LENGTH)),
            ("name", bytes(b"Synthetic")),
            ("piece_length", Bencode::Int(65_536)),
            ("pubkey", Bencode::Bytes(pubkey)),
        ]
    }

    fn key() -> Vec<u8> {
        LiveSourceAuth::generate().pubkey_der()
    }

    fn with(
        mut entries: Vec<(&'static str, Bencode)>,
        key: &'static str,
        value: Bencode,
    ) -> Bencode {
        entries.retain(|(name, _)| *name != key);
        entries.push((key, value));
        dict(entries)
    }

    #[test]
    fn a_live_descriptor_with_a_usable_key_is_accepted() {
        let payload = encode_transport(&dict(live(key())));
        assert_eq!(accept_acestream_transport(&payload), Ok(PayloadClass::Live));
    }

    #[test]
    fn a_live_descriptor_without_a_usable_key_is_rejected() {
        for pubkey in [b"synthetic-key".to_vec(), Vec::new()] {
            let payload = encode_transport(&dict(live(pubkey)));
            assert_eq!(
                accept_acestream_transport(&payload),
                Err(Rejection::SourceKey)
            );
        }
        let payload = encode_transport(&with(live(key()), "authmethod", bytes(b"DSA")));
        assert_eq!(
            accept_acestream_transport(&payload),
            Err(Rejection::SourceKey)
        );
        let mut missing = live(key());
        missing.retain(|(name, _)| *name != "pubkey");
        assert_eq!(
            accept_acestream_transport(&encode_transport(&dict(missing))),
            Err(Rejection::Identity)
        );
    }

    #[test]
    fn descriptor_kinds_without_an_anchor_are_rejected() {
        let hls = dict(vec![
            ("type", bytes(b"hls")),
            (
                "manifest_url",
                bytes(b"https://origin.example.invalid/live.m3u8"),
            ),
        ]);
        assert_eq!(
            accept_acestream_transport(&encode_transport(&hls)),
            Err(Rejection::Hls)
        );
        for (key, rejection) in [
            ("files", Rejection::MultiFile),
            ("info", Rejection::Metainfo),
        ] {
            let payload = encode_transport(&with(live(self::key()), key, Bencode::Int(0)));
            assert_eq!(
                accept_acestream_transport(&payload),
                Err(rejection),
                "{key}"
            );
        }
    }

    #[test]
    fn protection_and_geometry_are_checked() {
        let base = live(key());
        let cases = [
            ("premium", Bencode::Int(1), Rejection::Protected),
            ("premium", Bencode::Int(2), Rejection::InvalidProtection),
            ("chunk_length", Bencode::Int(8_192), Rejection::Geometry),
            ("piece_length", Bencode::Int(65_537), Rejection::Geometry),
            (
                "piece_length",
                Bencode::Int(16 * 1024 * 1024),
                Rejection::Geometry,
            ),
            ("bitrate", bytes(b"1"), Rejection::Identity),
        ];
        for (key, value, rejection) in cases {
            let payload = encode_transport(&with(base.clone(), key, value));
            assert_eq!(
                accept_acestream_transport(&payload),
                Err(rejection),
                "{key}"
            );
        }
        let public = encode_transport(&with(base, "premium", Bencode::Int(0)));
        assert_eq!(accept_acestream_transport(&public), Ok(PayloadClass::Live));
    }

    #[test]
    fn vod_needs_a_piece_table_matching_its_length() {
        let mut entries = live(b"synthetic-key".to_vec());
        entries.push(("pieces", Bencode::Bytes(vec![7; 40])));
        let vod = |length| encode_transport(&with(entries.clone(), "length", Bencode::Int(length)));
        assert_eq!(
            accept_acestream_transport(&vod(65_537)),
            Ok(PayloadClass::Vod)
        );
        assert_eq!(
            accept_acestream_transport(&vod(65_536)),
            Err(Rejection::VodLength)
        );
        assert_eq!(
            accept_acestream_transport(&encode_transport(&dict(entries.clone()))),
            Err(Rejection::VodLength)
        );
        let bad = encode_transport(&with(entries, "pieces", Bencode::Bytes(vec![7; 21])));
        assert_eq!(
            accept_acestream_transport(&bad),
            Err(Rejection::InvalidPieces)
        );
    }

    #[test]
    fn malformed_and_oversized_payloads_are_rejected() {
        assert_eq!(
            accept_acestream_transport(b"not a transport"),
            Err(Rejection::Malformed)
        );
        let mut payload = encode_transport(&dict(live(key())));
        payload[18..20].copy_from_slice(&[0, 1]);
        assert_eq!(
            accept_acestream_transport(&payload),
            Err(Rejection::Malformed)
        );
        assert_eq!(
            accept_acestream_transport(&vec![0; MAX_PAYLOAD_BYTES + 1]),
            Err(Rejection::TooLarge)
        );
    }

    #[test]
    fn source_keys_follow_the_strict_rule() {
        use crate::live_auth::check_source_pubkey;
        let der = key();
        assert_eq!(check_source_pubkey(&der), Some(96));
        let mut trailing = der.clone();
        trailing.push(0);
        assert_eq!(check_source_pubkey(&trailing), None);
        assert_eq!(check_source_pubkey(&der[..der.len() - 1]), None);
        assert_eq!(check_source_pubkey(b"synthetic-key"), None);
        assert_eq!(check_source_pubkey(&vec![0x30; 2049]), None);
    }
}
