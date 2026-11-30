//! Content and pointer records (spec §3), and the one verification function each namespace has
//! (spec §7.1).
//!
//! Payload formats stay outside this crate: a caller describes the media types it accepts
//! through [`PayloadRules`], so AceStream transport decoding never leaks in here.

use crate::name::{Name, Namespace};
use sha2::{Digest, Sha256};
use std::fmt;

/// Largest payload a content record may carry (spec §3.3).
pub const MAX_PAYLOAD_BYTES: usize = 1024 * 1024;
/// The AceStream transport descriptor media type (spec §4.2).
pub const ACESTREAM_TRANSPORT: &str = "application/x-acestream-transport";

/// A `sha256:` content hash: the SHA-256 of a payload's bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ContentHash(pub [u8; 32]);

impl ContentHash {
    pub fn of(payload: &[u8]) -> Self {
        Self(Sha256::digest(payload).into())
    }

    /// The `sha256:` name this hash is.
    pub fn name(&self) -> Name {
        Name::Sha256(self.0)
    }
}

/// A payload, its media type and its content hash (spec §3.3). Immutable: its identity is its
/// hash, which covers the payload bytes only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContentRecord {
    hash: ContentHash,
    media_type: Box<str>,
    payload: Vec<u8>,
}

impl ContentRecord {
    /// A record for `payload`, hashing it.
    pub fn new(media_type: &str, payload: Vec<u8>) -> Self {
        Self {
            hash: ContentHash::of(&payload),
            media_type: media_type.into(),
            payload,
        }
    }

    /// A record as received, with the hash it claims. [`verify`] recomputes it.
    pub fn from_parts(hash: ContentHash, media_type: &str, payload: Vec<u8>) -> Self {
        Self {
            hash,
            media_type: media_type.into(),
            payload,
        }
    }

    pub fn hash(&self) -> &ContentHash {
        &self.hash
    }

    pub fn media_type(&self) -> &str {
        &self.media_type
    }

    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    pub fn into_payload(self) -> Vec<u8> {
        self.payload
    }
}

/// A signed "name → content hash" statement by the owner of a `key:` name (spec §3.4), with
/// BEP 44 mutable-item semantics. Its signature, sequence and expiry rules are checked by the
/// `key:` source (#616).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PointerRecord {
    pub name: Name,
    /// The content the pointer names (`h`).
    pub target: ContentHash,
    /// The target's media type (`t`).
    pub media_type: Box<str>,
    /// The BEP 44 sequence number.
    pub seq: u64,
    /// Expiry, in Unix seconds (`x`).
    pub expires_at: u64,
    /// The ed25519 signature over the BEP 44 signing input.
    pub signature: [u8; 64],
}

/// What a caller knows about the payload formats it accepts.
pub trait PayloadRules {
    /// Whether `payload` passes `media_type`'s acceptance rules (spec §4.1).
    fn accepts(&self, media_type: &str, payload: &[u8]) -> bool;
    /// The `btih` infohash `payload` derives, for media types and payloads that define one
    /// (live AceStream transports only, spec §2.4).
    fn btih(&self, media_type: &str, payload: &[u8]) -> Option<[u8; 20]>;
}

/// Why an answer failed its namespace's check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyError {
    TooLarge,
    /// The payload does not hash to the record's claimed hash.
    HashMismatch,
    /// The media type is unknown, or the payload fails its acceptance rules.
    Unacceptable,
    /// The answer is for a different name.
    WrongName,
    /// The payload defines no `btih` derivation (for example, a VOD transport).
    NoDerivation,
    /// The namespace's check is not implemented yet (`key:`, #616).
    Unsupported(Namespace),
}

impl fmt::Display for VerifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge => f.write_str("payload too large"),
            Self::HashMismatch => f.write_str("payload does not match its content hash"),
            Self::Unacceptable => f.write_str("payload is not acceptable for its media type"),
            Self::WrongName => f.write_str("answer is for a different name"),
            Self::NoDerivation => f.write_str("payload defines no infohash"),
            Self::Unsupported(namespace) => write!(f, "{namespace}: names are not supported yet"),
        }
    }
}

impl std::error::Error for VerifyError {}

/// Check a content record answering `name`: the checks every namespace shares, then that
/// namespace's own. This is the namespace's one verification function; trust in a vouched
/// (`acestream:`) answer comes from its source, which the chain checks.
pub fn verify(
    name: &Name,
    record: &ContentRecord,
    rules: &impl PayloadRules,
) -> Result<(), VerifyError> {
    if record.payload.len() > MAX_PAYLOAD_BYTES {
        return Err(VerifyError::TooLarge);
    }
    if ContentHash::of(&record.payload) != record.hash {
        return Err(VerifyError::HashMismatch);
    }
    if !rules.accepts(&record.media_type, &record.payload) {
        return Err(VerifyError::Unacceptable);
    }
    match name {
        Name::Sha256(hash) if *hash == record.hash.0 => Ok(()),
        Name::Sha256(_) => Err(VerifyError::WrongName),
        Name::Btih(_) => check_btih(name, rules.btih(&record.media_type, &record.payload)),
        Name::AceStream(_) if &*record.media_type == ACESTREAM_TRANSPORT => Ok(()),
        Name::AceStream(_) => Err(VerifyError::Unacceptable),
        Name::Key { .. } => Err(VerifyError::Unsupported(Namespace::Key)),
    }
}

/// The `btih:` check alone, for callers that already derived the infohash from a decoded
/// payload: the derived identity must equal the name's body.
pub fn check_btih(name: &Name, derived: Option<[u8; 20]>) -> Result<(), VerifyError> {
    let Name::Btih(expected) = name else {
        return Err(VerifyError::WrongName);
    };
    match derived {
        Some(derived) if derived == *expected => Ok(()),
        Some(_) => Err(VerifyError::WrongName),
        None => Err(VerifyError::NoDerivation),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Accepts everything; a payload's first 20 bytes are its "infohash" when it starts with
    /// `L` (a synthetic live payload).
    struct Rules;

    impl PayloadRules for Rules {
        fn accepts(&self, media_type: &str, _payload: &[u8]) -> bool {
            media_type == ACESTREAM_TRANSPORT
        }
        fn btih(&self, _media_type: &str, payload: &[u8]) -> Option<[u8; 20]> {
            (payload.first() == Some(&b'L') && payload.len() >= 20)
                .then(|| payload[..20].try_into().unwrap())
        }
    }

    fn live() -> ContentRecord {
        ContentRecord::new(
            ACESTREAM_TRANSPORT,
            b"L-synthetic-live-payload-bytes".to_vec(),
        )
    }

    #[test]
    fn sha256_names_check_the_payload_hash() {
        let record = live();
        assert_eq!(verify(&record.hash().name(), &record, &Rules), Ok(()));
        assert_eq!(
            verify(&Name::Sha256([0; 32]), &record, &Rules),
            Err(VerifyError::WrongName)
        );
        let forged = ContentRecord::from_parts(
            ContentHash([0; 32]),
            ACESTREAM_TRANSPORT,
            record.payload().to_vec(),
        );
        assert_eq!(
            verify(&Name::Sha256([0; 32]), &forged, &Rules),
            Err(VerifyError::HashMismatch)
        );
    }

    #[test]
    fn btih_names_check_the_derived_identity() {
        let record = live();
        let derived: [u8; 20] = record.payload()[..20].try_into().unwrap();
        assert_eq!(verify(&Name::Btih(derived), &record, &Rules), Ok(()));
        assert_eq!(
            verify(&Name::Btih([1; 20]), &record, &Rules),
            Err(VerifyError::WrongName)
        );
        let vod = ContentRecord::new(ACESTREAM_TRANSPORT, b"V-synthetic-vod".to_vec());
        assert_eq!(
            verify(&Name::Btih([1; 20]), &vod, &Rules),
            Err(VerifyError::NoDerivation)
        );
        assert_eq!(
            check_btih(&Name::AceStream(derived), Some(derived)),
            Err(VerifyError::WrongName)
        );
    }

    #[test]
    fn acestream_names_need_a_transport_and_key_names_are_reserved() {
        let record = live();
        assert_eq!(verify(&Name::AceStream([2; 20]), &record, &Rules), Ok(()));
        let other = ContentRecord::new("text/plain", b"x".to_vec());
        assert_eq!(
            verify(&Name::AceStream([2; 20]), &other, &Rules),
            Err(VerifyError::Unacceptable)
        );
        let key = Name::Key {
            key: [3; 32],
            label: None,
        };
        assert_eq!(
            verify(&key, &record, &Rules),
            Err(VerifyError::Unsupported(Namespace::Key))
        );
    }

    #[test]
    fn oversized_payloads_are_rejected_before_hashing() {
        let record = ContentRecord::new(ACESTREAM_TRANSPORT, vec![0; MAX_PAYLOAD_BYTES + 1]);
        assert_eq!(
            verify(&record.hash().name(), &record, &Rules),
            Err(VerifyError::TooLarge)
        );
    }
}
