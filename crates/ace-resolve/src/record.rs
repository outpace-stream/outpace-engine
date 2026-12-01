//! Records (spec §3) and the one verification path every source shares (spec §7.1).
//!
//! A [`RecordSet`] is the unit an API answer, a relay cache entry and a bundle line all carry:
//! a name, the chain of pointer or attestation records binding it to a content hash, and the
//! content record. [`RecordSet::decode`] reads one from its JSON form under the protocol's
//! common JSON rules, and [`verify_set`] runs every check a namespace defines. Bundles (#615)
//! and relays (#614) reuse both unchanged.
//!
//! Payload formats stay outside this crate: a caller describes the media types it accepts
//! through [`PayloadRules`], so AceStream transport decoding never leaks in here.

use crate::bencode::{self, Value};
use crate::json::Object;
use crate::name::Name;
use base64ct::{Base64, Encoding};
use ed25519_dalek::{Signature, VerifyingKey};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::fmt;

/// Largest payload a content record may carry (spec §3.3).
pub const MAX_PAYLOAD_BYTES: usize = 1024 * 1024;
/// The AceStream transport descriptor media type (spec §4.2).
pub const ACESTREAM_TRANSPORT: &str = "application/x-acestream-transport";
/// Largest bencoded pointer value `v` (spec §3.4, the BEP 44 limit).
pub const MAX_POINTER_VALUE_BYTES: usize = 1000;
/// Largest bencoded attestation `a` (spec §3.5).
pub const MAX_ATTESTATION_BYTES: usize = 1024;
/// Most attestations an `acestream:` chain may hold (spec §3.6).
pub const MAX_ATTESTATIONS: usize = 4;
/// Largest pointer `seq` (spec §3.4).
pub const MAX_SEQ: u64 = (1 << 53) - 1;
/// The clock skew every expiry check allows, in seconds (spec §3.2).
pub const CLOCK_SKEW: u64 = 300;
/// The longest validity of a pointer or attestation, in seconds (30 days).
pub const MAX_VALIDITY: u64 = 2_592_000;
/// The attestation signing domain (spec §3.5).
pub const ATTESTATION_DOMAIN: &[u8] = b"open-resolver-v1 attestation\0";
/// Longest media type token in a pointer's `t` (spec §3.4).
const MAX_MEDIA_TYPE_BYTES: usize = 64;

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

    /// A record as received, with the hash it claims. [`verify_set`] recomputes it.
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
/// BEP 44 mutable-item semantics. The key and salt come from the name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pointer {
    pub seq: u64,
    /// The canonical bencoded value `v`, as signed.
    pub value: Vec<u8>,
    pub signature: [u8; 64],
}

impl Pointer {
    /// The BEP 44 signing input for this pointer under `label` (the salt).
    pub fn signing_input(&self, label: Option<&str>) -> Vec<u8> {
        let mut input = Vec::with_capacity(self.value.len() + 96);
        if let Some(salt) = label {
            input.extend_from_slice(b"4:salt");
            bencode::put_bytes(&mut input, salt.as_bytes());
        }
        input.extend_from_slice(b"3:seq");
        bencode::put_int(&mut input, self.seq as i64);
        input.extend_from_slice(b"1:v");
        input.extend_from_slice(&self.value);
        input
    }
}

/// A resolver's signed statement vouching that a vouched-for name refers to some content
/// (spec §3.5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attestation {
    /// The attester's ed25519 public key.
    pub key: [u8; 32],
    /// The canonical bencoded attestation `a`, as signed.
    pub body: Vec<u8>,
    pub signature: [u8; 64],
}

/// A record in a chain (spec §3.6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChainRecord {
    Pointer(Pointer),
    Attestation(Attestation),
}

/// The origin a source claims for a mapping (spec §7.3). A label, never a credential.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Catalog,
    Publisher,
    Operator,
    Bundle,
    Dht,
    Peer,
    Unknown,
}

impl Origin {
    /// Unknown tokens read as [`Origin::Unknown`].
    pub fn from_token(token: &str) -> Self {
        match token {
            "catalog" => Self::Catalog,
            "publisher" => Self::Publisher,
            "operator" => Self::Operator,
            "bundle" => Self::Bundle,
            "dht" => Self::Dht,
            "peer" => Self::Peer,
            _ => Self::Unknown,
        }
    }

    pub const fn token(self) -> &'static str {
        match self {
            Self::Catalog => "catalog",
            Self::Publisher => "publisher",
            Self::Operator => "operator",
            Self::Bundle => "bundle",
            Self::Dht => "dht",
            Self::Peer => "peer",
            Self::Unknown => "unknown",
        }
    }
}

/// The unsigned provenance a record set claims (spec §3.6): it never raises trust.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Claim {
    pub origin: Origin,
    pub hops: u64,
}

impl Default for Claim {
    fn default() -> Self {
        Self {
            origin: Origin::Unknown,
            hops: 0,
        }
    }
}

/// A name, the chain binding it to a content hash, and the content record (spec §3.6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordSet {
    pub name: Name,
    pub chain: Vec<ChainRecord>,
    pub content: ContentRecord,
    pub claim: Claim,
}

/// Why a record set could not be decoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// The document breaks the common JSON rules or lacks a required member.
    Json,
    /// The name is invalid or in a namespace this client does not know.
    Name,
    /// A record has an unknown `type`, or a member of the wrong form.
    Record,
    /// A base64 member is not canonical base64.
    Base64,
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Json => "invalid record set JSON",
            Self::Name => "invalid name",
            Self::Record => "invalid record",
            Self::Base64 => "invalid base64",
        })
    }
}

impl std::error::Error for DecodeError {}

/// The JSON members of a record set, shared with API answers (which add `status` and the
/// rest) and bundle lines.
#[derive(Deserialize)]
pub(crate) struct WireSet {
    pub(crate) name: String,
    // Required even when empty (spec §3.6).
    #[serde(deserialize_with = "bounded_chain")]
    pub(crate) chain: Vec<WireRecord>,
    pub(crate) content: Option<Object<WireContent>>,
    pub(crate) provenance: Option<Object<WireProvenance>>,
}

/// One chain record. Its members are checked only for the record's own `type`: a member
/// another type defines is ignored whatever its value (spec §3.2).
#[derive(Deserialize)]
pub(crate) struct WireRecord {
    #[serde(rename = "type")]
    kind: String,
    seq: Option<serde_json::Value>,
    v: Option<serde_json::Value>,
    sig: Option<serde_json::Value>,
    key: Option<serde_json::Value>,
    a: Option<serde_json::Value>,
}

/// A member's string value; any other value is malformed.
fn text(value: Option<serde_json::Value>) -> Result<String, DecodeError> {
    match value {
        Some(serde_json::Value::String(text)) => Ok(text),
        _ => Err(DecodeError::Record),
    }
}

#[derive(Deserialize)]
pub(crate) struct WireContent {
    #[serde(rename = "type")]
    kind: String,
    hash: String,
    media_type: String,
    payload: String,
}

#[derive(Deserialize)]
pub(crate) struct WireProvenance {
    origin: Option<String>,
    hops: Option<u64>,
}

/// Decode at most one record more than any valid chain holds (spec §3.6) and skip the rest
/// without decoding them, so a long chain costs no memory; the extra record still makes
/// [`verify_set`] reject the chain's shape.
pub(crate) fn bounded_chain<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<WireRecord>, D::Error> {
    struct Bounded;

    impl<'de> serde::de::Visitor<'de> for Bounded {
        type Value = Vec<WireRecord>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a chain of records")
        }

        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> Result<Self::Value, A::Error> {
            let mut chain = Vec::new();
            while chain.len() <= MAX_ATTESTATIONS {
                match seq.next_element::<Object<WireRecord>>()? {
                    Some(Object(record)) => chain.push(record),
                    None => return Ok(chain),
                }
            }
            while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
            Ok(chain)
        }
    }

    deserializer.deserialize_seq(Bounded)
}

impl RecordSet {
    /// Decode one record set from its JSON form (a bundle line, for example).
    pub fn decode(document: &[u8]) -> Result<Self, DecodeError> {
        let wire: WireSet = crate::json::decode(document).map_err(|_| DecodeError::Json)?;
        Self::from_wire(wire)
    }

    pub(crate) fn from_wire(wire: WireSet) -> Result<Self, DecodeError> {
        let Submitted {
            name,
            chain,
            content,
            claim,
        } = Submitted::from_wire(wire)?;
        Ok(Self {
            name,
            chain,
            content: content.ok_or(DecodeError::Json)?,
            claim,
        })
    }

    /// The JSON form, as an API answer or a bundle line carries it.
    pub fn to_json(&self) -> serde_json::Value {
        let chain = self
            .chain
            .iter()
            .map(|record| match record {
                ChainRecord::Pointer(pointer) => serde_json::json!({
                    "type": "pointer",
                    "seq": pointer.seq,
                    "v": Base64::encode_string(&pointer.value),
                    "sig": Base64::encode_string(&pointer.signature),
                }),
                ChainRecord::Attestation(attestation) => serde_json::json!({
                    "type": "attestation",
                    "key": hex(&attestation.key),
                    "a": Base64::encode_string(&attestation.body),
                    "sig": Base64::encode_string(&attestation.signature),
                }),
            })
            .collect::<Vec<_>>();
        serde_json::json!({
            "name": self.name.to_string(),
            "chain": chain,
            "content": {
                "type": "content",
                "hash": format!("sha256:{}", hex(&self.content.hash.0)),
                "media_type": self.content.media_type(),
                "payload": Base64::encode_string(self.content.payload()),
            },
            "provenance": { "origin": self.claim.origin.token(), "hops": self.claim.hops },
        })
    }
}

/// Decode a content record (spec §3.3), within the payload limit.
fn content_record(Object(content): Object<WireContent>) -> Result<ContentRecord, DecodeError> {
    if content.kind != "content" {
        return Err(DecodeError::Record);
    }
    let hash = content
        .hash
        .strip_prefix("sha256:")
        .and_then(|hex| match Name::parse(&format!("sha256:{hex}")) {
            // The hash member is already normalised: lowercase hex only.
            Ok(Name::Sha256(hash)) if hex.bytes().all(|b| !b.is_ascii_uppercase()) => Some(hash),
            _ => None,
        })
        .ok_or(DecodeError::Record)?;
    if content.payload.len() > MAX_PAYLOAD_BYTES.div_ceil(3) * 4 {
        return Err(DecodeError::Record);
    }
    let payload = base64(&content.payload)?;
    Ok(ContentRecord::from_parts(
        ContentHash(hash),
        &content.media_type,
        payload,
    ))
}

/// A record set as a publisher submits it (`PUT /v1/records/{name}`, spec §5.5): `content` may
/// be left out when the resolver already holds the content the chain names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Submitted {
    pub name: Name,
    pub chain: Vec<ChainRecord>,
    pub content: Option<ContentRecord>,
    pub claim: Claim,
}

impl Submitted {
    /// Decode a submitted record set from its JSON form, under the common JSON rules.
    pub fn decode(document: &[u8]) -> Result<Self, DecodeError> {
        let wire: WireSet = crate::json::decode(document).map_err(|_| DecodeError::Json)?;
        Self::from_wire(wire)
    }

    fn from_wire(wire: WireSet) -> Result<Self, DecodeError> {
        let name = Name::parse(&wire.name).map_err(|_| DecodeError::Name)?;
        let content = wire.content.map(content_record).transpose()?;
        let chain = wire
            .chain
            .into_iter()
            .map(chain_record)
            .collect::<Result<Vec<_>, _>>()?;
        let claim = wire
            .provenance
            .map(|Object(provenance)| Claim {
                origin: provenance
                    .origin
                    .as_deref()
                    .map_or(Origin::Unknown, Origin::from_token),
                hops: provenance.hops.unwrap_or(0),
            })
            .unwrap_or_default();
        Ok(Self {
            name,
            chain,
            content,
            claim,
        })
    }

    /// The full record set, with `content` supplied when the submission left it out.
    pub fn into_set(self, held: impl FnOnce() -> Option<ContentRecord>) -> Option<RecordSet> {
        let content = match self.content {
            Some(content) => content,
            None => held()?,
        };
        Some(RecordSet {
            name: self.name,
            chain: self.chain,
            content,
            claim: self.claim,
        })
    }
}

fn chain_record(wire: WireRecord) -> Result<ChainRecord, DecodeError> {
    let signature = |sig: Option<serde_json::Value>| -> Result<[u8; 64], DecodeError> {
        let sig = text(sig)?;
        if sig.len() != 88 {
            return Err(DecodeError::Record);
        }
        base64(&sig)?.try_into().map_err(|_| DecodeError::Record)
    };
    let bounded = |value: Option<serde_json::Value>, max: usize| -> Result<Vec<u8>, DecodeError> {
        let text = text(value)?;
        if text.len() > max.div_ceil(3) * 4 {
            return Err(DecodeError::Record);
        }
        base64(&text)
    };
    match wire.kind.as_str() {
        "pointer" => Ok(ChainRecord::Pointer(Pointer {
            seq: wire
                .seq
                .as_ref()
                .and_then(serde_json::Value::as_u64)
                .ok_or(DecodeError::Record)?,
            value: bounded(wire.v, MAX_POINTER_VALUE_BYTES)?,
            signature: signature(wire.sig)?,
        })),
        "attestation" => {
            let key = text(wire.key)?;
            let key = match Name::parse(&format!("key:{key}")) {
                Ok(Name::Key {
                    key: bytes,
                    label: None,
                }) if key.bytes().all(|b| !b.is_ascii_uppercase()) => bytes,
                _ => return Err(DecodeError::Record),
            };
            Ok(ChainRecord::Attestation(Attestation {
                key,
                body: bounded(wire.a, MAX_ATTESTATION_BYTES)?,
                signature: signature(wire.sig)?,
            }))
        }
        // An unknown record type makes the chain invalid (spec §3.2).
        _ => Err(DecodeError::Record),
    }
}

/// Canonical standard base64 with padding (spec §3.2).
fn base64(text: &str) -> Result<Vec<u8>, DecodeError> {
    let bytes = Base64::decode_vec(text).map_err(|_| DecodeError::Base64)?;
    // base64ct is strict, but re-encoding also pins the canonical form against any leniency.
    if Base64::encode_string(&bytes) != text {
        return Err(DecodeError::Base64);
    }
    Ok(bytes)
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    use fmt::Write;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        })
}

/// What a caller knows about the payload formats it accepts.
pub trait PayloadRules {
    /// Whether `payload` passes `media_type`'s acceptance rules (spec §4.1).
    fn accepts(&self, media_type: &str, payload: &[u8]) -> bool;
    /// The `btih` infohash `payload` derives, for media types and payloads that define one
    /// (live AceStream transports only, spec §2.4).
    fn btih(&self, media_type: &str, payload: &[u8]) -> Option<[u8; 20]>;
    /// The peer locator `payload` has, for media types with a peer retrieval convention (for
    /// AceStream transports, SHA-1 of the payload, spec §4.2).
    fn locator(&self, media_type: &str, payload: &[u8]) -> Option<[u8; 20]> {
        let _ = (media_type, payload);
        None
    }
}

/// Why an answer failed its namespace's check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyError {
    TooLarge,
    /// The payload does not hash to the record's claimed hash.
    HashMismatch,
    /// The media type is unknown, or the payload fails its acceptance rules.
    Unacceptable,
    /// The answer is for a different name, or names different content.
    WrongName,
    /// The payload defines no `btih` derivation (for example, a VOD transport).
    NoDerivation,
    /// The chain does not have the shape the namespace allows.
    ChainShape,
    /// A pointer or attestation is malformed (its bencoded body, `seq` or key).
    Malformed,
    /// A signature does not verify strictly.
    BadSignature,
    /// A pointer or attestation has expired, or its times are out of range.
    Expired,
    /// A pointer hint (`b`, `i`) does not match the payload.
    HintMismatch,
}

impl fmt::Display for VerifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::TooLarge => "payload too large",
            Self::HashMismatch => "payload does not match its content hash",
            Self::Unacceptable => "payload is not acceptable for its media type",
            Self::WrongName => "answer is for a different name",
            Self::NoDerivation => "payload defines no infohash",
            Self::ChainShape => "chain has the wrong shape for the namespace",
            Self::Malformed => "malformed pointer or attestation",
            Self::BadSignature => "signature does not verify",
            Self::Expired => "pointer or attestation expired or out of range",
            Self::HintMismatch => "pointer hint does not match the payload",
        })
    }
}

impl std::error::Error for VerifyError {}

/// A valid attestation in a checked chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Attested {
    pub key: [u8; 32],
    /// Issue time (`i`), for replay memory.
    pub issued: u64,
}

/// What a successful check established, beyond "valid".
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checked {
    /// The earliest pointer or attestation expiry (`x`), if the chain has any.
    pub expires_at: Option<u64>,
    /// The valid attestations, by key.
    pub attested: Vec<Attested>,
    /// A `key:` answer's pointer `seq` and the SHA-256 of its `v`, for sequence memory.
    pub pointer: Option<(u64, [u8; 32])>,
}

impl Checked {
    /// Whether the answer relies on a pointer or attestation in its skew window: it may be
    /// used for the request that fetched it, never stored.
    pub fn in_skew_window(&self, now: u64) -> bool {
        self.expires_at.is_some_and(|x| now > x)
    }

    /// The reuse time to grant an answer that claims `ttl` seconds (spec §5.3): never past the
    /// earliest expiry, and 0 in the skew window.
    pub fn cap_ttl(&self, ttl: u64, now: u64) -> u64 {
        match self.expires_at {
            Some(x) => ttl.min(x.saturating_sub(now)),
            None => ttl,
        }
    }
}

/// Run every check `requested`'s namespace defines on `set` at Unix time `now` (spec §7.1).
/// Trust in a vouched (`acestream:`) answer is decided separately, from its source or a
/// trusted attestation ([`crate::trust`]).
pub fn verify_set(
    requested: &Name,
    set: &RecordSet,
    rules: &impl PayloadRules,
    now: u64,
) -> Result<Checked, VerifyError> {
    if set.name != *requested {
        return Err(VerifyError::WrongName);
    }
    let content = &set.content;
    if content.payload.len() > MAX_PAYLOAD_BYTES {
        return Err(VerifyError::TooLarge);
    }
    if ContentHash::of(&content.payload) != content.hash {
        return Err(VerifyError::HashMismatch);
    }
    if !rules.accepts(&content.media_type, &content.payload) {
        return Err(VerifyError::Unacceptable);
    }
    let mut checked = Checked {
        expires_at: None,
        attested: Vec::new(),
        pointer: None,
    };
    match requested {
        Name::Sha256(hash) => {
            expect_empty(&set.chain)?;
            if *hash != content.hash.0 {
                return Err(VerifyError::WrongName);
            }
        }
        Name::Btih(_) => {
            expect_empty(&set.chain)?;
            check_btih(requested, rules.btih(&content.media_type, &content.payload))?;
        }
        Name::Key { key, label } => {
            let [ChainRecord::Pointer(pointer)] = set.chain.as_slice() else {
                return Err(VerifyError::ChainShape);
            };
            let expires = check_pointer(key, label.as_deref(), pointer, content, rules, now)?;
            checked.expires_at = Some(expires);
            checked.pointer = Some((pointer.seq, Sha256::digest(&pointer.value).into()));
        }
        Name::AceStream(_) => {
            if &*content.media_type != ACESTREAM_TRANSPORT || set.chain.len() > MAX_ATTESTATIONS {
                return Err(if set.chain.len() > MAX_ATTESTATIONS {
                    VerifyError::ChainShape
                } else {
                    VerifyError::Unacceptable
                });
            }
            let name = requested.to_string();
            // An expired attestation must not hide a bad one after it: every attestation gets
            // every other check, and `Expired` is returned only once all of them pass (§6.3).
            let mut expired = false;
            for (index, record) in set.chain.iter().enumerate() {
                let ChainRecord::Attestation(attestation) = record else {
                    return Err(VerifyError::ChainShape);
                };
                if set.chain[..index].iter().any(|seen| {
                    matches!(seen, ChainRecord::Attestation(seen) if seen.key == attestation.key)
                }) {
                    return Err(VerifyError::ChainShape);
                }
                let (issued, expires) = match check_attestation(&name, attestation, content, now) {
                    Err(VerifyError::Expired) => {
                        expired = true;
                        continue;
                    }
                    checked => checked?,
                };
                checked.expires_at = Some(checked.expires_at.map_or(expires, |x| x.min(expires)));
                checked.attested.push(Attested {
                    key: attestation.key,
                    issued,
                });
            }
            if expired {
                return Err(VerifyError::Expired);
            }
        }
    }
    Ok(checked)
}

fn expect_empty(chain: &[ChainRecord]) -> Result<(), VerifyError> {
    if chain.is_empty() {
        Ok(())
    } else {
        Err(VerifyError::ChainShape)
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

/// Whether `key` is usable as an ed25519 public key under the protocol's strict rules: a
/// canonical encoding of a curve point that is not of small order. For checking configured
/// keys up front.
pub fn is_strict_key(key: &[u8; 32]) -> bool {
    strict_key(key).is_ok()
}

/// A strictly checked ed25519 key: a canonical encoding of a point not of small order.
fn strict_key(key: &[u8; 32]) -> Result<VerifyingKey, VerifyError> {
    let verifying = VerifyingKey::from_bytes(key).map_err(|_| VerifyError::Malformed)?;
    if verifying.is_weak() || verifying.to_edwards().compress().to_bytes() != *key {
        return Err(VerifyError::Malformed);
    }
    Ok(verifying)
}

pub(crate) fn verify_strict(
    key: &[u8; 32],
    message: &[u8],
    signature: &[u8; 64],
) -> Result<(), VerifyError> {
    strict_key(key)?
        .verify_strict(message, &Signature::from_bytes(signature))
        .map_err(|_| VerifyError::BadSignature)
}

fn time(value: Option<&Value<'_>>) -> Result<u64, VerifyError> {
    value
        .and_then(Value::as_int)
        .and_then(|value| u64::try_from(value).ok())
        .ok_or(VerifyError::Malformed)
}

fn fixed<const N: usize>(value: Option<&Value<'_>>) -> Result<Option<[u8; N]>, VerifyError> {
    value
        .map(|value| {
            value
                .as_bytes()
                .and_then(|bytes| bytes.try_into().ok())
                .ok_or(VerifyError::Malformed)
        })
        .transpose()
}

/// What a pointer's value `v` names (spec §3.4), once its signature has verified.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PointerTarget {
    /// `h`: the content the pointer refers to.
    pub hash: ContentHash,
    /// `t`: the content's media type.
    pub media_type: Box<str>,
    /// `x`: the expiry, in Unix seconds.
    pub expires: u64,
    /// `b`: the peer locator hint, when present.
    pub locator: Option<[u8; 20]>,
    /// `i`: the swarm hint, when present.
    pub swarm: Option<[u8; 20]>,
}

/// The canonical bencoded pointer value `v` (spec §3.4) for content `hash` of `media_type`,
/// expiring at `expires`, with the optional peer locator `b` and swarm hint `i`. Keys are
/// written in sorted order, so the bytes are canonical; a media type outside 1 to 64 bytes
/// makes no value.
pub fn pointer_value(
    hash: &ContentHash,
    media_type: &str,
    expires: u64,
    locator: Option<[u8; 20]>,
    swarm: Option<[u8; 20]>,
) -> Option<Vec<u8>> {
    if !(1..=MAX_MEDIA_TYPE_BYTES).contains(&media_type.len()) {
        return None;
    }
    let expires = i64::try_from(expires).ok()?;
    let mut value = Vec::with_capacity(160);
    value.push(b'd');
    if let Some(locator) = locator {
        value.extend_from_slice(b"1:b");
        bencode::put_bytes(&mut value, &locator);
    }
    value.extend_from_slice(b"1:h");
    bencode::put_bytes(&mut value, &hash.0);
    if let Some(swarm) = swarm {
        value.extend_from_slice(b"1:i");
        bencode::put_bytes(&mut value, &swarm);
    }
    value.extend_from_slice(b"1:t");
    bencode::put_bytes(&mut value, media_type.as_bytes());
    value.extend_from_slice(b"1:x");
    bencode::put_int(&mut value, expires);
    value.push(b'e');
    Some(value)
}

impl Pointer {
    /// Sign `value` as the pointer for the name whose owner holds the ed25519 seed `seed`,
    /// under `label` (the salt) and sequence number `seq`. `value` must be a pointer value
    /// within the limits ([`pointer_value`] builds one), `seq` at most [`MAX_SEQ`], and the
    /// label valid for a `key:` name.
    pub fn sign(
        seed: &[u8; 32],
        label: Option<&str>,
        seq: u64,
        value: Vec<u8>,
    ) -> Result<Self, VerifyError> {
        if seq > MAX_SEQ
            || value.len() > MAX_POINTER_VALUE_BYTES
            || label.is_some_and(|label| !crate::name::valid_label(label))
        {
            return Err(VerifyError::Malformed);
        }
        let mut pointer = Self {
            seq,
            value,
            signature: [0; 64],
        };
        decode_pointer_value(&pointer.value)?;
        let signing = ed25519_dalek::SigningKey::from_bytes(seed);
        pointer.signature =
            ed25519_dalek::Signer::sign(&signing, &pointer.signing_input(label)).to_bytes();
        Ok(pointer)
    }
}

/// Decode a pointer value `v`: its size, canonical encoding and required keys (spec §7.1
/// `key:` step 1).
fn decode_pointer_value(value: &[u8]) -> Result<PointerTarget, VerifyError> {
    if value.len() > MAX_POINTER_VALUE_BYTES {
        return Err(VerifyError::Malformed);
    }
    let parsed = bencode::parse(value).map_err(|_| VerifyError::Malformed)?;
    if !matches!(parsed, Value::Dict(_)) {
        return Err(VerifyError::Malformed);
    }
    let hash: [u8; 32] = fixed(parsed.get(b"h"))?.ok_or(VerifyError::Malformed)?;
    let media_type = parsed
        .get(b"t")
        .and_then(Value::as_bytes)
        .filter(|t| (1..=MAX_MEDIA_TYPE_BYTES).contains(&t.len()))
        .and_then(|t| std::str::from_utf8(t).ok())
        .ok_or(VerifyError::Malformed)?;
    Ok(PointerTarget {
        hash: ContentHash(hash),
        media_type: media_type.into(),
        expires: time(parsed.get(b"x"))?,
        locator: fixed(parsed.get(b"b"))?,
        swarm: fixed(parsed.get(b"i"))?,
    })
}

/// The `key:` steps 1 to 3 (spec §7.1): the value decodes, `seq` is in range, and the
/// signature verifies strictly under the name's key and label.
fn verified_target(
    key: &[u8; 32],
    label: Option<&str>,
    pointer: &Pointer,
) -> Result<PointerTarget, VerifyError> {
    if pointer.seq > MAX_SEQ {
        return Err(VerifyError::Malformed);
    }
    let target = decode_pointer_value(&pointer.value)?;
    verify_strict(key, &pointer.signing_input(label), &pointer.signature)?;
    Ok(target)
}

/// The `key:` step 4 (spec §7.1): expired, or expiring too far ahead.
fn pointer_time_ok(expires: u64, now: u64) -> Result<(), VerifyError> {
    if now > expires.saturating_add(CLOCK_SKEW)
        || expires > now.saturating_add(MAX_VALIDITY + CLOCK_SKEW)
    {
        return Err(VerifyError::Expired);
    }
    Ok(())
}

/// Check a pointer on its own, before its content is at hand: steps 1 to 4 of the `key:`
/// checks (spec §7.1) for the name `key:<key>[/<label>]`. A DHT lookup runs this on the item
/// it found, then fetches the content the target names and runs [`verify_set`] on the whole
/// answer, which repeats these checks and adds the content and hint checks.
pub fn check_pointer_alone(
    key: &[u8; 32],
    label: Option<&str>,
    pointer: &Pointer,
    now: u64,
) -> Result<PointerTarget, VerifyError> {
    let target = verified_target(key, label, pointer)?;
    pointer_time_ok(target.expires, now)?;
    Ok(target)
}

/// The `key:` checks 1 to 6 (spec §7.1). Returns the pointer's expiry.
fn check_pointer(
    key: &[u8; 32],
    label: Option<&str>,
    pointer: &Pointer,
    content: &ContentRecord,
    rules: &impl PayloadRules,
    now: u64,
) -> Result<u64, VerifyError> {
    let target = verified_target(key, label, pointer)?;
    if content.hash != target.hash || content.media_type != target.media_type {
        return Err(VerifyError::WrongName);
    }
    if let Some(locator) = target.locator {
        if rules.locator(&content.media_type, &content.payload) != Some(locator) {
            return Err(VerifyError::HintMismatch);
        }
    }
    if let Some(swarm) = target.swarm {
        if rules.btih(&content.media_type, &content.payload) != Some(swarm) {
            return Err(VerifyError::HintMismatch);
        }
    }
    // Time checks last: `Expired` then means every other check passed, so a bundle reader can
    // keep an expired entry without keeping a malformed one (spec §6.3).
    pointer_time_ok(target.expires, now)?;
    Ok(target.expires)
}

/// The `acestream:` check 1 for one attestation (spec §7.1). Returns `(i, x)`.
fn check_attestation(
    name: &str,
    attestation: &Attestation,
    content: &ContentRecord,
    now: u64,
) -> Result<(u64, u64), VerifyError> {
    if attestation.body.len() > MAX_ATTESTATION_BYTES {
        return Err(VerifyError::Malformed);
    }
    let body = bencode::parse(&attestation.body).map_err(|_| VerifyError::Malformed)?;
    if !matches!(body, Value::Dict(_)) {
        return Err(VerifyError::Malformed);
    }
    let named = body
        .get(b"n")
        .and_then(Value::as_bytes)
        .ok_or(VerifyError::Malformed)?;
    let target: [u8; 32] = fixed(body.get(b"h"))?.ok_or(VerifyError::Malformed)?;
    let media_type = body
        .get(b"t")
        .and_then(Value::as_bytes)
        .ok_or(VerifyError::Malformed)?;
    let issued = time(body.get(b"i"))?;
    let expires = time(body.get(b"x"))?;
    if body.get(b"o").is_some_and(|o| o.as_bytes().is_none()) {
        return Err(VerifyError::Malformed);
    }
    let mut message = Vec::with_capacity(ATTESTATION_DOMAIN.len() + attestation.body.len());
    message.extend_from_slice(ATTESTATION_DOMAIN);
    message.extend_from_slice(&attestation.body);
    verify_strict(&attestation.key, &message, &attestation.signature)?;
    if named != name.as_bytes()
        || target != content.hash.0
        || media_type != content.media_type.as_bytes()
    {
        return Err(VerifyError::WrongName);
    }
    // A validity range that no clock can make valid is malformed; only the checks against
    // `now` give `Expired`, and they come last (spec §6.3).
    if issued >= expires || expires > issued.saturating_add(MAX_VALIDITY) {
        return Err(VerifyError::Malformed);
    }
    if issued > now.saturating_add(CLOCK_SKEW) || now > expires.saturating_add(CLOCK_SKEW) {
        return Err(VerifyError::Expired);
    }
    Ok((issued, expires))
}

#[cfg(test)]
pub(crate) mod tests;
