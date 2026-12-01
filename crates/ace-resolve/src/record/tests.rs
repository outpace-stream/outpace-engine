//! The record codec and checks against the specification's synthetic vectors (§11).

use super::*;
use ed25519_dalek::{Signer, SigningKey};
use sha1::Sha1;

pub(crate) const KEY_DEMO: &str =
    include_str!("../../../../tests/vectors/open-resolver/key-demo.json");
pub(crate) const ACESTREAM_ATTESTED: &str =
    include_str!("../../../../tests/vectors/open-resolver/acestream-attested.json");
/// `now` for every vector unless a test says otherwise (§11).
pub(crate) const NOW: u64 = 1_796_083_200;
const PUBLISHER: &str = "8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c";
pub(crate) const RESOLVER_KEY: &str =
    "8139770ea87d175f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394";
const PLACEHOLDER: &str = "acestream:0123456789abcdef0123456789abcdef01234567";
const CONTENT_HASH: &str = "a8a2475904ff54d7046d19f6b979dff32654611c5fe425bc8c1a3bfbc4b489ab";
const BTIH: &str = "428c4ef147d86acbdcc1950c152190a31b023c49";

/// The synthetic payload is a live transport whose derived infohash is [`BTIH`]; these rules
/// know only that, and use SHA-1 of the payload as its peer locator.
pub(crate) struct VectorRules;

impl PayloadRules for VectorRules {
    fn accepts(&self, media_type: &str, payload: &[u8]) -> bool {
        media_type == ACESTREAM_TRANSPORT && payload.starts_with(b"AceStreamTransport")
    }
    fn btih(&self, _media_type: &str, payload: &[u8]) -> Option<[u8; 20]> {
        (hex(&ContentHash::of(payload).0) == CONTENT_HASH).then(|| unhex(BTIH))
    }
    fn locator(&self, _media_type: &str, payload: &[u8]) -> Option<[u8; 20]> {
        Some(Sha1::digest(payload).into())
    }
}

pub(crate) fn unhex<const N: usize>(text: &str) -> [u8; N] {
    let mut out = [0; N];
    for (index, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).unwrap();
    }
    out
}

fn name(text: &str) -> Name {
    Name::parse(text).unwrap()
}

fn key_name() -> Name {
    name(&format!("key:{PUBLISHER}/demo"))
}

fn set(document: &str) -> RecordSet {
    RecordSet::decode(document.trim_end().as_bytes()).unwrap()
}

fn pointer(set: &RecordSet) -> &Pointer {
    match set.chain.as_slice() {
        [ChainRecord::Pointer(pointer)] => pointer,
        other => panic!("expected one pointer, got {other:?}"),
    }
}

fn b64(text: &str) -> Vec<u8> {
    Base64::decode_vec(text).unwrap()
}

#[test]
fn the_key_vector_verifies_with_its_expiry() {
    let set = set(KEY_DEMO);
    assert_eq!(set.claim.origin, Origin::Publisher);
    let checked = verify_set(&key_name(), &set, &VectorRules, NOW).unwrap();
    assert_eq!(checked.expires_at, Some(1_796_688_000));
    assert_eq!(checked.pointer.map(|(seq, _)| seq), Some(7));
    assert!(!checked.in_skew_window(NOW));
    assert_eq!(checked.cap_ttl(300, NOW), 300);
    // Skew window: accepted with ttl 0; past it, expired (§11.3).
    let skew = 1_796_688_001;
    let checked = verify_set(&key_name(), &set, &VectorRules, skew).unwrap();
    assert!(checked.in_skew_window(skew));
    assert_eq!(checked.cap_ttl(300, skew), 0);
    assert_eq!(
        verify_set(&key_name(), &set, &VectorRules, 1_796_688_301),
        Err(VerifyError::Expired)
    );
}

#[test]
fn pointer_signatures_bind_seq_and_salt() {
    let base = set(KEY_DEMO);
    let with = |seq: u64, sig: &str| {
        let mut set = base.clone();
        set.chain = vec![ChainRecord::Pointer(Pointer {
            seq,
            value: pointer(&base).value.clone(),
            signature: b64(sig).try_into().unwrap(),
        })];
        set
    };
    // Valid replacements and stale-but-valid pointers verify on their own (§11.3).
    let seq8 = with(
        8,
        "8ctxtF969Fr7AIVshSj/qb6eQmr2Z2fhgkGFB9jBFeHKN+2ZbWgFj65TfHZ52Y4zKOgx3UK0siKkmOYAobuoBg==",
    );
    assert!(verify_set(&key_name(), &seq8, &VectorRules, NOW).is_ok());
    let seq6 = with(
        6,
        "bnuFq64WiqqhxNf2B6RTXSFlww7/aWY8nW6nvCggoWw/pzRywJYrqsjjZWpoBaUde7sM1ubZX7s95Jnsjs1RDA==",
    );
    assert!(verify_set(&key_name(), &seq6, &VectorRules, NOW).is_ok());
    // The unlabelled signature is valid for the unlabelled name only.
    let unlabelled = name(&format!("key:{PUBLISHER}"));
    let mut bare = with(
        7,
        "togdKTzPO5EkMIxl5dRCAY50R4hADlC9p2u8/jYVdiTsSmmbI5XxU6OOSgJsgGPSeB0Kn1ubgCrg+Bqw70S5Dg==",
    );
    assert_eq!(
        verify_set(&key_name(), &bare, &VectorRules, NOW),
        Err(VerifyError::BadSignature)
    );
    bare.name = unlabelled.clone();
    assert!(verify_set(&unlabelled, &bare, &VectorRules, NOW).is_ok());
    // The seq 7 signature presented unlabelled, or with seq changed, fails.
    let mut moved = base.clone();
    moved.name = unlabelled.clone();
    assert_eq!(
        verify_set(&unlabelled, &moved, &VectorRules, NOW),
        Err(VerifyError::BadSignature)
    );
    let mut bumped = base.clone();
    let ChainRecord::Pointer(pointer) = &mut bumped.chain[0] else {
        unreachable!()
    };
    pointer.seq = 8;
    assert_eq!(
        verify_set(&key_name(), &bumped, &VectorRules, NOW),
        Err(VerifyError::BadSignature)
    );
}

#[test]
fn a_pointer_expiring_too_far_ahead_is_rejected() {
    let mut set = set(KEY_DEMO);
    set.chain = vec![ChainRecord::Pointer(Pointer {
        seq: 9,
        value: b64("ZDE6YjIwOofIL/GS0LyPgr5XqRrUdlViy9b7MTpoMzI6qKJHWQT/VNcEbRn2uXnf8yZUYRxf5CW8jBo7+8S0iasxOnQzMzphcHBsaWNhdGlvbi94LWFjZXN0cmVhbS10cmFuc3BvcnQxOnhpMTc5ODc2MTYwMGVl"),
        signature: b64("flnNdpAb85IdIBsXMKiWkYXWI+1XOcgZf3QtmC1mmUeV+zd31UPIFuwzoJyJNFJKCQItb/Up8I6qk3JUJevtDA==")
            .try_into()
            .unwrap(),
    })];
    assert_eq!(
        verify_set(&key_name(), &set, &VectorRules, NOW),
        Err(VerifyError::Expired)
    );
}

#[test]
fn a_changed_payload_fails_the_hash_and_the_locator() {
    let base = set(KEY_DEMO);
    let mut payload = base.content.payload().to_vec();
    let last = payload.len() - 1;
    payload[last] ^= 1;
    let mut changed = base.clone();
    changed.content =
        ContentRecord::from_parts(*base.content.hash(), ACESTREAM_TRANSPORT, payload.clone());
    assert_eq!(
        verify_set(&key_name(), &changed, &VectorRules, NOW),
        Err(VerifyError::HashMismatch)
    );
    // A pointer freshly signed for the new payload's SHA-256 still fails the `b` locator.
    let signer = SigningKey::from_bytes(&[1; 32]);
    let rehashed = ContentRecord::new(ACESTREAM_TRANSPORT, payload);
    let original = bencode::parse(&pointer(&base).value).unwrap();
    let mut value = b"d1:b20:".to_vec();
    value.extend_from_slice(original.get(b"b").unwrap().as_bytes().unwrap());
    value.extend_from_slice(b"1:h32:");
    value.extend_from_slice(&rehashed.hash().0);
    value.extend_from_slice(b"1:t33:application/x-acestream-transport1:xi1796688000ee");
    let mut fresh = Pointer {
        seq: 7,
        value,
        signature: [0; 64],
    };
    fresh.signature = signer.sign(&fresh.signing_input(Some("demo"))).to_bytes();
    let resigned = RecordSet {
        chain: vec![ChainRecord::Pointer(fresh)],
        content: rehashed,
        ..base
    };
    assert_eq!(
        verify_set(&key_name(), &resigned, &VectorRules, NOW),
        Err(VerifyError::HintMismatch)
    );
}

#[test]
fn hash_namespaces_answer_with_an_empty_chain() {
    let base = set(KEY_DEMO);
    let content_name = name(&format!("SHA256:{}", CONTENT_HASH.to_uppercase()));
    let bare = RecordSet {
        name: content_name.clone(),
        chain: Vec::new(),
        ..base.clone()
    };
    assert!(verify_set(&content_name, &bare, &VectorRules, NOW).is_ok());
    let btih = name(&format!("btih:{BTIH}"));
    let by_btih = RecordSet {
        name: btih.clone(),
        ..bare.clone()
    };
    let checked = verify_set(&btih, &by_btih, &VectorRules, NOW).unwrap();
    assert_eq!(checked.expires_at, None);
    // Chains are not allowed on hash names.
    let chained = RecordSet {
        name: btih.clone(),
        ..base
    };
    assert_eq!(
        verify_set(&btih, &chained, &VectorRules, NOW),
        Err(VerifyError::ChainShape)
    );
    let other = name(&format!("btih:{}", "1".repeat(40)));
    let wrong = RecordSet {
        name: other.clone(),
        ..bare
    };
    assert_eq!(
        verify_set(&other, &wrong, &VectorRules, NOW),
        Err(VerifyError::WrongName)
    );
}

#[test]
fn the_attestation_vector_verifies_and_binds_its_name() {
    let set = set(ACESTREAM_ATTESTED);
    let placeholder = name(PLACEHOLDER);
    let checked = verify_set(&placeholder, &set, &VectorRules, NOW).unwrap();
    assert_eq!(
        checked.attested,
        vec![Attested {
            key: unhex(RESOLVER_KEY),
            issued: NOW
        }]
    );
    assert_eq!(checked.expires_at, Some(1_796_169_600));
    assert_eq!(set.claim.origin, Origin::Catalog);
    // Skew window and expiry (§11.4).
    assert!(verify_set(&placeholder, &set, &VectorRules, 1_796_169_601)
        .unwrap()
        .in_skew_window(1_796_169_601));
    assert_eq!(
        verify_set(&placeholder, &set, &VectorRules, 1_796_169_901),
        Err(VerifyError::Expired)
    );
    // Presented for another name, the `n` check fails.
    let other = name(&format!("acestream:{}", "1".repeat(40)));
    let moved = RecordSet {
        name: other.clone(),
        ..set.clone()
    };
    assert_eq!(
        verify_set(&other, &moved, &VectorRules, NOW),
        Err(VerifyError::WrongName)
    );
    // The signature does not verify without the domain prefix.
    let ChainRecord::Attestation(attestation) = &set.chain[0] else {
        unreachable!()
    };
    let key = VerifyingKey::from_bytes(&attestation.key).unwrap();
    assert!(key
        .verify_strict(
            &attestation.body,
            &Signature::from_bytes(&attestation.signature)
        )
        .is_err());
    // The replay vector is valid on its own.
    let mut replay = set.clone();
    replay.chain = vec![ChainRecord::Attestation(Attestation {
        key: attestation.key,
        body: b64("ZDE6aDMyOqiiR1kE/1TXBG0Z9rl53/MmVGEcX+QlvIwaO/vEtImrMTppaTE3OTYwNzk2MDBlMTpuNTA6YWNlc3RyZWFtOjAxMjM0NTY3ODlhYmNkZWYwMTIzNDU2Nzg5YWJjZGVmMDEyMzQ1NjcxOm83OmNhdGFsb2cxOnQzMzphcHBsaWNhdGlvbi94LWFjZXN0cmVhbS10cmFuc3BvcnQxOnhpMTc5NjE2NjAwMGVl"),
        signature: b64("Rp63dLxULV5pzb3CU3ndcvGVGKdGm+DQ+0XOZoVVQF0VFDdNvQHb2BMyJuevqVWt1C+TD+HYdOzV84274bghCQ==")
            .try_into()
            .unwrap(),
    })];
    assert_eq!(
        verify_set(&placeholder, &replay, &VectorRules, NOW)
            .unwrap()
            .attested[0]
            .issued,
        1_796_079_600
    );
    // An invalid attestation rejects the whole answer, even when the source is trusted.
    let mut forged = set.clone();
    let ChainRecord::Attestation(attestation) = &mut forged.chain[0] else {
        unreachable!()
    };
    attestation.signature[0] ^= 1;
    assert_eq!(
        verify_set(&placeholder, &forged, &VectorRules, NOW),
        Err(VerifyError::BadSignature)
    );
    // Duplicate attesters and more than four attestations break the chain shape.
    let mut doubled = set.clone();
    doubled.chain.push(doubled.chain[0].clone());
    assert_eq!(
        verify_set(&placeholder, &doubled, &VectorRules, NOW),
        Err(VerifyError::ChainShape)
    );
    // An unattested answer is valid: its trust comes from its source.
    let bare = RecordSet {
        chain: Vec::new(),
        ..set
    };
    assert_eq!(
        verify_set(&placeholder, &bare, &VectorRules, NOW)
            .unwrap()
            .expires_at,
        None
    );
}

#[test]
fn record_sets_round_trip_through_json() {
    for document in [KEY_DEMO, ACESTREAM_ATTESTED] {
        let set = set(document);
        let json = serde_json::to_vec(&set.to_json()).unwrap();
        assert_eq!(RecordSet::decode(&json).unwrap(), set);
    }
}

#[test]
fn malformed_record_sets_are_rejected() {
    let replace = |from: &str, to: &str| KEY_DEMO.trim_end().replacen(from, to, 1);
    for (document, error) in [
        (replace("\"pointer\"", "\"x-pointer\""), DecodeError::Record),
        (replace("\"seq\":7", "\"seq\":7.0"), DecodeError::Json),
        (
            replace("\"seq\":7", "\"seq\":7,\"seq\":7"),
            DecodeError::Json,
        ),
        (
            replace("\"hops\":0", "\"hops\":0,\"x\":1,\"x\":2"),
            DecodeError::Json,
        ),
        (replace("sha256:a8a2", "sha256:A8A2"), DecodeError::Record),
        (
            replace("\"type\":\"content\"", "\"type\":\"other\""),
            DecodeError::Record,
        ),
        (replace("key:8a88", "key:8A88"), DecodeError::Name),
        (replace("AA==\"}]", "AB==\"}]"), DecodeError::Base64),
        (
            replace("\"name\":\"key:", "\"name\":\"x-key:"),
            DecodeError::Name,
        ),
    ] {
        let decoded = RecordSet::decode(document.as_bytes());
        // An uppercase key name is normalised, not rejected: the name is still valid.
        if document.contains("key:8A88") {
            assert_eq!(decoded.unwrap().name, key_name());
            continue;
        }
        assert_eq!(decoded.err(), Some(error), "{document}");
    }
}

#[test]
fn record_members_are_checked_only_for_their_own_type() {
    // `key` belongs to attestations: on a pointer it is ignored, whatever its value.
    let document =
        KEY_DEMO
            .trim_end()
            .replacen("\"type\":\"pointer\"", "\"type\":\"pointer\",\"key\":1", 1);
    assert_eq!(set(&document), set(KEY_DEMO));
    // The pointer's own members are still checked.
    let document = KEY_DEMO
        .trim_end()
        .replacen("\"seq\":7", "\"seq\":\"7\"", 1);
    assert_eq!(
        RecordSet::decode(document.as_bytes()).err(),
        Some(DecodeError::Record)
    );
}

#[test]
fn object_members_are_never_decoded_from_arrays() {
    let mut document: serde_json::Value = serde_json::from_str(KEY_DEMO.trim_end()).unwrap();
    let content = &document["content"];
    let positional = serde_json::json!([
        content["type"],
        content["hash"],
        content["media_type"],
        content["payload"]
    ]);
    document["content"] = positional;
    assert_eq!(
        RecordSet::decode(document.to_string().as_bytes()).err(),
        Some(DecodeError::Json)
    );
    // Nor a whole record set, nor a chain record.
    assert!(RecordSet::decode(b"[\"key:00\",[],{}]").is_err());
    let mut document: serde_json::Value = serde_json::from_str(KEY_DEMO.trim_end()).unwrap();
    let record = &document["chain"][0];
    document["chain"][0] =
        serde_json::json!([record["type"], record["seq"], record["v"], record["sig"]]);
    assert_eq!(
        RecordSet::decode(document.to_string().as_bytes()).err(),
        Some(DecodeError::Json)
    );
}

#[test]
fn a_record_set_needs_its_chain_member() {
    let mut document: serde_json::Value = serde_json::from_str(KEY_DEMO.trim_end()).unwrap();
    document.as_object_mut().unwrap().remove("chain");
    assert_eq!(
        RecordSet::decode(document.to_string().as_bytes()).err(),
        Some(DecodeError::Json)
    );
}

#[test]
fn an_unknown_pointer_field_may_hold_any_canonical_integer() {
    // Spec §3.4: unknown fields of `v` are ignored but still signed; BEP 3 does not bound
    // integers. A known field out of range is still malformed.
    let signer = SigningKey::from_bytes(&[1; 32]);
    let base = set(KEY_DEMO);
    let named = name(&format!(
        "key:{}/demo",
        hex(signer.verifying_key().as_bytes())
    ));
    let signed = |value: Vec<u8>| {
        let mut pointer = Pointer {
            seq: 7,
            value,
            signature: [0; 64],
        };
        pointer.signature = signer.sign(&pointer.signing_input(Some("demo"))).to_bytes();
        RecordSet {
            name: named.clone(),
            chain: vec![ChainRecord::Pointer(pointer)],
            ..base.clone()
        }
    };
    let original = &pointer(&base).value;
    let mut value = original[..original.len() - 1].to_vec();
    value.extend_from_slice(b"1:zi9223372036854775808ee");
    assert!(verify_set(&named, &signed(value), &VectorRules, NOW).is_ok());
    let expiry = b"1:xi1796688000e";
    let at = original
        .windows(expiry.len())
        .position(|window| window == expiry)
        .unwrap();
    let mut value = original[..at].to_vec();
    value.extend_from_slice(b"1:xi18446744073709551616e");
    value.extend_from_slice(&original[at + expiry.len()..]);
    assert_eq!(
        verify_set(&named, &signed(value), &VectorRules, NOW),
        Err(VerifyError::Malformed)
    );
}

#[test]
fn an_expired_attestation_never_hides_a_bad_one_after_it() {
    let set = set(ACESTREAM_ATTESTED);
    let placeholder = name(PLACEHOLDER);
    let later = 1_796_169_901;
    // The vector's attestation has expired by `later`; the second one is by another key with
    // the first one's signature, so its signature fails.
    let ChainRecord::Attestation(first) = &set.chain[0] else {
        unreachable!()
    };
    let other = SigningKey::from_bytes(&[7; 32]).verifying_key().to_bytes();
    let mut both = set.clone();
    both.chain.push(ChainRecord::Attestation(Attestation {
        key: other,
        ..first.clone()
    }));
    assert_eq!(
        verify_set(&placeholder, &both, &VectorRules, later),
        Err(VerifyError::BadSignature)
    );
    // With only the expired one, the entry is merely expired.
    assert_eq!(
        verify_set(&placeholder, &set, &VectorRules, later),
        Err(VerifyError::Expired)
    );
}

pub(crate) const KEY_DEMO_SEQ8: &str =
    include_str!("../../../../tests/vectors/open-resolver/key-demo-seq8.json");
pub(crate) const KEY_DEMO_SEQ6: &str =
    include_str!("../../../../tests/vectors/open-resolver/key-demo-seq6.json");
/// The publisher's synthetic seed (§11.1).
pub(crate) const PUBLISHER_SEED: [u8; 32] = [1; 32];

#[test]
fn signing_reproduces_the_pointer_vectors() {
    let base = set(KEY_DEMO);
    let vector = pointer(&base).clone();
    // `v` is rebuilt byte for byte from its fields (§11.3).
    let value = pointer_value(
        &ContentHash(unhex(CONTENT_HASH)),
        ACESTREAM_TRANSPORT,
        1_796_688_000,
        Some(Sha1::digest(base.content.payload()).into()),
        None,
    )
    .unwrap();
    assert_eq!(value, vector.value);
    assert_eq!(
        crate::bundle::public_key(&PUBLISHER_SEED),
        unhex::<32>(PUBLISHER)
    );
    // ed25519 is deterministic, so signing gives the published signatures.
    for (document, seq) in [(KEY_DEMO, 7), (KEY_DEMO_SEQ8, 8), (KEY_DEMO_SEQ6, 6)] {
        let signed = Pointer::sign(&PUBLISHER_SEED, Some("demo"), seq, value.clone()).unwrap();
        assert_eq!(&signed, pointer(&set(document)));
    }
    let bare = Pointer::sign(&PUBLISHER_SEED, None, 7, value.clone()).unwrap();
    assert_eq!(
        Base64::encode_string(&bare.signature),
        "togdKTzPO5EkMIxl5dRCAY50R4hADlC9p2u8/jYVdiTsSmmbI5XxU6OOSgJsgGPSeB0Kn1ubgCrg+Bqw70S5Dg=="
    );
    // The swarm hint sorts between `h` and `t`.
    let hinted = pointer_value(
        &ContentHash(unhex(CONTENT_HASH)),
        ACESTREAM_TRANSPORT,
        1,
        None,
        Some(unhex(BTIH)),
    )
    .unwrap();
    assert!(bencode::parse(&hinted).is_ok());
    let i = hinted.windows(3).position(|w| w == b"1:i").unwrap();
    assert!(hinted.windows(3).position(|w| w == b"1:h").unwrap() < i);
    assert!(i < hinted.windows(3).position(|w| w == b"1:t").unwrap());
}

#[test]
fn signing_refuses_what_no_verifier_accepts() {
    let value = pointer(&set(KEY_DEMO)).value.clone();
    assert_eq!(
        Pointer::sign(&PUBLISHER_SEED, Some("demo"), MAX_SEQ + 1, value.clone()),
        Err(VerifyError::Malformed)
    );
    assert!(Pointer::sign(&PUBLISHER_SEED, Some("demo"), MAX_SEQ, value.clone()).is_ok());
    assert_eq!(
        Pointer::sign(&PUBLISHER_SEED, Some("Demo"), 1, value.clone()),
        Err(VerifyError::Malformed)
    );
    assert_eq!(
        Pointer::sign(&PUBLISHER_SEED, Some("demo"), 1, b"i1e".to_vec()),
        Err(VerifyError::Malformed)
    );
    assert_eq!(
        Pointer::sign(&PUBLISHER_SEED, Some("demo"), 1, vec![b'x'; 1001]),
        Err(VerifyError::Malformed)
    );
    let hash = ContentHash(unhex(CONTENT_HASH));
    assert!(pointer_value(&hash, "", 1, None, None).is_none());
    assert!(pointer_value(&hash, &"a".repeat(65), 1, None, None).is_none());
    assert!(pointer_value(&hash, "t", u64::MAX, None, None).is_none());
}

#[test]
fn a_pointer_is_checked_alone_before_its_content_is_fetched() {
    let key: [u8; 32] = unhex(PUBLISHER);
    let vector = pointer(&set(KEY_DEMO)).clone();
    let target = check_pointer_alone(&key, Some("demo"), &vector, NOW).unwrap();
    assert_eq!(target.hash.0, unhex::<32>(CONTENT_HASH));
    assert_eq!(&*target.media_type, ACESTREAM_TRANSPORT);
    assert_eq!(target.expires, 1_796_688_000);
    assert!(target.locator.is_some());
    assert_eq!(target.swarm, None);
    assert_eq!(
        check_pointer_alone(&key, None, &vector, NOW),
        Err(VerifyError::BadSignature)
    );
    assert_eq!(
        check_pointer_alone(&key, Some("demo"), &vector, 1_796_688_301),
        Err(VerifyError::Expired)
    );
    let mut forged = vector.clone();
    forged.signature[0] ^= 1;
    assert_eq!(
        check_pointer_alone(&key, Some("demo"), &forged, NOW),
        Err(VerifyError::BadSignature)
    );
    let mut big = vector;
    big.seq = MAX_SEQ + 1;
    assert_eq!(
        check_pointer_alone(&key, Some("demo"), &big, NOW),
        Err(VerifyError::Malformed)
    );
}

#[test]
fn a_submitted_set_may_leave_its_content_out() {
    let full = RecordSet::decode(KEY_DEMO.trim_end().as_bytes()).unwrap();
    // With content, it is the record set itself.
    let submitted = Submitted::decode(KEY_DEMO.trim_end().as_bytes()).unwrap();
    assert_eq!(submitted.content.as_ref(), Some(&full.content));
    assert_eq!(submitted.clone().into_set(|| None), Some(full.clone()));
    // Without, the caller supplies what it holds, or there is no set.
    let mut json: serde_json::Value = serde_json::from_str(KEY_DEMO).unwrap();
    json.as_object_mut().unwrap().remove("content");
    let bare = Submitted::decode(json.to_string().as_bytes()).unwrap();
    assert_eq!(bare.content, None);
    assert_eq!(bare.chain, full.chain);
    assert_eq!(bare.clone().into_set(|| None), None);
    assert_eq!(bare.into_set(|| Some(full.content.clone())), Some(full));
    // A record set without content is still not a record set.
    assert_eq!(
        RecordSet::decode(json.to_string().as_bytes()),
        Err(DecodeError::Json)
    );
    // A malformed content record is refused, not dropped.
    json["content"] = serde_json::json!({"type": "content", "hash": "sha256:00"});
    assert!(Submitted::decode(json.to_string().as_bytes()).is_err());
}
