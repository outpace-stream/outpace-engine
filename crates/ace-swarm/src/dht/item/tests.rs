use super::*;
use std::sync::{Arc, Mutex};

// --- BEP-44 published test vectors -------------------------------------------------------
//
// From BEP-44's "Test vectors" section. The vectors give an expanded private key, which
// ed25519-dalek does not take as a seed, so they check verification, targets and the signing
// input byte for byte; signing is checked with synthetic seeds below.

const BEP44_VALUE: &[u8] = b"12:Hello World!";
const BEP44_KEY: &str = "77ff84905a91936367c01360803104f92432fcd904a43511876df5cdf3e7e548";

fn hex_array<const N: usize>(s: &str) -> [u8; N] {
    hex::decode(s).unwrap().try_into().unwrap()
}

#[test]
fn bep44_vector_mutable_without_salt() {
    let item = MutableItem {
        key: hex_array(BEP44_KEY),
        salt: Vec::new(),
        seq: 1,
        value: BEP44_VALUE.to_vec(),
        sig: hex_array(
            "305ac8aeb6c9c151fa120f120ea2cfb923564e11552d06a5d856091e5e853cff\
             1260d3f39e4999684aa92eb73ffd136e6f4f3ecbfda0ce53a1608ecd7ae21f01",
        ),
    };
    assert_eq!(
        signing_input(&item.salt, item.seq, &item.value),
        b"3:seqi1e1:v12:Hello World!"
    );
    assert_eq!(
        hex::encode(item.target()),
        "4a533d47ec9c7d95b1ad75f576cffc641853b750"
    );
    assert_eq!(item.verify(), Ok(()));
}

#[test]
fn bep44_vector_mutable_with_salt() {
    let item = MutableItem {
        key: hex_array(BEP44_KEY),
        salt: b"foobar".to_vec(),
        seq: 1,
        value: BEP44_VALUE.to_vec(),
        sig: hex_array(
            "6834284b6b24c3204eb2fea824d82f88883a3d95e8b4a21b8c0ded553d17d17d\
             df9a8a7104b1258f30bed3787e6cb896fca78c58f8e03b5f18f14951a87d9a08",
        ),
    };
    assert_eq!(
        signing_input(&item.salt, item.seq, &item.value),
        b"4:salt6:foobar3:seqi1e1:v12:Hello World!"
    );
    assert_eq!(
        hex::encode(item.target()),
        "411eba73b6f087ca51a3795d9c8c938d365e32c1"
    );
    assert_eq!(item.verify(), Ok(()));
}

#[test]
fn bep44_vector_immutable_target() {
    assert_eq!(
        hex::encode(immutable_target(BEP44_VALUE)),
        "e5f96f6f38320f0f33959cb4d3d656452117aadb"
    );
}

// --- Synthetic items ---------------------------------------------------------------------

const SEED: [u8; 32] = [0x11; 32];
const OTHER_SEED: [u8; 32] = [0x22; 32];
const SALT: &[u8] = b"demo";

/// A small bencoded value standing in for a pointer.
fn value(n: i64) -> Vec<u8> {
    let mut d = BTreeMap::new();
    d.insert(b"n".to_vec(), Bencode::Int(n));
    Bencode::Dict(d).encode()
}

#[test]
fn signed_item_verifies_and_matches_its_target() {
    for salt in [&b""[..], SALT] {
        let item = MutableItem::sign(&SEED, salt, 7, &value(1)).unwrap();
        assert_eq!(item.verify(), Ok(()));
        let mut expected = item.key.to_vec();
        expected.extend_from_slice(salt);
        assert_eq!(item.target(), immutable_target(&expected));
        assert_eq!(mutable_target(&item.key, salt), item.target());
    }
}

#[test]
fn any_change_breaks_the_signature() {
    let item = MutableItem::sign(&SEED, SALT, 7, &value(1)).unwrap();
    let mut changed = item.clone();
    changed.value = value(2);
    assert_eq!(changed.verify(), Err(ItemError::BadSignature));
    let mut changed = item.clone();
    changed.seq = 8;
    assert_eq!(changed.verify(), Err(ItemError::BadSignature));
    let mut changed = item.clone();
    changed.salt = b"other".to_vec();
    assert_eq!(changed.verify(), Err(ItemError::BadSignature));
    let mut changed = item.clone();
    changed.key = MutableItem::sign(&OTHER_SEED, SALT, 7, &value(1))
        .unwrap()
        .key;
    assert_eq!(changed.verify(), Err(ItemError::BadSignature));
    let mut changed = item;
    changed.sig[0] ^= 1;
    assert_eq!(changed.verify(), Err(ItemError::BadSignature));
}

#[test]
fn small_order_key_is_rejected() {
    // The identity point encodes as 1 followed by zeros; it has small order.
    let mut key = [0u8; 32];
    key[0] = 1;
    let item = MutableItem {
        key,
        salt: Vec::new(),
        seq: 0,
        value: value(1),
        sig: [0; 64],
    };
    assert_eq!(item.verify(), Err(ItemError::BadKey));
}

#[test]
fn limits_are_enforced_when_signing_and_verifying() {
    let mut big = b"1001:".to_vec();
    big.extend_from_slice(&[b'a'; 1001]);
    assert_eq!(
        MutableItem::sign(&SEED, b"", 1, &big),
        Err(ItemError::ValueTooLarge)
    );
    // Exactly 1000 bytes is allowed.
    let mut max = b"996:".to_vec();
    max.extend_from_slice(&[b'a'; 996]);
    assert_eq!(max.len(), MAX_VALUE_LEN);
    assert!(MutableItem::sign(&SEED, b"", 1, &max).is_ok());

    assert_eq!(
        MutableItem::sign(&SEED, &[b's'; 65], 1, &value(1)),
        Err(ItemError::SaltTooLarge)
    );
    assert!(MutableItem::sign(&SEED, &[b's'; 64], 1, &value(1)).is_ok());
    assert_eq!(
        MutableItem::sign(&SEED, b"", -1, &value(1)),
        Err(ItemError::NegativeSeq)
    );
    assert_eq!(
        MutableItem::sign(&SEED, b"", 1, b"not bencode"),
        Err(ItemError::ValueNotBencode)
    );
    assert_eq!(
        MutableItem::sign(&SEED, b"", 1, b"i1ei2e"),
        Err(ItemError::ValueNotBencode)
    );

    let mut item = MutableItem::sign(&SEED, b"", 1, &value(1)).unwrap();
    item.value = big;
    assert_eq!(item.verify(), Err(ItemError::ValueTooLarge));
}

/// `depth` nested lists around an integer.
fn nested_lists(depth: usize) -> Vec<u8> {
    let mut v = vec![b'l'; depth];
    v.extend_from_slice(b"i0e");
    v.resize(v.len() + depth, b'e');
    v
}

#[test]
fn values_must_be_canonical_bencode() {
    // Unsorted keys, a duplicate key, a leading zero and a non-minimal string length all
    // parse, but are not the bencoding a storing node expects.
    for raw in [
        &b"d1:bi1e1:ai2ee"[..],
        b"d1:ai1e1:ai2ee",
        b"i01e",
        b"i-0e",
        b"02:ab",
    ] {
        if Bencode::parse(raw).is_err() {
            continue;
        }
        assert_eq!(
            MutableItem::sign(&SEED, b"", 1, raw),
            Err(ItemError::ValueNotBencode),
            "{}",
            String::from_utf8_lossy(raw)
        );
    }
    assert!(MutableItem::sign(&SEED, b"", 1, b"d1:ai2e1:bi1ee").is_ok());
}

#[test]
fn value_depth_fits_inside_a_krpc_message() {
    // The value travels inside the message dict and its `a` (or `r`) dict, and the bencode
    // parser refuses a container at depth 32: 30 nested lists fit, 31 do not.
    let fits = MutableItem::sign(&SEED, b"", 1, &nested_lists(MAX_VALUE_DEPTH)).unwrap();
    let put = build_put_mutable(&fits, None, b"tok", b"tx");
    assert!(Bencode::parse(&put).is_ok());

    let deep = nested_lists(MAX_VALUE_DEPTH + 1);
    assert!(
        Bencode::parse(&deep).is_ok(),
        "the value alone still parses"
    );
    assert_eq!(
        MutableItem::sign(&SEED, b"", 1, &deep),
        Err(ItemError::ValueNotBencode)
    );
    // Built by hand, past `sign`: the put it would make is unreadable.
    let unsendable = MutableItem {
        value: deep,
        ..fits
    };
    assert!(Bencode::parse(&build_put_mutable(&unsendable, None, b"tok", b"tx")).is_err());
}

#[test]
fn replacement_follows_the_sequence_number() {
    let one = MutableItem::sign(&SEED, SALT, 1, &value(1)).unwrap();
    let two = MutableItem::sign(&SEED, SALT, 2, &value(2)).unwrap();
    let two_again = MutableItem::sign(&SEED, SALT, 2, &value(2)).unwrap();
    let two_other = MutableItem::sign(&SEED, SALT, 2, &value(3)).unwrap();
    assert_eq!(two.replaces(&one), Replacement::Newer);
    assert_eq!(one.replaces(&two), Replacement::Older);
    assert_eq!(two_again.replaces(&two), Replacement::Same);
    assert_eq!(two_other.replaces(&two), Replacement::Conflict);
}

fn reply_for(item: &MutableItem) -> ItemReply {
    ItemReply {
        v: item.value.clone(),
        k: Some(item.key.to_vec()),
        seq: Some(item.seq),
        sig: Some(item.sig.to_vec()),
    }
}

#[test]
fn replies_are_checked_against_the_requested_key_and_salt() {
    let item = MutableItem::sign(&SEED, SALT, 3, &value(1)).unwrap();
    let reply = reply_for(&item);
    assert_eq!(
        MutableItem::from_reply(&reply, &item.key, SALT),
        Ok(item.clone())
    );

    // Another key's valid item is not the requested target.
    let other = MutableItem::sign(&OTHER_SEED, SALT, 3, &value(1)).unwrap();
    assert_eq!(
        MutableItem::from_reply(&reply_for(&other), &item.key, SALT),
        Err(ItemError::WrongTarget)
    );
    // The same key under another salt is another target: its signature fails here.
    let unsalted = MutableItem::sign(&SEED, b"", 3, &value(1)).unwrap();
    assert_eq!(
        MutableItem::from_reply(&reply_for(&unsalted), &item.key, SALT),
        Err(ItemError::BadSignature)
    );
    let mut missing = reply.clone();
    missing.sig = None;
    assert_eq!(
        MutableItem::from_reply(&missing, &item.key, SALT),
        Err(ItemError::Malformed)
    );
    let mut short = reply;
    short.k = Some(vec![0; 31]);
    assert_eq!(
        MutableItem::from_reply(&short, &item.key, SALT),
        Err(ItemError::Malformed)
    );
}

// --- Wire encoding -----------------------------------------------------------------------

#[test]
fn get_query_has_the_bep44_shape() {
    let target = [0xab; 20];
    let q = Bencode::parse(&build_get(&[1; 20], &target, Some(4), b"tx")).unwrap();
    assert_eq!(q.get(b"q").and_then(Bencode::as_bytes), Some(&b"get"[..]));
    assert_eq!(q.get(b"y").and_then(Bencode::as_bytes), Some(&b"q"[..]));
    let a = q.get(b"a").unwrap();
    assert_eq!(
        a.get(b"target").and_then(Bencode::as_bytes),
        Some(&target[..])
    );
    assert_eq!(a.get(b"seq").and_then(Bencode::as_int), Some(4));
    let q = Bencode::parse(&build_get(&[1; 20], &target, None, b"tx")).unwrap();
    assert!(q.get(b"a").unwrap().get(b"seq").is_none());
}

#[test]
fn put_carries_the_value_byte_for_byte() {
    // Dict keys out of order: `sign` refuses them, but the builder must still carry `v` as
    // given, since a re-encoding would sort them and break the signature.
    let raw = b"d1:bi1e1:ai2ee".to_vec();
    let item = MutableItem {
        value: raw.clone(),
        ..MutableItem::sign(&SEED, SALT, 5, &value(1)).unwrap()
    };
    let buf = build_put_mutable(&item, Some(4), b"tok", b"tx");
    let q = Bencode::parse(&buf).unwrap();
    assert_eq!(q.get(b"q").and_then(Bencode::as_bytes), Some(&b"put"[..]));
    assert_eq!(q.get(b"t").and_then(Bencode::as_bytes), Some(&b"tx"[..]));
    let a = q.get(b"a").unwrap();
    assert_eq!(a.get(b"cas").and_then(Bencode::as_int), Some(4));
    assert_eq!(a.get(b"seq").and_then(Bencode::as_int), Some(5));
    assert_eq!(a.get(b"salt").and_then(Bencode::as_bytes), Some(SALT));
    assert_eq!(a.get(b"k").and_then(Bencode::as_bytes), Some(&item.key[..]));
    assert_eq!(
        a.get(b"sig").and_then(Bencode::as_bytes),
        Some(&item.sig[..])
    );
    assert_eq!(
        a.get(b"token").and_then(Bencode::as_bytes),
        Some(&b"tok"[..])
    );
    assert!(a.get(b"id").is_some());
    let a_raw = dict_value_span(&buf, b"a").unwrap();
    assert_eq!(dict_value_span(a_raw, b"v"), Some(&raw[..]));

    // No salt and no cas: neither key is sent.
    let item = MutableItem::sign(&SEED, b"", 5, &value(1)).unwrap();
    let q = Bencode::parse(&build_put_mutable(&item, None, b"tok", b"tx")).unwrap();
    assert!(q.get(b"a").unwrap().get(b"salt").is_none());
    assert!(q.get(b"a").unwrap().get(b"cas").is_none());

    let buf = build_put_immutable(BEP44_VALUE, b"tok", b"tx");
    let a_raw = dict_value_span(&buf, b"a").unwrap();
    assert_eq!(dict_value_span(a_raw, b"v"), Some(BEP44_VALUE));
}

#[test]
fn response_item_keeps_the_raw_value() {
    let item = MutableItem::sign(&SEED, SALT, 9, &value(4)).unwrap();
    let buf = get_reply(b"tx", &[3; 20], Some(&stored_from(&item)), None);
    let resp = super::super::parse_response(&buf).unwrap();
    assert_eq!(resp.id, Some([3; 20]));
    assert_eq!(resp.token.as_deref(), Some(&b"tok"[..]));
    let reply = resp.item.unwrap();
    assert_eq!(reply.v, item.value);
    assert_eq!(
        MutableItem::from_reply(&reply, &item.key, SALT),
        Ok(item.clone())
    );

    // Unsorted keys reach `ItemReply` byte for byte, then fail the canonical check, even
    // under a signature that covers exactly those bytes.
    let raw = b"d1:bi1e1:ai2ee".to_vec();
    let seed_key = SigningKey::from_bytes(&SEED);
    let unsorted = MutableItem {
        value: raw.clone(),
        sig: seed_key.sign(&signing_input(SALT, 9, &raw)).to_bytes(),
        ..item
    };
    let buf = get_reply(b"tx", &[3; 20], Some(&stored_from(&unsorted)), None);
    let reply = super::super::parse_response(&buf).unwrap().item.unwrap();
    assert_eq!(reply.v, raw);
    assert_eq!(
        MutableItem::from_reply(&reply, &unsorted.key, SALT),
        Err(ItemError::ValueNotBencode)
    );
}

#[test]
fn put_answers_are_correlated() {
    let ok = b"d1:rd2:id20:aaaaaaaaaaaaaaaaaaaae1:t2:p01:y1:re";
    assert!(matches!(put_answer(ok, b"p0"), Some(PutAnswer::Ok)));
    assert!(put_answer(ok, b"p1").is_none());
    let err = b"d1:eli302e3:olde1:t2:p01:y1:ee";
    assert!(matches!(
        put_answer(err, b"p0"),
        Some(PutAnswer::Error(302))
    ));
    assert!(put_answer(b"d1:eli302ee1:t2:p01:y1:ee", b"p0").is_none());
    // A success must name the node with a 20-byte `r.id`.
    assert!(put_answer(b"d1:rde1:t2:p01:y1:re", b"p0").is_none());
    assert!(put_answer(b"d1:rd2:id3:abce1:t2:p01:y1:re", b"p0").is_none());
    assert!(put_answer(b"garbage", b"p0").is_none());
}

// --- In-process DHT storage nodes --------------------------------------------------------

/// Parse a `put` built by the client the way [`spawn_node`] does: its `a` dict and raw `v`.
fn put_args(item: &MutableItem, cas: Option<i64>) -> (Bencode, Vec<u8>) {
    let buf = build_put_mutable(item, cas, b"tok", b"tx");
    let a = Bencode::parse(&buf).unwrap().get(b"a").unwrap().clone();
    let raw_v = dict_value_span(dict_value_span(&buf, b"a").unwrap(), b"v")
        .unwrap()
        .to_vec();
    (a, raw_v)
}

#[test]
fn storage_fixture_never_overwrites_a_held_sequence_number() {
    let held = MutableItem::sign(&SEED, SALT, 2, &value(2)).unwrap();
    let mut items = HashMap::new();
    items.insert(held.target(), stored_from(&held));
    let accept = |item: &MutableItem, cas| {
        let (a, raw_v) = put_args(item, cas);
        accept_put(&a, &raw_v, &items).map(|(_, stored)| stored.v)
    };
    let rival = MutableItem::sign(&SEED, SALT, 2, &value(9)).unwrap();
    assert_eq!(accept(&rival, None), Err(302));
    assert_eq!(accept(&held, None), Ok(held.value.clone()));
    let older = MutableItem::sign(&SEED, SALT, 1, &value(1)).unwrap();
    assert_eq!(accept(&older, None), Err(302));
    let newer = MutableItem::sign(&SEED, SALT, 3, &value(3)).unwrap();
    assert_eq!(accept(&newer, Some(1)), Err(301));
    assert_eq!(accept(&newer, Some(2)), Ok(newer.value.clone()));
    // An empty slot ignores `cas`.
    assert_eq!(
        accept_put(&put_args(&newer, Some(7)).0, &newer.value, &HashMap::new()).map(|_| ()),
        Ok(())
    );
}

/// What a test node returns for a target: the raw fields, so a test can plant forged items.
#[derive(Clone)]
struct Stored {
    k: Option<Vec<u8>>,
    seq: Option<i64>,
    sig: Option<Vec<u8>>,
    v: Vec<u8>,
}

fn stored_from(item: &MutableItem) -> Stored {
    Stored {
        k: Some(item.key.to_vec()),
        seq: Some(item.seq),
        sig: Some(item.sig.to_vec()),
        v: item.value.clone(),
    }
}

#[derive(Default)]
struct NodeState {
    items: HashMap<[u8; 20], Stored>,
    puts: usize,
}

/// A `get` reply with `stored`'s item (its `v` spliced in raw, as a real node sends it).
fn get_reply(txid: &[u8], id: &[u8; 20], stored: Option<&Stored>, floor: Option<i64>) -> Vec<u8> {
    let mut r: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    r.insert(b"id".to_vec(), Bencode::Bytes(id.to_vec()));
    r.insert(b"token".to_vec(), Bencode::Bytes(b"tok".to_vec()));
    let mut v = None;
    if let Some(stored) = stored {
        let newer = match (stored.seq, floor) {
            (Some(seq), Some(floor)) => seq > floor,
            _ => true,
        };
        if let Some(k) = &stored.k {
            r.insert(b"k".to_vec(), Bencode::Bytes(k.clone()));
        }
        if let Some(seq) = stored.seq {
            r.insert(b"seq".to_vec(), Bencode::Int(seq));
        }
        if newer {
            if let Some(sig) = &stored.sig {
                r.insert(b"sig".to_vec(), Bencode::Bytes(sig.clone()));
            }
            v = Some(stored.v.as_slice());
        }
    }
    let mut r = Bencode::Dict(r).encode();
    if let Some(v) = v {
        r.pop();
        r.extend_from_slice(b"1:v");
        r.extend_from_slice(v);
        r.push(b'e');
    }
    let mut out = b"d1:r".to_vec();
    out.extend_from_slice(&r);
    out.extend_from_slice(format!("1:t{}:", txid.len()).as_bytes());
    out.extend_from_slice(txid);
    out.extend_from_slice(b"1:y1:re");
    out
}

fn ok_reply(txid: &[u8], id: &[u8; 20]) -> Vec<u8> {
    let mut r = BTreeMap::new();
    r.insert(b"id".to_vec(), Bencode::Bytes(id.to_vec()));
    let mut top = BTreeMap::new();
    top.insert(b"r".to_vec(), Bencode::Dict(r));
    top.insert(b"t".to_vec(), Bencode::Bytes(txid.to_vec()));
    top.insert(b"y".to_vec(), Bencode::Bytes(b"r".to_vec()));
    Bencode::Dict(top).encode()
}

fn error_reply(txid: &[u8], code: i64) -> Vec<u8> {
    let mut top = BTreeMap::new();
    top.insert(
        b"e".to_vec(),
        Bencode::List(vec![
            Bencode::Int(code),
            Bencode::Bytes(b"refused".to_vec()),
        ]),
    );
    top.insert(b"t".to_vec(), Bencode::Bytes(txid.to_vec()));
    top.insert(b"y".to_vec(), Bencode::Bytes(b"e".to_vec()));
    Bencode::Dict(top).encode()
}

/// Check a `put` the way a BEP-44 storage node does, independently of [`MutableItem`]:
/// token, size, signature over hand-built signing bytes, `cas`, then `seq`. Returns the
/// target and what to store, or the KRPC error code.
fn accept_put(
    a: &Bencode,
    raw_v: &[u8],
    items: &HashMap<[u8; 20], Stored>,
) -> Result<([u8; 20], Stored), i64> {
    if a.get(b"token").and_then(Bencode::as_bytes) != Some(b"tok") {
        return Err(203);
    }
    if raw_v.len() > 1000 {
        return Err(205);
    }
    let Some(k) = a.get(b"k").and_then(Bencode::as_bytes) else {
        let target = immutable_target(raw_v);
        return Ok((
            target,
            Stored {
                k: None,
                seq: None,
                sig: None,
                v: raw_v.to_vec(),
            },
        ));
    };
    let salt = a
        .get(b"salt")
        .and_then(Bencode::as_bytes)
        .unwrap_or_default();
    let seq = a.get(b"seq").and_then(Bencode::as_int).ok_or(203)?;
    let sig = a.get(b"sig").and_then(Bencode::as_bytes).ok_or(203)?;
    let mut signed = Vec::new();
    if !salt.is_empty() {
        signed.extend_from_slice(format!("4:salt{}:", salt.len()).as_bytes());
        signed.extend_from_slice(salt);
    }
    signed.extend_from_slice(format!("3:seqi{seq}e1:v").as_bytes());
    signed.extend_from_slice(raw_v);
    let key = VerifyingKey::from_bytes(&k.try_into().map_err(|_| 203)?).map_err(|_| 206)?;
    let sig = Signature::from_bytes(&sig.try_into().map_err(|_| 203)?);
    key.verify_strict(&signed, &sig).map_err(|_| 206)?;
    let mut target_input = k.to_vec();
    target_input.extend_from_slice(salt);
    let target = immutable_target(&target_input);
    let held = items.get(&target).filter(|s| s.seq.is_some());
    if let (Some(held), Some(cas)) = (held, a.get(b"cas").and_then(Bencode::as_int)) {
        // BEP-44: with no current value, `cas` is ignored.
        if held.seq != Some(cas) {
            return Err(301);
        }
    }
    if let Some(held) = held {
        let held_seq = held.seq.unwrap_or_default();
        // A lower `seq`, or another value under the held `seq`, never overwrites; the same
        // value again is a refresh.
        if seq < held_seq || (seq == held_seq && held.v != raw_v) {
            return Err(302);
        }
    }
    Ok((
        target,
        Stored {
            k: Some(k.to_vec()),
            seq: Some(seq),
            sig: Some(sig.to_bytes().to_vec()),
            v: raw_v.to_vec(),
        },
    ))
}

/// Serve BEP-44 `get` and `put` on `sock` from `state` until aborted.
fn spawn_node(
    sock: UdpSocket,
    id: [u8; 20],
    state: Arc<Mutex<NodeState>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        loop {
            let Ok((n, from)) = sock.recv_from(&mut buf).await else {
                continue;
            };
            let msg = &buf[..n];
            let Ok(q) = Bencode::parse(msg) else { continue };
            let txid = q
                .get(b"t")
                .and_then(Bencode::as_bytes)
                .unwrap_or_default()
                .to_vec();
            let a = q.get(b"a").cloned().unwrap_or(Bencode::Int(0));
            let reply = match q.get(b"q").and_then(Bencode::as_bytes) {
                Some(b"get") => {
                    let target: [u8; 20] = a
                        .get(b"target")
                        .and_then(Bencode::as_bytes)
                        .and_then(|t| t.try_into().ok())
                        .unwrap();
                    let floor = a.get(b"seq").and_then(Bencode::as_int);
                    let state = state.lock().unwrap();
                    get_reply(&txid, &id, state.items.get(&target), floor)
                }
                Some(b"put") => {
                    let raw_v = dict_value_span(msg, b"a")
                        .and_then(|a| dict_value_span(a, b"v"))
                        .unwrap()
                        .to_vec();
                    let mut state = state.lock().unwrap();
                    state.puts += 1;
                    match accept_put(&a, &raw_v, &state.items) {
                        Ok((target, stored)) => {
                            state.items.insert(target, stored);
                            ok_reply(&txid, &id)
                        }
                        Err(code) => error_reply(&txid, code),
                    }
                }
                _ => continue,
            };
            let _ = sock.send_to(&reply, from).await;
        }
    })
}

struct Swarm {
    seeds: Vec<SocketAddrV4>,
    states: Vec<Arc<Mutex<NodeState>>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Swarm {
    async fn new(n: usize) -> Self {
        let mut swarm = Swarm {
            seeds: Vec::new(),
            states: Vec::new(),
            tasks: Vec::new(),
        };
        for i in 0..n {
            let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let SocketAddr::V4(addr) = sock.local_addr().unwrap() else {
                panic!("test socket must be IPv4");
            };
            let state = Arc::new(Mutex::new(NodeState::default()));
            swarm.seeds.push(addr);
            swarm.states.push(state.clone());
            swarm.tasks.push(spawn_node(sock, [i as u8 + 1; 20], state));
        }
        swarm
    }

    fn start(&self) -> Start {
        Start::Seeds(self.seeds.clone())
    }

    fn plant(&self, node: usize, target: [u8; 20], stored: Stored) {
        self.states[node]
            .lock()
            .unwrap()
            .items
            .insert(target, stored);
    }

    fn held_seq(&self, node: usize, target: &[u8; 20]) -> Option<i64> {
        self.states[node]
            .lock()
            .unwrap()
            .items
            .get(target)
            .and_then(|s| s.seq)
    }

    fn puts(&self) -> usize {
        self.states.iter().map(|s| s.lock().unwrap().puts).sum()
    }
}

impl Drop for Swarm {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

async fn client() -> UdpSocket {
    UdpSocket::bind("127.0.0.1:0").await.unwrap()
}

const BUDGET: Duration = Duration::from_secs(5);

#[tokio::test]
async fn put_then_get_round_trips_through_the_dht() {
    let swarm = Swarm::new(3).await;
    let item = MutableItem::sign(&SEED, SALT, 1, &value(1)).unwrap();
    let report = put_mutable_on(&client().await, swarm.start(), &item, None, BUDGET)
        .await
        .unwrap();
    assert_eq!(report.sent, 3);
    assert_eq!(report.acknowledged, 3);
    assert!(report.errors.is_empty());
    for node in 0..3 {
        assert_eq!(swarm.held_seq(node, &item.target()), Some(1));
    }
    let got = get_mutable_on(
        &client().await,
        swarm.start(),
        &item.key,
        SALT,
        None,
        BUDGET,
    )
    .await;
    assert_eq!(got.item, Some(item));
    assert_eq!(got.verified, 3);
    assert_eq!(got.rejected, 0);
}

#[tokio::test]
async fn a_higher_sequence_number_replaces_and_a_lower_one_is_refused() {
    let swarm = Swarm::new(3).await;
    let first = MutableItem::sign(&SEED, SALT, 1, &value(1)).unwrap();
    let second = MutableItem::sign(&SEED, SALT, 2, &value(2)).unwrap();
    put_mutable_on(&client().await, swarm.start(), &first, None, BUDGET)
        .await
        .unwrap();
    let report = put_mutable_on(&client().await, swarm.start(), &second, None, BUDGET)
        .await
        .unwrap();
    assert_eq!(report.acknowledged, 3);
    for node in 0..3 {
        assert_eq!(swarm.held_seq(node, &second.target()), Some(2));
    }
    let puts = swarm.puts();
    // Republishing the older item is refused before anything is written.
    let refused = put_mutable_on(&client().await, swarm.start(), &first, None, BUDGET).await;
    assert_eq!(refused, Err(ItemError::StaleSeq { held: 2 }));
    assert_eq!(swarm.puts(), puts);
    // A different value at the held sequence number is refused too.
    let rival = MutableItem::sign(&SEED, SALT, 2, &value(9)).unwrap();
    let refused = put_mutable_on(&client().await, swarm.start(), &rival, None, BUDGET).await;
    assert_eq!(refused, Err(ItemError::SeqConflict));
    assert_eq!(swarm.puts(), puts);
    // Re-putting the same item (the periodic refresh) is fine.
    let report = put_mutable_on(&client().await, swarm.start(), &second, None, BUDGET)
        .await
        .unwrap();
    assert_eq!(report.acknowledged, 3);
}

#[tokio::test]
async fn get_keeps_the_highest_sequence_number_and_counts_conflicts() {
    let swarm = Swarm::new(4).await;
    let old = MutableItem::sign(&SEED, SALT, 1, &value(1)).unwrap();
    let new = MutableItem::sign(&SEED, SALT, 2, &value(2)).unwrap();
    let rival = MutableItem::sign(&SEED, SALT, 2, &value(3)).unwrap();
    let target = old.target();
    swarm.plant(0, target, stored_from(&old));
    swarm.plant(1, target, stored_from(&new));
    swarm.plant(2, target, stored_from(&old));
    swarm.plant(3, target, stored_from(&rival));
    let got = get_mutable_on(&client().await, swarm.start(), &old.key, SALT, None, BUDGET).await;
    let kept = got.item.unwrap();
    assert_eq!(kept.seq, 2);
    assert_eq!(got.verified, 4);
    assert_eq!(got.conflicts, 1);

    // With sequence memory at 2, nothing newer exists.
    let got = get_mutable_on(
        &client().await,
        swarm.start(),
        &old.key,
        SALT,
        Some(2),
        BUDGET,
    )
    .await;
    assert_eq!(got.item, None);
    let got = get_mutable_on(
        &client().await,
        swarm.start(),
        &old.key,
        SALT,
        Some(1),
        BUDGET,
    )
    .await;
    assert_eq!(got.item.map(|i| i.seq), Some(2));
}

#[tokio::test]
async fn conflicts_only_count_at_the_returned_sequence_number() {
    // Two values conflict at seq 1, but seq 2 wins: whatever order the replies arrive in,
    // no conflict is reported for the returned item.
    let swarm = Swarm::new(3).await;
    let one = MutableItem::sign(&SEED, SALT, 1, &value(1)).unwrap();
    let one_rival = MutableItem::sign(&SEED, SALT, 1, &value(5)).unwrap();
    let two = MutableItem::sign(&SEED, SALT, 2, &value(2)).unwrap();
    let target = one.target();
    swarm.plant(0, target, stored_from(&one));
    swarm.plant(1, target, stored_from(&one_rival));
    swarm.plant(2, target, stored_from(&two));
    let got = get_mutable_on(&client().await, swarm.start(), &one.key, SALT, None, BUDGET).await;
    assert_eq!(got.item.map(|i| i.seq), Some(2));
    assert_eq!(got.verified, 3);
    assert_eq!(got.conflicts, 0);
}

#[test]
fn stale_replies_do_not_end_a_get() {
    let stale = MutableItem::sign(&SEED, SALT, 1, &value(1)).unwrap();
    let fresh = MutableItem::sign(&SEED, SALT, 2, &value(2)).unwrap();
    let rival = MutableItem::sign(&SEED, SALT, 2, &value(3)).unwrap();
    let mut got = MutableGet::default();
    // Three stale replies, then a newer item: the count restarts at the newer `seq`.
    for _ in 0..3 {
        assert!(!got.note(stale.clone()));
    }
    assert!(!got.note(fresh.clone()));
    assert_eq!(got.at_best, 1);
    // More stale replies never count.
    for _ in 0..4 {
        assert!(!got.note(stale.clone()));
    }
    // Replies at the newer `seq`, conflicting or not, do.
    assert!(!got.note(rival.clone()));
    assert!(!got.note(fresh.clone()));
    assert!(got.note(fresh.clone()));
    assert_eq!(got.item.map(|i| i.seq), Some(2));
    assert_eq!(got.verified, 11);
    assert_eq!(got.conflicts, 1);
    assert_eq!(got.at_best, 4);
}

#[tokio::test]
async fn get_rejects_forged_foreign_and_oversized_items() {
    let swarm = Swarm::new(4).await;
    let item = MutableItem::sign(&SEED, SALT, 5, &value(1)).unwrap();
    let target = item.target();
    // Bad signature.
    let mut forged = stored_from(&item);
    forged.v = value(2);
    swarm.plant(0, target, forged);
    // A valid item for another key, served under this target.
    let foreign = MutableItem::sign(&OTHER_SEED, SALT, 6, &value(1)).unwrap();
    swarm.plant(1, target, stored_from(&foreign));
    // An item whose value exceeds the BEP-44 limit.
    let mut big = b"1001:".to_vec();
    big.extend_from_slice(&[b'a'; 1001]);
    let mut oversized = stored_from(&item);
    oversized.v = big;
    swarm.plant(2, target, oversized);
    // An item with no signature at all.
    let mut unsigned = stored_from(&item);
    unsigned.sig = None;
    swarm.plant(3, target, unsigned);

    let got = get_mutable_on(
        &client().await,
        swarm.start(),
        &item.key,
        SALT,
        None,
        BUDGET,
    )
    .await;
    assert_eq!(got.item, None);
    assert_eq!(got.verified, 0);
    assert_eq!(got.rejected, 4);
}

#[tokio::test]
async fn cas_is_ignored_by_nodes_with_an_empty_slot() {
    // `cas` checks an overwrite; a node holding nothing stores the item regardless.
    let swarm = Swarm::new(2).await;
    let item = MutableItem::sign(&SEED, b"", 2, &value(2)).unwrap();
    let report = put_mutable_on(&client().await, swarm.start(), &item, Some(7), BUDGET)
        .await
        .unwrap();
    assert_eq!(report.acknowledged, 2);
    assert!(report.errors.is_empty());
    for node in 0..2 {
        assert_eq!(swarm.held_seq(node, &item.target()), Some(2));
    }
}

#[tokio::test]
async fn cas_mismatch_is_reported_by_the_nodes() {
    let swarm = Swarm::new(2).await;
    let first = MutableItem::sign(&SEED, b"", 1, &value(1)).unwrap();
    put_mutable_on(&client().await, swarm.start(), &first, None, BUDGET)
        .await
        .unwrap();
    let second = MutableItem::sign(&SEED, b"", 2, &value(2)).unwrap();
    let report = put_mutable_on(&client().await, swarm.start(), &second, Some(7), BUDGET)
        .await
        .unwrap();
    assert_eq!(report.acknowledged, 0);
    assert_eq!(report.errors, vec![301, 301]);
    let report = put_mutable_on(&client().await, swarm.start(), &second, Some(1), BUDGET)
        .await
        .unwrap();
    assert_eq!(report.acknowledged, 2);
}

#[tokio::test]
async fn immutable_items_round_trip_and_are_checked_against_their_hash() {
    let swarm = Swarm::new(2).await;
    let report = put_immutable_on(&client().await, swarm.start(), BEP44_VALUE, BUDGET).await;
    assert_eq!(report.acknowledged, 2);
    let target = immutable_target(BEP44_VALUE);
    assert_eq!(
        get_immutable_on(&client().await, swarm.start(), &target, BUDGET).await,
        Some(BEP44_VALUE.to_vec())
    );

    // A value that does not hash to the target is never returned.
    let wrong = Swarm::new(1).await;
    wrong.plant(
        0,
        target,
        Stored {
            k: None,
            seq: None,
            sig: None,
            v: b"5:other".to_vec(),
        },
    );
    assert_eq!(
        get_immutable_on(&client().await, wrong.start(), &target, BUDGET).await,
        None
    );
}

#[tokio::test]
async fn put_writes_only_to_the_closest_token_holders() {
    // More token holders than the fanout: only the PUT_FANOUT closest are written.
    let swarm = Swarm::new(PUT_FANOUT + 2).await;
    let item = MutableItem::sign(&SEED, b"", 1, &value(1)).unwrap();
    let report = put_mutable_on(&client().await, swarm.start(), &item, None, BUDGET)
        .await
        .unwrap();
    assert_eq!(report.sent, PUT_FANOUT);
    assert_eq!(report.acknowledged, PUT_FANOUT);
    let target = item.target();
    let mut written: Vec<[u8; 20]> = (0..swarm.seeds.len())
        .filter(|&n| swarm.held_seq(n, &target).is_some())
        .map(|n| distance(&[n as u8 + 1; 20], &target))
        .collect();
    let mut all: Vec<[u8; 20]> = (0..swarm.seeds.len())
        .map(|n| distance(&[n as u8 + 1; 20], &target))
        .collect();
    written.sort();
    all.sort();
    all.truncate(PUT_FANOUT);
    assert_eq!(written, all);
}
