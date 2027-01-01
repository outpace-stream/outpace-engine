use super::*;

#[test]
fn announce_does_not_settle_after_closer_referral_is_evicted() {
    let mut targets = AnnounceTargets::new([0; 20]);
    let addr = SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 1);
    for d in 100..100 + ANNOUNCE_FANOUT as u8 {
        targets.closest.insert([d; 20], (addr, Vec::new()));
    }
    assert!(targets.settled());

    targets.pending.extend((1..=65).map(|d| ([d; 20], addr)));
    targets.trim_pending();
    assert_eq!(targets.pending.len(), ANNOUNCE_PENDING_CAP);
    assert!(!targets.pending.contains(&([65; 20], addr)));
    targets.pending.clear();
    assert!(!targets.settled());

    // Once the retained token holders are closer than all evicted
    // referrals, overflow no longer prevents early completion.
    targets.closest.clear();
    for d in 1..=ANNOUNCE_FANOUT as u8 {
        targets.closest.insert([d; 20], (addr, Vec::new()));
    }
    assert!(targets.settled());
}

#[test]
fn an_evicted_referral_that_answers_no_longer_holds_the_walk() {
    let mut targets = AnnounceTargets::new([0; 20]);
    let addr = SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 1);
    for d in 100..100 + ANNOUNCE_FANOUT as u8 {
        targets.closest.insert([d; 20], (addr, Vec::new()));
    }
    // Node 105 could displace the farthest holder, but 64 nearer referrals push it out.
    targets.pending.extend((1..=64).map(|d| ([d; 20], addr)));
    targets.pending.insert(([105; 20], addr));
    targets.trim_pending();
    assert!(targets.evicted.contains(&([105; 20], addr)));
    let answer = |d: u8| GetPeersResponse {
        id: Some([d; 20]),
        ..Default::default()
    };
    for d in 1..=64 {
        assert!(!targets.note(addr, &answer(d)), "node 105 may still answer");
    }
    assert!(
        targets.note(addr, &answer(105)),
        "once it answers, nothing nearer is outstanding"
    );
}

#[test]
fn a_reply_from_another_endpoint_does_not_discharge_a_referral() {
    let mut targets = AnnounceTargets::new([0; 20]);
    let referred = SocketAddrV4::new(std::net::Ipv4Addr::new(192, 0, 2, 1), 1);
    let impostor = SocketAddrV4::new(std::net::Ipv4Addr::new(192, 0, 2, 2), 1);
    for d in 100..100 + ANNOUNCE_FANOUT as u8 {
        targets.closest.insert([d; 20], (referred, Vec::new()));
    }
    targets.pending.insert(([1; 20], referred));
    let claim = GetPeersResponse {
        id: Some([1; 20]),
        ..Default::default()
    };
    assert!(
        !targets.note(impostor, &claim),
        "the referred endpoint has not answered"
    );
    assert!(targets.note(referred, &claim));
}

async fn bootstrap_resolution_control(slow: bool) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Condvar, Mutex};
    let responder = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&responder);
    let peer: SocketAddrV4 = "1.2.3.4:43210".parse().unwrap();
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let slow_started = Arc::new(AtomicUsize::new(0));
    let slow_finished = Arc::new(AtomicUsize::new(0));
    let resolver = Resolver::controlled({
        let gate = gate.clone();
        let started = slow_started.clone();
        let finished = slow_finished.clone();
        move |host| {
            if host.starts_with("slow.") {
                started.fetch_add(1, Ordering::SeqCst);
                let mut released = gate.0.lock().unwrap();
                while !*released {
                    released = gate.1.wait(released).unwrap();
                }
                finished.fetch_add(1, Ordering::SeqCst);
            }
            Ok(vec![SocketAddr::V4(seed)])
        }
    });
    let server = tokio::spawn(async move {
        let mut bytes = [0; 2048];
        let (n, caller) = responder.recv_from(&mut bytes).await.unwrap();
        let reply = response_with(&buf_txid(&bytes[..n]), &[peer], &[]);
        responder.send_to(&reply, caller).await.unwrap();
    });
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let (publication, mut received) = tokio::sync::mpsc::channel(1);
    let terminal_resolver = resolver.clone();
    let run = tokio::spawn(async move {
        let hosts: &[&str] = if slow {
            &["healthy.invalid:1", "slow.invalid:1"]
        } else {
            &["healthy.invalid:1"]
        };
        dht_walk_with_bootstraps(
            &[0; 20],
            Duration::from_millis(500),
            &socket,
            hosts,
            resolver,
            None,
            |_, response| {
                if response.peers.contains(&peer) {
                    let _ = publication.try_send(peer);
                    return true;
                }
                false
            },
        )
        .await
    });
    let prompt = tokio::time::timeout(Duration::from_millis(200), received.recv()).await;
    let slow_pending = !slow
        || (slow_started.load(Ordering::SeqCst) == 1 && slow_finished.load(Ordering::SeqCst) == 0);
    let terminal = tokio::time::timeout(Duration::from_millis(800), run)
        .await
        .unwrap()
        .unwrap();
    *gate.0.lock().unwrap() = true;
    gate.1.notify_all();
    tokio::time::timeout(Duration::from_secs(2), async {
        while slow_finished.load(Ordering::SeqCst) != slow_started.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    terminal_resolver.finish_controlled().await;
    server.abort();
    let _ = server.await;
    assert!(
        slow_pending,
        "slow native lookup was not outstanding at the measured publication boundary"
    );
    assert!(matches!(prompt, Ok(Some(found)) if found == peer), "healthy resolved bootstrap received no prompt correlated query/publication while another lookup remained pending; queried={}", terminal.nodes_queried);
}
#[tokio::test]
async fn healthy_bootstrap_publishes_before_slow_resolution_finishes() {
    bootstrap_resolution_control(true).await;
}
#[tokio::test]
async fn healthy_bootstrap_resolution_positive_control() {
    bootstrap_resolution_control(false).await;
}

#[tokio::test]
async fn late_bootstrap_joins_the_same_walk_after_first_seed_is_unproductive() {
    use std::sync::{Arc, Condvar, Mutex};
    let silent = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let healthy = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let silent_addr = v4_addr(&silent);
    let healthy_addr = v4_addr(&healthy);
    let peer: SocketAddrV4 = "1.2.3.4:43211".parse().unwrap();
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let resolver = Resolver::controlled({
        let gate = gate.clone();
        move |host| {
            if host.starts_with("late.") {
                let mut released = gate.0.lock().unwrap();
                while !*released {
                    released = gate.1.wait(released).unwrap();
                }
                Ok(vec![SocketAddr::V4(healthy_addr)])
            } else {
                Ok(vec![SocketAddr::V4(silent_addr)])
            }
        }
    });
    let release_gate = gate.clone();
    let servers = tokio::spawn(async move {
        let mut bytes = [0; 2048];
        // Resolve the late useful seed only once the first real UDP query was sent.
        silent.recv_from(&mut bytes).await.unwrap();
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        let (n, caller) = healthy.recv_from(&mut bytes).await.unwrap();
        healthy
            .send_to(&response_with(&buf_txid(&bytes[..n]), &[peer], &[]), caller)
            .await
            .unwrap();
    });
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let started = Instant::now();
    let mut published = false;
    let metrics = dht_walk_with_bootstraps(
        &[0; 20],
        Duration::from_millis(500),
        &socket,
        &["first.invalid:1", "late.invalid:1"],
        resolver.clone(),
        None,
        |_, response| {
            published |= response.peers.contains(&peer);
            published
        },
    )
    .await;
    let elapsed = started.elapsed();
    *release_gate.0.lock().unwrap() = true;
    release_gate.1.notify_all();
    servers.abort();
    let _ = servers.await;
    resolver.finish_controlled().await;
    assert!(
        published,
        "later bootstrap was lost after first unproductive seed"
    );
    assert_eq!(metrics.bootstrap_seeded, 2);
    assert_eq!(metrics.nodes_queried, 2);
    assert_eq!(metrics.valid_responses, 1);
    assert!(
        elapsed < Duration::from_millis(300),
        "late seed waited for a renewed/serial response budget"
    );
}

#[test]
fn get_peers_query_roundtrips() {
    let q = build_get_peers(&[1u8; 20], &[2u8; 20], b"aa");
    let d = Bencode::parse(&q).unwrap();
    assert_eq!(
        d.get(b"q").unwrap().as_bytes(),
        Some(b"get_peers".as_slice())
    );
    assert_eq!(d.get(b"y").unwrap().as_bytes(), Some(b"q".as_slice()));
    let a = d.get(b"a").unwrap();
    assert_eq!(
        a.get(b"info_hash").unwrap().as_bytes(),
        Some([2u8; 20].as_slice())
    );
}

#[test]
fn announce_peer_query_roundtrips() {
    let q = build_announce_peer(&[1u8; 20], &[2u8; 20], 8621, b"tok123", b"aa");
    let d = Bencode::parse(&q).unwrap();
    assert_eq!(
        d.get(b"q").unwrap().as_bytes(),
        Some(b"announce_peer".as_slice())
    );
    assert_eq!(d.get(b"y").unwrap().as_bytes(), Some(b"q".as_slice()));
    let a = d.get(b"a").unwrap();
    assert_eq!(
        a.get(b"info_hash").unwrap().as_bytes(),
        Some([2u8; 20].as_slice())
    );
    assert_eq!(a.get(b"id").unwrap().as_bytes(), Some([1u8; 20].as_slice()));
    assert_eq!(a.get(b"port").unwrap().as_int(), Some(8621));
    assert_eq!(
        a.get(b"token").unwrap().as_bytes(),
        Some(b"tok123".as_slice())
    );
    assert!(
        a.get(b"implied_port").is_none(),
        "the engine sends no implied_port"
    );
}

/// Byte-exact engine shapes: keys `a q t v y`, the pymdht `v` tag, 2-byte txids.
#[test]
fn queries_match_engine_wire_shape() {
    let id = [1u8; 20];
    let ih = [2u8; 20];
    let mut expected = b"d1:ad2:id20:".to_vec();
    expected.extend_from_slice(&id);
    expected.extend_from_slice(b"9:info_hash20:");
    expected.extend_from_slice(&ih);
    expected.extend_from_slice(b"e1:q9:get_peers1:t2:aa1:v4:NS\x01\x181:y1:qe");
    assert_eq!(build_get_peers(&id, &ih, b"aa"), expected);

    let mut expected = b"d1:ad2:id20:".to_vec();
    expected.extend_from_slice(&id);
    expected.extend_from_slice(b"9:info_hash20:");
    expected.extend_from_slice(&ih);
    expected.extend_from_slice(b"4:porti8621e5:token2:tke1:q13:announce_peer1:t2:aa");
    expected.extend_from_slice(b"1:v4:NS\x01\x181:y1:qe");
    assert_eq!(build_announce_peer(&id, &ih, 8621, b"tk", b"aa"), expected);
}

#[test]
fn node_id_is_stable_for_the_process() {
    assert_eq!(session_node_id(), session_node_id());
}

#[test]
fn parses_values_peers() {
    // r = { id:20, token:.., values: [ "<4 ip><2 port>" ] }
    let mut r: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    r.insert(b"id".to_vec(), Bencode::Bytes(vec![0; 20]));
    let peer = vec![87u8, 221, 96, 148, 0x21, 0xAD]; // 87.221.96.148:8621
    r.insert(
        b"values".to_vec(),
        Bencode::List(vec![Bencode::Bytes(peer)]),
    );
    let mut top: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    top.insert(b"r".to_vec(), Bencode::Dict(r));
    top.insert(b"y".to_vec(), Bencode::Bytes(b"r".to_vec()));
    let resp = parse_response(&Bencode::Dict(top).encode()).unwrap();
    assert_eq!(resp.peers, vec!["87.221.96.148:8621".parse().unwrap()]);
}

#[test]
fn parses_token_needed_to_announce_back() {
    let mut r: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    r.insert(b"id".to_vec(), Bencode::Bytes(vec![0; 20]));
    r.insert(b"token".to_vec(), Bencode::Bytes(b"opaque-tok".to_vec()));
    let mut top: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    top.insert(b"r".to_vec(), Bencode::Dict(r));
    top.insert(b"y".to_vec(), Bencode::Bytes(b"r".to_vec()));
    let resp = parse_response(&Bencode::Dict(top).encode()).unwrap();
    assert_eq!(resp.token, Some(b"opaque-tok".to_vec()));
}

#[test]
fn no_token_parses_as_none() {
    let mut r: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    r.insert(b"id".to_vec(), Bencode::Bytes(vec![0; 20]));
    let mut top: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    top.insert(b"r".to_vec(), Bencode::Dict(r));
    top.insert(b"y".to_vec(), Bencode::Bytes(b"r".to_vec()));
    let resp = parse_response(&Bencode::Dict(top).encode()).unwrap();
    assert_eq!(resp.token, None);
}

#[test]
fn parses_compact_nodes() {
    let mut node = vec![9u8; 20]; // node id
    node.extend_from_slice(&[1, 2, 3, 4, 0x1A, 0xE1]); // 1.2.3.4:6881
    let mut r: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    r.insert(b"nodes".to_vec(), Bencode::Bytes(node));
    let mut top: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    top.insert(b"r".to_vec(), Bencode::Dict(r));
    top.insert(b"y".to_vec(), Bencode::Bytes(b"r".to_vec()));
    let resp = parse_response(&Bencode::Dict(top).encode()).unwrap();
    assert_eq!(resp.nodes.len(), 1);
    assert_eq!(resp.nodes[0].1, "1.2.3.4:6881".parse().unwrap());
}

// --- Malformed / hostile KRPC response hardening (#41) ---
//
// Public DHT UDP is untrusted, so `parse_response` must ignore anything that isn't a
// well-formed `get_peers` *response*, rather than mining peers/nodes/tokens out of it.

/// Build a raw top-level KRPC message: an optional `y` (message type), a `t`
/// transaction id, and the given `r` value — which need not be a dict, so malformed
/// shapes can be exercised.
fn krpc_message(y: Option<&[u8]>, r: Bencode) -> Vec<u8> {
    let mut top: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    top.insert(b"t".to_vec(), Bencode::Bytes(b"aa".to_vec()));
    if let Some(y) = y {
        top.insert(b"y".to_vec(), Bencode::Bytes(y.to_vec()));
    }
    top.insert(b"r".to_vec(), r);
    Bencode::Dict(top).encode()
}

/// Build an `r` response dict from optional `values`/`nodes`/`token` parts.
fn r_dict(values: Option<Bencode>, nodes: Option<Bencode>, token: Option<Bencode>) -> Bencode {
    let mut r: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    r.insert(b"id".to_vec(), Bencode::Bytes(vec![7; 20]));
    if let Some(v) = values {
        r.insert(b"values".to_vec(), v);
    }
    if let Some(n) = nodes {
        r.insert(b"nodes".to_vec(), n);
    }
    if let Some(t) = token {
        r.insert(b"token".to_vec(), t);
    }
    Bencode::Dict(r)
}

/// A `values` list carrying exactly one valid compact peer (10.0.0.1:1111).
fn one_valid_peer_values() -> Bencode {
    Bencode::List(vec![Bencode::Bytes(vec![10, 0, 0, 1, 0x04, 0x57])])
}

#[test]
fn ignores_message_whose_type_is_not_a_response() {
    // y = "q" (a query), not "r". A hostile packet can still smuggle an `r` dict with
    // peers and a token; gating on the message type keeps those from being trusted.
    let r = r_dict(
        Some(one_valid_peer_values()),
        None,
        Some(Bencode::Bytes(b"tok".to_vec())),
    );
    assert!(parse_response(&krpc_message(Some(b"q"), r)).is_none());
}

#[test]
fn ignores_response_with_missing_message_type() {
    // BEP-5 requires `y`; a message that omits it is malformed and must be ignored.
    let r = r_dict(Some(one_valid_peer_values()), None, None);
    assert!(parse_response(&krpc_message(None, r)).is_none());
}

#[test]
fn ignores_error_message() {
    // KRPC error: y="e", e=[code, msg], no `r`.
    let mut top: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    top.insert(b"t".to_vec(), Bencode::Bytes(b"aa".to_vec()));
    top.insert(b"y".to_vec(), Bencode::Bytes(b"e".to_vec()));
    top.insert(
        b"e".to_vec(),
        Bencode::List(vec![Bencode::Int(201), Bencode::Bytes(b"err".to_vec())]),
    );
    assert!(parse_response(&Bencode::Dict(top).encode()).is_none());
}

#[test]
fn ignores_response_whose_r_is_not_a_dict() {
    // y="r" but `r` is a byte string, not the expected dict — reject deterministically
    // instead of silently treating it as an empty response.
    let raw = krpc_message(Some(b"r"), Bencode::Bytes(b"not-a-dict".to_vec()));
    assert!(parse_response(&raw).is_none());
}

#[test]
fn ignores_partial_trailing_compact_node_record() {
    // One full 26-byte node followed by a truncated fragment: the fragment is dropped,
    // the valid node survives.
    let mut nodes = vec![9u8; 20];
    nodes.extend_from_slice(&[1, 2, 3, 4, 0x1A, 0xE1]); // 1.2.3.4:6881
    nodes.extend_from_slice(&[0xAB; 10]); // partial record
    let r = r_dict(None, Some(Bencode::Bytes(nodes)), None);
    let resp = parse_response(&krpc_message(Some(b"r"), r)).unwrap();
    assert_eq!(resp.nodes.len(), 1);
    assert_eq!(resp.nodes[0].1, "1.2.3.4:6881".parse().unwrap());
}

#[test]
fn skips_invalid_compact_peer_values() {
    // Wrong-length entries, a port-0 entry, and a non-bytes entry are all skipped;
    // only the one valid compact peer survives.
    let vals = Bencode::List(vec![
        Bencode::Bytes(vec![10, 0, 0, 5]),       // too short (4 bytes)
        Bencode::Bytes(vec![10, 0, 0, 6, 0, 0]), // port 0
        Bencode::Bytes(vec![10, 0, 0, 7, 0x04, 0x57, 0xFF]), // too long (7 bytes)
        Bencode::Int(42),                        // not bytes at all
        Bencode::Bytes(vec![10, 0, 0, 1, 0x04, 0x57]), // valid -> 10.0.0.1:1111
    ]);
    let r = r_dict(Some(vals), None, None);
    let resp = parse_response(&krpc_message(Some(b"r"), r)).unwrap();
    assert_eq!(resp.peers, vec!["10.0.0.1:1111".parse().unwrap()]);
}

#[test]
fn ignores_values_that_are_not_a_list() {
    // `values` as a byte string (not a list) yields no peers.
    let r = r_dict(
        Some(Bencode::Bytes(vec![10, 0, 0, 1, 0x04, 0x57])),
        None,
        None,
    );
    let resp = parse_response(&krpc_message(Some(b"r"), r)).unwrap();
    assert!(resp.peers.is_empty());
}

#[test]
fn ignores_nodes_that_are_not_bytes() {
    // `nodes` as a list (not the compact byte string) yields no nodes.
    let r = r_dict(None, Some(Bencode::List(vec![Bencode::Int(1)])), None);
    let resp = parse_response(&krpc_message(Some(b"r"), r)).unwrap();
    assert!(resp.nodes.is_empty());
}

#[test]
fn ignores_token_that_is_not_bytes() {
    // `token` as an int (not bytes) is treated as absent, not coerced.
    let r = r_dict(None, None, Some(Bencode::Int(42)));
    let resp = parse_response(&krpc_message(Some(b"r"), r)).unwrap();
    assert_eq!(resp.token, None);
}

#[test]
fn drops_payload_truncated_at_the_receive_buffer_boundary() {
    // A datagram larger than the 2048-byte receive buffer arrives truncated; the
    // remaining bencode is incomplete and must be rejected, not partially trusted.
    let big_token = vec![0x5A; 4096];
    let r = r_dict(
        Some(one_valid_peer_values()),
        None,
        Some(Bencode::Bytes(big_token)),
    );
    let raw = krpc_message(Some(b"r"), r);
    assert!(raw.len() > 2048, "fixture must exceed the receive buffer");
    assert!(parse_response(&raw[..2048]).is_none());
}

#[test]
fn distance_is_zero_to_self_and_orders() {
    assert_eq!(distance(&[5; 20], &[5; 20]), [0; 20]);
    assert!(distance(&[0; 20], &[1; 20]) < distance(&[0xff; 20], &[0; 20]));
}

/// Extract the KRPC transaction id (`t`) from a raw query/response buffer.
fn buf_txid(buf: &[u8]) -> Vec<u8> {
    Bencode::parse(buf)
        .unwrap()
        .get(b"t")
        .and_then(Bencode::as_bytes)
        .expect("query must carry a transaction id")
        .to_vec()
}

/// Build a `get_peers` `values` response echoing `txid` and carrying `peers`.
fn values_response(txid: &[u8], peers: &[SocketAddrV4]) -> Vec<u8> {
    let vals: Vec<Bencode> = peers
        .iter()
        .map(|p| {
            let mut b = Vec::new();
            b.extend_from_slice(&p.ip().octets());
            b.extend_from_slice(&p.port().to_be_bytes());
            Bencode::Bytes(b)
        })
        .collect();
    let mut r: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    r.insert(b"id".to_vec(), Bencode::Bytes(vec![7; 20]));
    r.insert(b"values".to_vec(), Bencode::List(vals));
    let mut top: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    top.insert(b"t".to_vec(), Bencode::Bytes(txid.to_vec()));
    top.insert(b"y".to_vec(), Bencode::Bytes(b"r".to_vec()));
    top.insert(b"r".to_vec(), Bencode::Dict(r));
    Bencode::Dict(top).encode()
}

#[test]
fn parse_response_extracts_transaction_id() {
    // The transaction id lives at the top level (`t`), not inside `r`; the walk needs it
    // to correlate a reply against the query it answers.
    let resp = values_response(b"Zx", &["10.0.0.9:9000".parse().unwrap()]);
    let got = parse_response(&resp).unwrap();
    assert_eq!(got.txid, b"Zx".to_vec());
}

#[tokio::test]
async fn dht_stream_publishes_first_correlated_reply_before_later_reply() {
    let mut servers = tokio::task::JoinSet::new();
    let mut seeds = Vec::new();
    for (i, delay) in [Duration::ZERO, Duration::from_millis(600)]
        .into_iter()
        .enumerate()
    {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let seed = v4_addr(&socket);
        seeds.push(seed);
        servers.spawn(async move {
            let mut buf = [0; 2048];
            let (n, client) = socket.recv_from(&mut buf).await.unwrap();
            let txid = buf_txid(&buf[..n]);
            tokio::time::sleep(delay).await;
            let peer = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 1000 + i as u16);
            socket
                .send_to(&values_response(&txid, &[peer]), client)
                .await
                .unwrap();
        });
    }
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let walk = tokio::spawn(async move {
        dht_stream_from_seeds(&[9; 20], Duration::from_secs(2), 2, seeds, tx).await;
    });
    let first = tokio::time::timeout(Duration::from_millis(250), rx.recv()).await;
    if first.is_err() {
        walk.abort();
        servers.abort_all();
    }
    if let Ok(first) = &first {
        let second = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(first.as_ref().unwrap(), &second);
    }
    let _ = walk.await;
    while servers.join_next().await.is_some() {}
    assert!(
        first.is_ok(),
        "first correlated peer was hidden until the walk completed"
    );
}

#[tokio::test]
async fn incremental_observer_rejects_wrong_txid_source_replay_and_duplicate_values() {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let spoof = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&socket);
    let expected = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 1234);
    let server = tokio::spawn(async move {
        let mut bytes = [0; 2048];
        let (n, client) = socket.recv_from(&mut bytes).await.unwrap();
        let txid = buf_txid(&bytes[..n]);
        let mut wrong = txid.clone();
        wrong.push(0xff);
        let bad = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 4321);
        socket
            .send_to(&values_response(&wrong, &[bad]), client)
            .await
            .unwrap();
        spoof
            .send_to(&values_response(&txid, &[bad]), client)
            .await
            .unwrap();
        socket
            .send_to(&values_response(&txid, &[expected, expected]), client)
            .await
            .unwrap();
        socket
            .send_to(&values_response(&txid, &[bad]), client)
            .await
            .unwrap();
    });
    let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
    dht_stream_from_seeds(&[0; 20], Duration::from_millis(150), 8, vec![seed], sender).await;
    server.await.unwrap();
    assert_eq!(receiver.recv().await, Some(expected));
    assert!(
        receiver.recv().await.is_none(),
        "uncorrelated/replayed/duplicate peer reached production observer"
    );
}

#[tokio::test]
async fn dht_response_window_respects_remaining_walk_budget() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&server);
    let start = Instant::now();
    let peers = dht_get_peers_from_seeds(&[9; 20], Duration::from_millis(40), 8, vec![seed]).await;
    let elapsed = start.elapsed();
    assert!(peers.is_empty());
    let mut query = [0; 2048];
    assert!(
        server.try_recv_from(&mut query).is_ok(),
        "actual UDP query required"
    );
    assert!(
        elapsed < Duration::from_millis(250),
        "40ms walk consumed {elapsed:?}"
    );
}

#[tokio::test]
async fn dht_lookup_stops_once_peer_target_is_met() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&server);
    let handle = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let (n, peer) = server.recv_from(&mut buf).await.unwrap();
        // A real node echoes the query's transaction id; the client now requires it.
        let txid = buf_txid(&buf[..n]);
        let resp = values_response(
            &txid,
            &[
                "10.0.0.1:1111".parse().unwrap(),
                "10.0.0.2:2222".parse().unwrap(),
            ],
        );
        server.send_to(&resp, peer).await.unwrap();
    });

    let start = Instant::now();
    let peers = dht_get_peers_from_seeds(&[9u8; 20], Duration::from_secs(5), 2, vec![seed]).await;
    assert_eq!(
        peers,
        vec![
            "10.0.0.1:1111".parse().unwrap(),
            "10.0.0.2:2222".parse().unwrap()
        ]
    );
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "lookup should return as soon as enough peers are available"
    );
    handle.await.unwrap();
}

#[tokio::test]
async fn dht_ignores_response_with_wrong_transaction_id() {
    // A valid-looking response from the queried node but echoing a transaction id we never
    // sent must not contribute peers — it is unrelated (or forged) traffic.
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&server);
    let handle = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let (n, peer) = server.recv_from(&mut buf).await.unwrap();
        let real = buf_txid(&buf[..n]);
        // Deliberately corrupt the echoed txid so it cannot match any inflight query.
        let mut wrong = real.clone();
        wrong.push(0xff);
        let resp = values_response(&wrong, &["10.0.0.1:1111".parse().unwrap()]);
        server.send_to(&resp, peer).await.unwrap();
    });

    let peers =
        dht_get_peers_from_seeds(&[9u8; 20], Duration::from_millis(1200), 2, vec![seed]).await;
    assert!(
        peers.is_empty(),
        "response with a mismatched transaction id must be ignored, got {peers:?}"
    );
    handle.await.unwrap();
}

#[tokio::test]
async fn dht_ignores_response_from_wrong_source() {
    // A response echoing the correct transaction id but arriving from an address we never
    // queried must be ignored: an off-path attacker who guesses/observes the txid still
    // cannot inject peers unless the source also matches the inflight query.
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let spoofer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&server);
    let handle = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        // The queried node stays silent; the spoofer (different source) replies with the
        // correct txid it observed from the query.
        let (n, peer) = server.recv_from(&mut buf).await.unwrap();
        let txid = buf_txid(&buf[..n]);
        let resp = values_response(&txid, &["10.0.0.1:1111".parse().unwrap()]);
        spoofer.send_to(&resp, peer).await.unwrap();
    });

    let peers =
        dht_get_peers_from_seeds(&[9u8; 20], Duration::from_millis(1200), 2, vec![seed]).await;
    assert!(
        peers.is_empty(),
        "response from an unqueried source must be ignored, got {peers:?}"
    );
    handle.await.unwrap();
}

// --- Walk diagnostics / metrics (#43) ---
//
// A raw peer count hides useful failure modes (silence, malformed traffic, KRPC errors,
// uncorrelated packets, frontier exhaustion). `dht_walk_from_seeds` returns a
// `DhtWalkMetrics` so those modes are observable and deterministically testable offline.

/// Build a `get_peers` response echoing `txid` with the given compact peers and nodes.
fn response_with(
    txid: &[u8],
    peers: &[SocketAddrV4],
    nodes: &[([u8; 20], SocketAddrV4)],
) -> Vec<u8> {
    let vals: Vec<Bencode> = peers
        .iter()
        .map(|p| {
            let mut b = Vec::new();
            b.extend_from_slice(&p.ip().octets());
            b.extend_from_slice(&p.port().to_be_bytes());
            Bencode::Bytes(b)
        })
        .collect();
    let mut node_bytes = Vec::new();
    for (id, addr) in nodes {
        node_bytes.extend_from_slice(id);
        node_bytes.extend_from_slice(&addr.ip().octets());
        node_bytes.extend_from_slice(&addr.port().to_be_bytes());
    }
    let mut r: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    r.insert(b"id".to_vec(), Bencode::Bytes(vec![7; 20]));
    if !peers.is_empty() {
        r.insert(b"values".to_vec(), Bencode::List(vals));
    }
    if !nodes.is_empty() {
        r.insert(b"nodes".to_vec(), Bencode::Bytes(node_bytes));
    }
    let mut top: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    top.insert(b"t".to_vec(), Bencode::Bytes(txid.to_vec()));
    top.insert(b"y".to_vec(), Bencode::Bytes(b"r".to_vec()));
    top.insert(b"r".to_vec(), Bencode::Dict(r));
    Bencode::Dict(top).encode()
}

/// Build a KRPC error message (`y == "e"`) echoing `txid`.
fn error_response(txid: &[u8]) -> Vec<u8> {
    let mut top: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    top.insert(b"t".to_vec(), Bencode::Bytes(txid.to_vec()));
    top.insert(b"y".to_vec(), Bencode::Bytes(b"e".to_vec()));
    top.insert(
        b"e".to_vec(),
        Bencode::List(vec![Bencode::Int(201), Bencode::Bytes(b"err".to_vec())]),
    );
    Bencode::Dict(top).encode()
}

fn v4_addr(sock: &UdpSocket) -> SocketAddrV4 {
    match sock.local_addr().unwrap() {
        SocketAddr::V4(v4) => v4,
        _ => panic!("test socket must be IPv4"),
    }
}

#[tokio::test]
async fn walk_metrics_count_a_successful_response_path() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&server);
    let handle = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let (n, peer) = server.recv_from(&mut buf).await.unwrap();
        let txid = buf_txid(&buf[..n]);
        let resp = response_with(
            &txid,
            &[
                "10.0.0.1:1111".parse().unwrap(),
                "10.0.0.2:2222".parse().unwrap(),
            ],
            &[([9u8; 20], "1.2.3.4:6881".parse().unwrap())],
        );
        server.send_to(&resp, peer).await.unwrap();
    });

    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut seen: BTreeSet<SocketAddrV4> = BTreeSet::new();
    let metrics = dht_walk_from_seeds(
        &[9u8; 20],
        Duration::from_secs(5),
        &client,
        vec![seed],
        |_src, resp| {
            seen.extend(resp.peers.iter().copied());
            seen.len() >= 2
        },
    )
    .await;

    assert_eq!(metrics.bootstrap_seeded, 1);
    assert_eq!(metrics.nodes_queried, 1);
    assert_eq!(metrics.valid_responses, 1);
    assert_eq!(metrics.peers_discovered, 2);
    assert_eq!(metrics.nodes_discovered, 1);
    assert_eq!(metrics.malformed_responses, 0);
    assert_eq!(metrics.krpc_errors, 0);
    assert_eq!(metrics.uncorrelated_responses, 0);
    assert_eq!(metrics.timeouts, 0);
    handle.await.unwrap();
}

#[tokio::test]
async fn walk_metrics_count_ignored_malformed_and_error_traffic() {
    // One seed replies with a well-formed KRPC error, another with non-bencode garbage;
    // neither yields peers, and each is bucketed by its own failure mode.
    let err_server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let garbage_server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let err_seed = v4_addr(&err_server);
    let garbage_seed = v4_addr(&garbage_server);

    let h1 = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let (n, peer) = err_server.recv_from(&mut buf).await.unwrap();
        let txid = buf_txid(&buf[..n]);
        err_server
            .send_to(&error_response(&txid), peer)
            .await
            .unwrap();
    });
    let h2 = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let (_n, peer) = garbage_server.recv_from(&mut buf).await.unwrap();
        garbage_server
            .send_to(b"not-a-bencode-datagram", peer)
            .await
            .unwrap();
    });

    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let metrics = dht_walk_from_seeds(
        &[9u8; 20],
        Duration::from_secs(5),
        &client,
        vec![err_seed, garbage_seed],
        |_src, _resp| false,
    )
    .await;

    assert_eq!(metrics.valid_responses, 0);
    assert_eq!(metrics.peers_discovered, 0);
    assert_eq!(metrics.krpc_errors, 1);
    assert_eq!(metrics.malformed_responses, 1);
    assert!(metrics.frontier_exhausted);
    h1.await.unwrap();
    h2.await.unwrap();
}

#[tokio::test]
async fn walk_metrics_count_a_silent_query_as_a_timeout() {
    // A seed that receives the query but never answers: the response window elapses in
    // total silence, which is a timeout, and the walk then exhausts its frontier.
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&server);
    // Keep `server` bound (so the port stays reachable, no ICMP unreachable) but silent.

    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let metrics = dht_walk_from_seeds(
        &[9u8; 20],
        Duration::from_secs(5),
        &client,
        vec![seed],
        |_src, _resp| false,
    )
    .await;

    assert_eq!(metrics.valid_responses, 0);
    assert_eq!(metrics.timeouts, 1);
    assert!(metrics.frontier_exhausted);
    drop(server);
}

// --- Response pacing (#384) ---

/// Answer one `get_peers` query on `server` with `reply(txid)`, recording when it arrived.
fn answer_once(
    server: UdpSocket,
    reply: impl FnOnce(&[u8]) -> Vec<u8> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let (n, caller) = server.recv_from(&mut buf).await.unwrap();
        let resp = reply(&buf_txid(&buf[..n]));
        server.send_to(&resp, caller).await.unwrap();
        // Keep the port bound until the walk is done with it.
        std::future::pending::<()>().await
    })
}

#[tokio::test]
async fn multi_hop_walk_advances_as_replies_arrive() {
    // Four hops, each answering promptly with one node closer to the target and the last
    // handing over a peer. The first peer must arrive at network speed, not after one
    // fixed response window per hop.
    let target = [0u8; 20];
    let hops: Vec<UdpSocket> = bind_loopback(4).await;
    let addrs: Vec<SocketAddrV4> = hops.iter().map(v4_addr).collect();
    let peer: SocketAddrV4 = "10.0.0.1:1111".parse().unwrap();
    let mut servers = Vec::new();
    for (i, hop) in hops.into_iter().enumerate() {
        let next = addrs.get(i + 1).copied();
        servers.push(answer_once(hop, move |txid| match next {
            Some(next) => {
                let mut id = [0u8; 20];
                id[0] = 0x80 >> i;
                response_with(txid, &[], &[(id, next)])
            }
            None => response_with(txid, &[peer], &[]),
        }));
    }
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let start = Instant::now();
    let mut first_peer = None;
    let metrics = dht_walk_from_seeds(
        &target,
        Duration::from_secs(10),
        &client,
        vec![addrs[0]],
        |_src, resp| {
            if resp.peers.contains(&peer) {
                first_peer = Some(start.elapsed());
            }
            first_peer.is_some()
        },
    )
    .await;
    for server in servers {
        server.abort();
    }
    let first_peer = first_peer.expect("chain end never reached");
    eprintln!("multi-hop first peer after {first_peer:?}");
    assert_eq!(metrics.nodes_queried, 4);
    assert_eq!(metrics.valid_responses, 4);
    assert_eq!(metrics.recovery_queries, 0);
    assert!(
        first_peer < Duration::from_millis(300),
        "4-hop walk took {first_peer:?}; it is waiting out fixed rounds"
    );
}

async fn bind_loopback(n: usize) -> Vec<UdpSocket> {
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    }
    out
}

#[tokio::test]
async fn reply_after_inflight_ttl_is_rejected_without_an_intervening_wake() {
    // The only query's slot releases at SLOT_TIMEOUT; a still-pending bootstrap lookup then
    // keeps the walk parked with no other wake before the reply lands past INFLIGHT_TTL.
    // That late packet must not be correlated against the expired entry.
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&server);
    let peer: SocketAddrV4 = "10.0.0.4:4444".parse().unwrap();
    let replier = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let (n, caller) = server.recv_from(&mut buf).await.unwrap();
        tokio::time::sleep(INFLIGHT_TTL + Duration::from_millis(200)).await;
        let resp = response_with(&buf_txid(&buf[..n]), &[peer], &[]);
        server.send_to(&resp, caller).await.unwrap();
        std::future::pending::<()>().await
    });
    let mut lookups = tokio::task::JoinSet::new();
    lookups.spawn(async {
        std::future::pending::<()>().await;
        (0, Vec::new())
    });
    let mut frontier = BTreeMap::new();
    frontier.insert([0xff; 20], seed);
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut accepted = false;
    let metrics = dht_walk_owned(
        &[0u8; 20],
        Instant::now() + INFLIGHT_TTL + Duration::from_millis(600),
        &client,
        frontier,
        Vec::new(),
        lookups,
        None,
        MAX_QUERIES,
        LookupQuery::GetPeers,
        false,
        |_src, resp| {
            accepted |= resp.peers.contains(&peer);
            false
        },
    )
    .await;
    replier.abort();
    assert!(!accepted, "reply past INFLIGHT_TTL was correlated");
    assert_eq!(metrics.valid_responses, 0);
    assert_eq!(metrics.uncorrelated_responses, 1);
}

#[tokio::test]
async fn dht_walk_drops_non_global_referred_nodes_when_filtering() {
    let seed_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let target_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&seed_sock);
    let referred_loopback = v4_addr(&target_sock);
    let referred_private: SocketAddrV4 = "192.168.1.1:6881".parse().unwrap();

    let replier = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let (n, caller) = seed_sock.recv_from(&mut buf).await.unwrap();
        let resp = response_with(
            &buf_txid(&buf[..n]),
            &[],
            &[
                ([1u8; 20], referred_loopback),
                ([2u8; 20], referred_private),
            ],
        );
        seed_sock.send_to(&resp, caller).await.unwrap();
    });

    let mut frontier = BTreeMap::new();
    frontier.insert([0xff; 20], seed);
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut offered = 0;
    let metrics = dht_walk_owned(
        &[0u8; 20],
        Instant::now() + Duration::from_millis(400),
        &client,
        frontier,
        Vec::new(),
        tokio::task::JoinSet::new(),
        None,
        MAX_QUERIES,
        LookupQuery::GetPeers,
        true,
        |_, resp| {
            offered += resp.nodes.len();
            false
        },
    )
    .await;
    replier.await.unwrap();

    let mut probe = [0u8; 64];
    assert!(
        tokio::time::timeout(Duration::from_millis(80), target_sock.recv_from(&mut probe))
            .await
            .is_err(),
        "DHT walk must not send queries to referred non-global nodes"
    );
    assert_eq!(metrics.nodes_queried, 1);
    // An announce waits for closer nodes it is told about, so it must not hear of these.
    assert_eq!(offered, 0);
}

#[tokio::test]
async fn correlated_reply_frees_a_query_slot_immediately() {
    // Nine seeds in frontier order: the first answers at once (with nothing useful), the
    // next seven stay silent, and the ninth is only reachable once a slot frees. The
    // answer must free that slot right away rather than at the end of a round.
    let sockets = bind_loopback(9).await;
    let seeds: Vec<SocketAddrV4> = sockets.iter().map(v4_addr).collect();
    let mut sockets = sockets.into_iter();
    let fast = answer_once(sockets.next().unwrap(), |txid| {
        response_with(txid, &[], &[])
    });
    let silent: Vec<UdpSocket> = sockets.by_ref().take(7).collect();
    let peer: SocketAddrV4 = "10.0.0.2:2222".parse().unwrap();
    let ninth = answer_once(sockets.next().unwrap(), move |txid| {
        response_with(txid, &[peer], &[])
    });
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let start = Instant::now();
    let mut found = None;
    dht_walk_from_seeds(
        &[0u8; 20],
        Duration::from_secs(5),
        &client,
        seeds,
        |_src, resp| {
            if resp.peers.contains(&peer) {
                found = Some(start.elapsed());
            }
            found.is_some()
        },
    )
    .await;
    fast.abort();
    ninth.abort();
    drop(silent);
    let found = found.expect("ninth seed never queried");
    assert!(
        found < Duration::from_millis(300),
        "freed slot was not refilled until {found:?}"
    );
}

#[tokio::test]
async fn silent_queries_release_their_slots_after_the_soft_timeout() {
    // Eight silent seeds fill every slot. The ninth must not be queried before the soft
    // slot timeout, and must not wait for the longer correlation TTL either.
    let sockets = bind_loopback(9).await;
    let seeds: Vec<SocketAddrV4> = sockets.iter().map(v4_addr).collect();
    let mut sockets = sockets.into_iter();
    let silent: Vec<UdpSocket> = sockets.by_ref().take(8).collect();
    let peer: SocketAddrV4 = "10.0.0.3:3333".parse().unwrap();
    let ninth = answer_once(sockets.next().unwrap(), move |txid| {
        response_with(txid, &[peer], &[])
    });
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let start = Instant::now();
    let metrics = dht_walk_from_seeds(
        &[0u8; 20],
        Duration::from_secs(5),
        &client,
        seeds,
        |_src, resp| resp.peers.contains(&peer),
    )
    .await;
    let mut buf = [0u8; 2048];
    for socket in &silent {
        assert!(
            socket.try_recv_from(&mut buf).is_ok(),
            "silent seed unqueried"
        );
        assert!(
            socket.try_recv_from(&mut buf).is_err(),
            "silent seed queried twice"
        );
    }
    // The walk stops on the ninth seed's reply, so its length is when that seed was asked.
    let elapsed = start.elapsed();
    ninth.abort();
    assert_eq!(metrics.nodes_queried, 9);
    assert_eq!(metrics.valid_responses, 1);
    assert_eq!(metrics.timeouts, 8);
    assert!(
        elapsed >= SLOT_TIMEOUT - Duration::from_millis(100),
        "ninth seed queried before any slot released ({elapsed:?})"
    );
    assert!(
        elapsed < SLOT_TIMEOUT + Duration::from_millis(700),
        "slots were held for {elapsed:?}"
    );
}

#[tokio::test]
async fn walk_never_holds_more_than_max_active_slots() {
    // Twenty silent seeds. The first MAX_ACTIVE are asked at once, the next MAX_ACTIVE
    // only when their slots release at SLOT_TIMEOUT, and the budget ends before the
    // third release: exactly two full sets of slots, never more at a time.
    let sockets = bind_loopback(20).await;
    let seeds: Vec<SocketAddrV4> = sockets.iter().map(v4_addr).collect();
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let start = Instant::now();
    let metrics = dht_walk_from_seeds(
        &[0u8; 20],
        SLOT_TIMEOUT + SLOT_TIMEOUT / 3,
        &client,
        seeds,
        |_, _| false,
    )
    .await;
    let elapsed = start.elapsed();
    let mut buf = [0u8; 2048];
    let mut asked = 0;
    for socket in &sockets {
        if socket.try_recv_from(&mut buf).is_ok() {
            asked += 1;
            assert!(
                socket.try_recv_from(&mut buf).is_err(),
                "seed queried twice"
            );
        }
    }
    assert_eq!(asked, 2 * MAX_ACTIVE, "after {elapsed:?}");
    assert_eq!(metrics.nodes_queried, 2 * MAX_ACTIVE);
    assert_eq!(metrics.timeouts, MAX_ACTIVE);
}

#[tokio::test]
async fn walk_stops_asking_new_nodes_at_its_query_cap() {
    // Twelve responders that all answer at once with nothing useful, seeded as bootstrap
    // routers so a peerless dead end would normally start the recovery round. With a cap
    // of five the walk must ask exactly the five closest, skip the recovery round, and end
    // as soon as those five have answered rather than waiting out the budget.
    const CAP: usize = 5;
    let sockets = bind_loopback(12).await;
    let seeds: Vec<SocketAddrV4> = sockets.iter().map(v4_addr).collect();
    let mut frontier = BTreeMap::new();
    let mut bootstraps = Vec::new();
    for (i, seed) in seeds.iter().enumerate() {
        let mut key = [0xffu8; 20];
        key[19] = i as u8;
        frontier.insert(key, *seed);
        bootstraps.push(BootstrapNode {
            addr: *seed,
            answered: false,
        });
    }
    let responders: Vec<_> = sockets
        .into_iter()
        .map(|socket| {
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let mut queries = 0usize;
                while let Ok(Ok((n, caller))) =
                    tokio::time::timeout(Duration::from_millis(300), socket.recv_from(&mut buf))
                        .await
                {
                    queries += 1;
                    let resp = response_with(&buf_txid(&buf[..n]), &[], &[]);
                    socket.send_to(&resp, caller).await.unwrap();
                }
                queries
            })
        })
        .collect();
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let start = Instant::now();
    let metrics = dht_walk_owned(
        &[0u8; 20],
        Instant::now() + Duration::from_secs(5),
        &client,
        frontier,
        bootstraps,
        tokio::task::JoinSet::new(),
        None,
        CAP,
        LookupQuery::GetPeers,
        false,
        |_, _| false,
    )
    .await;
    let elapsed = start.elapsed();
    let mut per_seed = Vec::new();
    for responder in responders {
        per_seed.push(responder.await.unwrap());
    }
    assert_eq!(
        per_seed[..CAP],
        [1; CAP],
        "the closest seeds are asked once"
    );
    assert!(per_seed[CAP..].iter().all(|&n| n == 0), "{per_seed:?}");
    assert_eq!(metrics.nodes_queried, CAP);
    assert_eq!(metrics.valid_responses, CAP);
    assert_eq!(metrics.recovery_queries, 0);
    assert!(metrics.query_cap_reached);
    assert!(!metrics.frontier_exhausted);
    assert!(
        elapsed < Duration::from_millis(300),
        "capped walk lingered for {elapsed:?}"
    );
}

#[tokio::test]
async fn correlated_krpc_error_frees_its_slot_immediately() {
    // A node that answers with a KRPC error for our transaction will not send a usable
    // reply, so its slot must free at once rather than at SLOT_TIMEOUT.
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&server);
    let handle = answer_once(server, error_response);
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let start = Instant::now();
    let metrics = dht_walk_from_seeds(
        &[9u8; 20],
        Duration::from_secs(10),
        &client,
        vec![seed],
        |_src, _resp| false,
    )
    .await;
    let elapsed = start.elapsed();
    handle.abort();
    assert_eq!(metrics.krpc_errors, 1);
    assert_eq!(metrics.timeouts, 0);
    assert!(metrics.frontier_exhausted);
    assert!(
        elapsed < Duration::from_millis(500),
        "waited {elapsed:?} on a node that already refused"
    );
}

/// A datagram typed as a KRPC error, with this `t`, carrying `e` as given (or none).
fn error_with_payload(txid: &[u8], e: Option<Bencode>) -> Vec<u8> {
    let mut top: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    top.insert(b"t".to_vec(), Bencode::Bytes(txid.to_vec()));
    top.insert(b"y".to_vec(), Bencode::Bytes(b"e".to_vec()));
    if let Some(e) = e {
        top.insert(b"e".to_vec(), e);
    }
    Bencode::Dict(top).encode()
}

#[test]
fn krpc_error_txid_requires_a_code_and_message_payload() {
    assert_eq!(
        krpc_error_txid(&error_response(b"ab")),
        Some(b"ab".to_vec())
    );
    let invalid = [
        None,
        Some(Bencode::Bytes(b"err".to_vec())),
        Some(Bencode::List(vec![])),
        Some(Bencode::List(vec![Bencode::Int(201)])),
        Some(Bencode::List(vec![
            Bencode::Bytes(b"201".to_vec()),
            Bencode::Bytes(b"err".to_vec()),
        ])),
        Some(Bencode::List(vec![
            Bencode::Int(201),
            Bencode::Bytes(b"err".to_vec()),
            Bencode::Int(1),
        ])),
    ];
    for e in invalid {
        let label = format!("{e:?}");
        assert_eq!(
            krpc_error_txid(&error_with_payload(b"ab", e)),
            None,
            "{label}"
        );
    }
}

#[tokio::test]
async fn correlated_error_without_a_valid_payload_does_not_close_the_query() {
    // Errors echoing the right transaction but with a missing or invalid `e` are
    // malformed, so they must leave the query open for the genuine reply that follows.
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&server);
    let peer: SocketAddrV4 = "10.0.0.7:7777".parse().unwrap();
    let handle = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let (n, caller) = server.recv_from(&mut buf).await.unwrap();
        let txid = buf_txid(&buf[..n]);
        for e in [None, Some(Bencode::Bytes(b"err".to_vec()))] {
            server
                .send_to(&error_with_payload(&txid, e), caller)
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        server
            .send_to(&response_with(&txid, &[peer], &[]), caller)
            .await
            .unwrap();
        std::future::pending::<()>().await
    });
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut found = false;
    let metrics = dht_walk_from_seeds(
        &[9u8; 20],
        Duration::from_secs(5),
        &client,
        vec![seed],
        |_src, resp| {
            found |= resp.peers.contains(&peer);
            found
        },
    )
    .await;
    handle.abort();
    assert!(found, "malformed error closed the query: {metrics:?}");
    assert_eq!(metrics.malformed_responses, 2);
    assert_eq!(metrics.krpc_errors, 0);
    assert_eq!(metrics.valid_responses, 1);
}

#[tokio::test]
async fn uncorrelated_krpc_error_does_not_close_the_query() {
    // A KRPC error with the wrong transaction id may be spoofed; it must not close the
    // query, so a genuine reply that follows is still accepted.
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&server);
    let peer: SocketAddrV4 = "10.0.0.6:6666".parse().unwrap();
    let handle = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let (n, caller) = server.recv_from(&mut buf).await.unwrap();
        let txid = buf_txid(&buf[..n]);
        let mut wrong = txid.clone();
        wrong.push(0xff);
        server
            .send_to(&error_response(&wrong), caller)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        server
            .send_to(&response_with(&txid, &[peer], &[]), caller)
            .await
            .unwrap();
        std::future::pending::<()>().await
    });
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut found = false;
    let metrics = dht_walk_from_seeds(
        &[9u8; 20],
        Duration::from_secs(5),
        &client,
        vec![seed],
        |_src, resp| {
            found |= resp.peers.contains(&peer);
            found
        },
    )
    .await;
    handle.abort();
    assert!(found, "spoofable error closed the query: {metrics:?}");
    assert_eq!(metrics.krpc_errors, 1);
    assert_eq!(metrics.valid_responses, 1);
}

#[tokio::test]
async fn walk_metrics_count_an_uncorrelated_response() {
    // Correct source, wrong transaction id: the datagram arrives (so it is not a timeout)
    // but fails correlation, so it contributes no peers and is bucketed as uncorrelated.
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&server);
    let handle = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let (n, peer) = server.recv_from(&mut buf).await.unwrap();
        let mut wrong = buf_txid(&buf[..n]);
        wrong.push(0xff);
        let resp = response_with(&wrong, &["10.0.0.1:1111".parse().unwrap()], &[]);
        server.send_to(&resp, peer).await.unwrap();
    });

    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let metrics = dht_walk_from_seeds(
        &[9u8; 20],
        Duration::from_secs(5),
        &client,
        vec![seed],
        |_src, _resp| false,
    )
    .await;

    assert_eq!(metrics.valid_responses, 0);
    assert_eq!(metrics.peers_discovered, 0);
    assert_eq!(metrics.uncorrelated_responses, 1);
    assert_eq!(metrics.timeouts, 0);
    handle.await.unwrap();
}

// --- Bootstrap dead-end recovery (#494) ---

/// The KRPC method name (`q`) of a query datagram.
fn query_method(buf: &[u8]) -> Vec<u8> {
    Bencode::parse(buf)
        .ok()
        .and_then(|v| v.get(b"q").and_then(Bencode::as_bytes).map(<[u8]>::to_vec))
        .unwrap_or_default()
}

#[test]
fn find_node_query_roundtrips() {
    let q = build_find_node(&[1u8; 20], &[2u8; 20], b"ab");
    let v = Bencode::parse(&q).unwrap();
    assert_eq!(
        v.get(b"y").and_then(Bencode::as_bytes),
        Some(b"q".as_slice())
    );
    assert_eq!(query_method(&q), b"find_node");
    assert_eq!(
        v.get(b"t").and_then(Bencode::as_bytes),
        Some(b"ab".as_slice())
    );
    assert_eq!(
        v.get(b"v").and_then(Bencode::as_bytes),
        Some(CLIENT_VERSION)
    );
    let a = v.get(b"a").unwrap();
    assert_eq!(
        a.get(b"id").and_then(Bencode::as_bytes),
        Some([1u8; 20].as_slice())
    );
    assert_eq!(
        a.get(b"target").and_then(Bencode::as_bytes),
        Some([2u8; 20].as_slice())
    );
    assert!(a.get(b"info_hash").is_none());
}

#[tokio::test]
async fn bootstrap_resolution_keeps_distinct_ipv4_addresses_up_to_the_cap() {
    let resolver = Resolver::controlled(|_| {
        Ok(vec![
            "[::1]:6881".parse().unwrap(),
            "10.0.0.1:6881".parse().unwrap(),
            "10.0.0.1:6881".parse().unwrap(),
            "10.0.0.2:6881".parse().unwrap(),
            "10.0.0.3:6881".parse().unwrap(),
        ])
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    let addrs = resolve_bootstrap("router.invalid:6881".into(), resolver.clone(), deadline).await;
    resolver.finish_controlled().await;
    let expected: Vec<SocketAddrV4> = vec![
        "10.0.0.1:6881".parse().unwrap(),
        "10.0.0.2:6881".parse().unwrap(),
    ];
    assert_eq!(addrs, expected);
}

#[tokio::test]
async fn every_address_behind_a_bootstrap_host_is_seeded() {
    // A router behind two addresses: the first drops every query, the second answers.
    // Asking only the first address would lose the router outright.
    let dead = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let live = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addrs = vec![
        SocketAddr::V4(v4_addr(&dead)),
        SocketAddr::V4(v4_addr(&live)),
    ];
    let peer: SocketAddrV4 = "1.2.3.4:9999".parse().unwrap();
    let server = answer_once(live, move |txid| response_with(txid, &[peer], &[]));
    let resolver = Resolver::controlled(move |_| Ok(addrs.clone()));
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut found = false;
    let metrics = dht_walk_with_bootstraps(
        &[0; 20],
        Duration::from_secs(2),
        &socket,
        &["router.invalid:1"],
        resolver.clone(),
        None,
        |_, response| {
            found |= response.peers.contains(&peer);
            found
        },
    )
    .await;
    server.abort();
    resolver.finish_controlled().await;
    drop(dead);
    assert!(
        found,
        "second address behind the bootstrap host was never asked"
    );
    assert_eq!(metrics.bootstrap_seeded, 2);
    assert_eq!(metrics.recovery_queries, 0);
}

/// The KRPC methods a [`scripted_router`] was asked, in arrival order.
type AskedLog = std::sync::Arc<std::sync::Mutex<Vec<Vec<u8>>>>;

/// A bootstrap router fixture: answers each query it receives with `reply(n, method, txid)`
/// (`n` counts queries from zero), or stays silent when that returns `None`. Records the
/// methods it was asked.
fn scripted_router(
    server: UdpSocket,
    reply: impl Fn(usize, &[u8], &[u8]) -> Option<Vec<u8>> + Send + 'static,
) -> (tokio::task::JoinHandle<()>, AskedLog) {
    let asked = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = asked.clone();
    let handle = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        for n in 0.. {
            let Ok((len, caller)) = server.recv_from(&mut buf).await else {
                return;
            };
            let method = query_method(&buf[..len]);
            log.lock().unwrap().push(method.clone());
            if let Some(resp) = reply(n, &method, &buf_txid(&buf[..len])) {
                let _ = server.send_to(&resp, caller).await;
            }
        }
    });
    (handle, asked)
}

#[tokio::test]
async fn dead_end_walk_recovers_by_widening_at_an_answering_router() {
    // The failure from #494: the router answers, but its only referral is silent, so the
    // frontier runs dry after one hop. The recovery `find_node` gets a fresh referral
    // that does hold peers.
    let target = [0u8; 20];
    let sockets = bind_loopback(3).await;
    let addrs: Vec<SocketAddrV4> = sockets.iter().map(v4_addr).collect();
    let (router, silent_referral, good_referral) = (addrs[0], addrs[1], addrs[2]);
    let mut sockets = sockets.into_iter();
    let router_sock = sockets.next().unwrap();
    let silent_sock = sockets.next().unwrap();
    let good_sock = sockets.next().unwrap();
    let peer: SocketAddrV4 = "10.0.0.7:7777".parse().unwrap();
    let (router_task, asked) = scripted_router(router_sock, move |_, method, txid| {
        let referral = if method == b"find_node" {
            ([0x60; 20], good_referral)
        } else {
            ([0x40; 20], silent_referral)
        };
        Some(response_with(txid, &[], &[referral]))
    });
    let good_task = answer_once(good_sock, move |txid| response_with(txid, &[peer], &[]));

    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let start = Instant::now();
    let mut found = false;
    let metrics = dht_walk_from_bootstrap_seeds(
        &target,
        Duration::from_secs(10),
        &client,
        vec![router],
        None,
        |_, response| {
            found |= response.peers.contains(&peer);
            found
        },
    )
    .await;
    let elapsed = start.elapsed();
    router_task.abort();
    good_task.abort();
    drop(silent_sock);
    assert!(
        found,
        "recovery round did not rescue the dead-end walk: {metrics:?}"
    );
    assert_eq!(
        *asked.lock().unwrap(),
        vec![b"get_peers".to_vec(), b"find_node".to_vec()]
    );
    assert_eq!(metrics.recovery_queries, 1);
    assert_eq!(metrics.recovery_peers, 1);
    assert_eq!(metrics.nodes_queried, 4);
    assert!(!metrics.frontier_exhausted);
    // One slot timeout for the silent referral, then network speed.
    assert!(
        elapsed < SLOT_TIMEOUT + Duration::from_millis(500),
        "took {elapsed:?}"
    );
}

#[tokio::test]
async fn silent_router_is_asked_once_more_with_a_fresh_transaction() {
    // A router that dropped the first query (loss, rate limiting) gets one fresh
    // `get_peers` and answers it.
    let router_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let router = v4_addr(&router_sock);
    let peer: SocketAddrV4 = "10.0.0.8:8888".parse().unwrap();
    let txids = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = txids.clone();
    let (router_task, asked) = scripted_router(router_sock, move |n, _, txid| {
        seen.lock().unwrap().push(txid.to_vec());
        (n == 1).then(|| response_with(txid, &[peer], &[]))
    });
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut found = false;
    let metrics = dht_walk_from_bootstrap_seeds(
        &[0; 20],
        Duration::from_secs(10),
        &client,
        vec![router],
        None,
        |_, response| {
            found |= response.peers.contains(&peer);
            found
        },
    )
    .await;
    router_task.abort();
    assert!(
        found,
        "re-asked router's answer was not accepted: {metrics:?}"
    );
    assert_eq!(
        *asked.lock().unwrap(),
        vec![b"get_peers".to_vec(), b"get_peers".to_vec()]
    );
    let txids = txids.lock().unwrap();
    assert_ne!(
        txids[0], txids[1],
        "re-query reused the first transaction id"
    );
    assert_eq!(metrics.recovery_queries, 1);
    assert_eq!(metrics.timeouts, 1);
}

#[tokio::test]
async fn recovery_runs_once_and_a_truly_dead_walk_still_ends() {
    // Every router and referral silent: one recovery query per bootstrap, then the walk
    // ends exhausted well inside its budget instead of retrying forever.
    let sockets = bind_loopback(2).await;
    let seeds: Vec<SocketAddrV4> = sockets.iter().map(v4_addr).collect();
    let mut tasks = Vec::new();
    let mut logs = Vec::new();
    for sock in sockets {
        let (task, asked) = scripted_router(sock, |_, _, _| None);
        tasks.push(task);
        logs.push(asked);
    }
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let start = Instant::now();
    let metrics = dht_walk_from_bootstrap_seeds(
        &[0; 20],
        Duration::from_secs(10),
        &client,
        seeds,
        None,
        |_, _| false,
    )
    .await;
    let elapsed = start.elapsed();
    for task in tasks {
        task.abort();
    }
    for asked in logs {
        assert_eq!(
            asked.lock().unwrap().len(),
            2,
            "each router is asked exactly twice"
        );
    }
    assert_eq!(metrics.recovery_queries, 2);
    assert_eq!(metrics.nodes_queried, 4);
    assert_eq!(metrics.timeouts, 4);
    assert!(metrics.frontier_exhausted);
    assert!(
        elapsed < 2 * SLOT_TIMEOUT + Duration::from_millis(500),
        "took {elapsed:?}"
    );
}

#[tokio::test]
async fn spoofed_traffic_cannot_mark_a_router_answered_or_add_queries() {
    // A spoofer floods the client with well-formed responses naming the router's txid
    // space and a referral of its own. None correlates, so the router still counts as
    // unanswered (re-asked with `get_peers`, not widened), and the spoofed referral is
    // never queried.
    let router_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let router = v4_addr(&router_sock);
    let lure = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let lure_addr = v4_addr(&lure);
    let lure_log = scripted_router(lure, |_, _, _| None);
    let (router_task, asked) = scripted_router(router_sock, |_, _, _| None);
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client_addr = v4_addr(&client);
    let spoofer = tokio::spawn(async move {
        let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        for i in 0u16..64 {
            let resp = response_with(&i.to_be_bytes(), &[], &[([0x11; 20], lure_addr)]);
            let _ = sock.send_to(&resp, client_addr).await;
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    });
    let metrics = dht_walk_from_bootstrap_seeds(
        &[0; 20],
        Duration::from_secs(10),
        &client,
        vec![router],
        None,
        |_, _| false,
    )
    .await;
    spoofer.abort();
    router_task.abort();
    lure_log.0.abort();
    assert_eq!(
        *asked.lock().unwrap(),
        vec![b"get_peers".to_vec(), b"get_peers".to_vec()]
    );
    assert!(
        lure_log.1.lock().unwrap().is_empty(),
        "spoofed referral was queried"
    );
    assert_eq!(metrics.valid_responses, 0);
    assert_eq!(metrics.nodes_queried, 2);
    assert_eq!(metrics.recovery_queries, 1);
    assert!(metrics.uncorrelated_responses > 0);
}

#[tokio::test]
async fn walk_that_runs_dry_holding_peers_skips_the_recovery_round() {
    // A sparse swarm: the router hands over one peer (below the target) and nothing
    // else. The walk already has a result, so it ends at once instead of asking again.
    let router_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let router = v4_addr(&router_sock);
    let peer: SocketAddrV4 = "10.0.0.6:6666".parse().unwrap();
    let (router_task, asked) = scripted_router(router_sock, move |_, _, txid| {
        Some(response_with(txid, &[peer], &[]))
    });
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let start = Instant::now();
    let metrics = dht_walk_from_bootstrap_seeds(
        &[0; 20],
        Duration::from_secs(10),
        &client,
        vec![router],
        None,
        |_, _| false,
    )
    .await;
    let elapsed = start.elapsed();
    router_task.abort();
    assert_eq!(asked.lock().unwrap().len(), 1);
    assert_eq!(metrics.peers_discovered, 1);
    assert_eq!(metrics.recovery_queries, 0);
    assert!(metrics.frontier_exhausted);
    assert!(elapsed < Duration::from_millis(300), "took {elapsed:?}");
}

#[tokio::test]
async fn only_usable_peers_reach_the_caller_and_suppress_the_recovery_round() {
    let global: SocketAddrV4 = "1.2.3.4:8621".parse().unwrap();
    let non_global: Vec<SocketAddrV4> = ["127.0.0.1:43210", "192.168.1.1:80", "100.64.0.1:8621"]
        .map(|peer| peer.parse().unwrap())
        .to_vec();
    for (usable, rounds) in [(vec![], 1), (vec![global], 0)] {
        let router_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let router = v4_addr(&router_sock);
        let peers = [non_global.clone(), usable.clone()].concat();
        let (router_task, _asked) = scripted_router(router_sock, move |_, _, txid| {
            Some(response_with(txid, &peers, &[]))
        });
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut collected = BTreeSet::new();
        let metrics = dht_walk_owned(
            &[0; 20],
            Instant::now() + Duration::from_secs(2),
            &client,
            BTreeMap::from([([0xff; 20], router)]),
            vec![BootstrapNode {
                addr: router,
                answered: false,
            }],
            tokio::task::JoinSet::new(),
            None,
            MAX_QUERIES,
            LookupQuery::GetPeers,
            true,
            |_, resp| collect_response_peers(resp, &mut collected, 8, &mut |_| true),
        )
        .await;
        router_task.abort();
        assert_eq!(collected.into_iter().collect::<Vec<_>>(), usable);
        assert_eq!(metrics.recovery_queries, rounds, "{metrics:?}");
    }
}

/// A reply carrying a BEP-44 item (`r.v`) and neither peers nor nodes.
fn item_only_response(txid: &[u8]) -> Vec<u8> {
    let mut r: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    r.insert(b"id".to_vec(), Bencode::Bytes(vec![7; 20]));
    r.insert(b"v".to_vec(), Bencode::Int(1));
    let mut top: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    top.insert(b"r".to_vec(), Bencode::Dict(r));
    top.insert(b"t".to_vec(), Bencode::Bytes(txid.to_vec()));
    top.insert(b"y".to_vec(), Bencode::Bytes(b"r".to_vec()));
    Bencode::Dict(top).encode()
}

#[tokio::test]
async fn only_accepted_progress_suppresses_the_recovery_round() {
    // The router answers everything with an `r.v` item and nothing else. A `get_peers`
    // walk holds no peers and an item walk whose callback refuses the item holds nothing,
    // so both still run the recovery round, as `get_peers` does on main. Only an item walk
    // that accepted the item has progress and skips it.
    for (lookup, accept, rounds) in [
        (LookupQuery::GetPeers, false, 1),
        (LookupQuery::GetItem { seq: None }, false, 1),
        (LookupQuery::GetItem { seq: None }, true, 0),
    ] {
        let router_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let router = v4_addr(&router_sock);
        let (router_task, _asked) =
            scripted_router(router_sock, |_, _, txid| Some(item_only_response(txid)));
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let metrics = dht_walk_owned(
            &[0; 20],
            Instant::now() + Duration::from_secs(2),
            &client,
            BTreeMap::from([([0xff; 20], router)]),
            vec![BootstrapNode {
                addr: router,
                answered: false,
            }],
            tokio::task::JoinSet::new(),
            None,
            MAX_QUERIES,
            lookup,
            false,
            |_, resp| WalkStep {
                stop: false,
                accepted: accept && resp.item.is_some(),
            },
        )
        .await;
        router_task.abort();
        assert!(metrics.items_discovered > 0, "{lookup:?}: {metrics:?}");
        assert_eq!(
            metrics.recovery_queries, rounds,
            "{lookup:?} accept={accept}: {metrics:?}"
        );
    }
}

#[tokio::test]
async fn walk_that_reaches_its_deadline_sends_no_recovery_round() {
    // The silent router's slot outlives the budget, so the walk ends on its deadline and
    // never runs dry inside it: nothing more may be sent.
    let router_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let router = v4_addr(&router_sock);
    let (router_task, asked) = scripted_router(router_sock, |_, _, _| None);
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let metrics = dht_walk_from_bootstrap_seeds(
        &[0; 20],
        SLOT_TIMEOUT - Duration::from_millis(500),
        &client,
        vec![router],
        None,
        |_, _| false,
    )
    .await;
    router_task.abort();
    assert_eq!(asked.lock().unwrap().len(), 1);
    assert_eq!(metrics.recovery_queries, 0);
    assert!(!metrics.frontier_exhausted);
}

// --- Recovery seeds from recently answering nodes (#522) ---

fn addr(last: u8) -> SocketAddrV4 {
    SocketAddrV4::new(Ipv4Addr::new(10, 0, 1, last), 6881)
}

#[test]
fn node_cache_keeps_newest_first_without_duplicates_up_to_the_cap() {
    let cache = NodeCache::new();
    let now = Instant::now();
    cache.record(&[addr(1), addr(2)], now);
    cache.record(&[addr(3), addr(1)], now);
    assert_eq!(
        cache.fresh(now, usize::MAX, |_| false),
        vec![addr(3), addr(1), addr(2)]
    );
    let many: Vec<SocketAddrV4> = (0..=NODE_CACHE_CAP as u8 + 4).map(addr).collect();
    cache.record(&many, now);
    let kept = cache.fresh(now, usize::MAX, |_| false);
    assert_eq!(kept.len(), NODE_CACHE_CAP);
    assert_eq!(kept[0], addr(0));
    assert_eq!(
        cache.fresh(now, 2, |a| *a == addr(0)),
        vec![addr(1), addr(2)]
    );
}

#[test]
fn node_cache_drops_entries_older_than_the_max_age() {
    let cache = NodeCache::new();
    let then = Instant::now();
    cache.record(&[addr(1)], then);
    cache.record(&[addr(2)], then + Duration::from_secs(60));
    let later = then + NODE_CACHE_MAX_AGE + Duration::from_secs(1);
    assert_eq!(cache.fresh(later, usize::MAX, |_| false), vec![addr(2)]);
    assert_eq!(cache.nodes.lock().unwrap().len(), 1, "expired entry kept");
}

#[test]
fn cached_age_counts_from_the_reply_not_the_end_of_the_walk() {
    // A node that answered at the start of a 20 s walk expires 15 minutes after that
    // reply, not 15 minutes after the walk ended.
    let start = Instant::now();
    let mut answered = Answered::default();
    answered.note(addr(1), true, start);
    answered.note(addr(2), false, start + Duration::from_secs(20));
    let cache = NodeCache::new();
    cache.record_answered(&answered.into_preferred_first(|_| false));
    let check = start + NODE_CACHE_MAX_AGE + Duration::from_secs(10);
    assert_eq!(cache.fresh(check, usize::MAX, |_| false), vec![addr(2)]);
    // A reply recorded at once is still eligible.
    let cache = NodeCache::new();
    cache.record_answered(&[(addr(3), start)]);
    assert_eq!(cache.fresh(start, usize::MAX, |_| false), vec![addr(3)]);
}

#[test]
fn an_older_reply_never_replaces_a_newer_one_in_the_cache() {
    let start = Instant::now();
    let cache = NodeCache::new();
    cache.record_answered(&[(addr(1), start + Duration::from_secs(10))]);
    cache.record_answered(&[(addr(1), start)]);
    let check = start + NODE_CACHE_MAX_AGE + Duration::from_secs(5);
    assert_eq!(cache.fresh(check, usize::MAX, |_| false), vec![addr(1)]);
}

#[test]
fn an_older_reply_does_not_move_a_node_ahead_of_newer_ones() {
    // A at t=10, then B at t=20, then a late report of A from t=0: B stays first, so a
    // recovery round with one free slot asks B.
    let start = Instant::now();
    let cache = NodeCache::new();
    cache.record_answered(&[(addr(1), start + Duration::from_secs(10))]);
    cache.record_answered(&[(addr(2), start + Duration::from_secs(20))]);
    cache.record_answered(&[(addr(1), start)]);
    let now = start + Duration::from_secs(30);
    assert_eq!(cache.fresh(now, 1, |_| false), vec![addr(2)]);
    // A newer reply still promotes it.
    cache.record_answered(&[(addr(1), start + Duration::from_secs(25))]);
    assert_eq!(cache.fresh(now, 1, |_| false), vec![addr(1)]);
}

#[test]
fn cache_order_follows_reply_time_not_which_walk_finished_first() {
    // B replied at t=20 in a walk that finished first; A replied at t=10 in a walk that
    // finished later. With one free slot, recovery must ask B.
    let start = Instant::now();
    let cache = NodeCache::new();
    cache.record_answered(&[(addr(2), start + Duration::from_secs(20))]);
    cache.record_answered(&[(addr(1), start + Duration::from_secs(10))]);
    let now = start + Duration::from_secs(30);
    assert_eq!(cache.fresh(now, 1, |_| false), vec![addr(2)]);
    assert_eq!(
        cache.fresh(now, usize::MAX, |_| false),
        vec![addr(2), addr(1)]
    );
}

#[test]
fn router_that_answered_before_its_lookup_finished_counts_as_answered() {
    let early = addr(1);
    let mut responded = HashSet::new();
    responded.insert(early);
    let mut frontier = BTreeMap::new();
    let mut bootstraps = Vec::new();
    let mut metrics = DhtWalkMetrics::default();
    add_bootstrap(
        Ok((0, vec![early, addr(2)])),
        &mut frontier,
        &mut bootstraps,
        &responded,
        &mut metrics,
    );
    let answered: Vec<bool> = bootstraps.iter().map(|node| node.answered).collect();
    assert_eq!(answered, vec![true, false]);
    assert_eq!(
        recovery_targets(&bootstraps, Vec::new())[0],
        (early, RecoveryQuery::FindNode)
    );
}

#[test]
fn a_filtered_router_does_not_cost_a_responder_its_cache_place() {
    // A router noted first, then eight real responders: once the router is filtered
    // out, all eight responders still fit the per-walk limit.
    let router = addr(200);
    let mut answered = Answered::default();
    answered.note(router, true, Instant::now());
    for i in 0..NODE_CACHE_PER_WALK as u8 {
        answered.note(addr(i), true, Instant::now());
    }
    let out = answered.into_preferred_first(|a| *a == router);
    let expected: Vec<SocketAddrV4> = (0..NODE_CACHE_PER_WALK as u8).map(addr).collect();
    assert_eq!(out.iter().map(|(a, _)| *a).collect::<Vec<_>>(), expected);
}

#[test]
fn answered_prefers_nodes_that_returned_peers_and_is_bounded() {
    let mut answered = Answered::default();
    for i in 0..20 {
        answered.note(addr(i), i % 2 == 1, Instant::now());
    }
    answered.note(addr(1), true, Instant::now());
    let out = answered.into_preferred_first(|_| false);
    assert_eq!(out.len(), NODE_CACHE_PER_WALK);
    assert!(
        out.iter().all(|(a, _)| a.ip().octets()[3] % 2 == 1),
        "{out:?}"
    );
}

#[test]
fn recovery_targets_keep_every_router_and_fill_only_free_slots_from_the_cache() {
    let routers: Vec<BootstrapNode> = (0..5)
        .map(|i| BootstrapNode {
            addr: addr(100 + i),
            answered: i == 3,
        })
        .collect();
    let cached: Vec<SocketAddrV4> = (0..8).map(addr).collect();
    // Five routers, as a real walk seeds: all five keep their #494 query and order, and
    // the cache gets the three free slots, newest first.
    let targets = recovery_targets(&routers, cached.clone());
    let expected: Vec<(SocketAddrV4, RecoveryQuery)> = routers
        .iter()
        .map(|node| {
            let query = if node.answered {
                RecoveryQuery::FindNode
            } else {
                RecoveryQuery::GetPeers
            };
            (node.addr, query)
        })
        .chain(cached[..3].iter().map(|a| (*a, RecoveryQuery::GetPeers)))
        .collect();
    assert_eq!(targets, expected);
    // Routers fill every slot: the cache gets none, so silent routers are never cut.
    let full: Vec<BootstrapNode> = (0..MAX_ACTIVE as u8)
        .map(|i| BootstrapNode {
            addr: addr(100 + i),
            answered: false,
        })
        .collect();
    let targets = recovery_targets(&full, cached.clone());
    assert_eq!(targets.len(), MAX_ACTIVE);
    assert!(targets.iter().all(|(a, _)| !cached.contains(a)));
    // No routers resolved: the cache alone, still capped.
    assert_eq!(recovery_targets(&[], cached.clone()).len(), MAX_ACTIVE);
    // No cache: identical to the #494 round.
    assert_eq!(recovery_targets(&routers, Vec::new()).len(), 5);
}

#[tokio::test]
async fn silent_routers_recover_through_a_remembered_node() {
    // Routers that stay silent even when asked again, but a node that answered an
    // earlier walk is still up and points at the swarm.
    let router_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let router = v4_addr(&router_sock);
    let (router_task, router_asked) = scripted_router(router_sock, |_, _, _| None);
    let remembered_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let remembered = v4_addr(&remembered_sock);
    let peer: SocketAddrV4 = "10.0.0.5:5555".parse().unwrap();
    let (remembered_task, remembered_asked) =
        scripted_router(remembered_sock, move |_, _, txid| {
            Some(response_with(txid, &[peer], &[]))
        });
    let cache = NodeCache::new();
    cache.record(&[remembered], Instant::now());
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let start = Instant::now();
    let mut found = false;
    let metrics = dht_walk_from_bootstrap_seeds(
        &[0; 20],
        Duration::from_secs(10),
        &client,
        vec![router],
        Some(&cache),
        |_, response| {
            found |= response.peers.contains(&peer);
            found
        },
    )
    .await;
    let elapsed = start.elapsed();
    router_task.abort();
    remembered_task.abort();
    assert!(
        found,
        "remembered node did not rescue the walk: {metrics:?}"
    );
    assert_eq!(router_asked.lock().unwrap().len(), 2);
    assert_eq!(
        *remembered_asked.lock().unwrap(),
        vec![b"get_peers".to_vec()]
    );
    assert_eq!(metrics.recovery_queries, 2);
    assert_eq!(metrics.recovery_peers, 1);
    assert!(
        elapsed < SLOT_TIMEOUT + Duration::from_millis(500),
        "took {elapsed:?}"
    );
}

#[tokio::test]
async fn unresolvable_routers_recover_through_a_remembered_node() {
    // Every bootstrap hostname fails to resolve, so the walk starts with nothing to ask.
    // Before #522 it ended at once with no peers.
    let remembered_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let remembered = v4_addr(&remembered_sock);
    let peer: SocketAddrV4 = "1.2.3.4:4444".parse().unwrap();
    let server = answer_once(remembered_sock, move |txid| {
        response_with(txid, &[peer], &[])
    });
    let cache = NodeCache::new();
    cache.record(&[remembered], Instant::now());
    let resolver = Resolver::controlled(|_| {
        Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "no such host",
        ))
    });
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut found = false;
    let metrics = dht_walk_with_bootstraps(
        &[0; 20],
        Duration::from_secs(2),
        &client,
        &["router.invalid:1"],
        resolver.clone(),
        Some(&cache),
        |_, response| {
            found |= response.peers.contains(&peer);
            found
        },
    )
    .await;
    server.abort();
    resolver.finish_controlled().await;
    assert!(found, "walk with no routers ignored the cache: {metrics:?}");
    assert_eq!(metrics.bootstrap_seeded, 0);
    assert_eq!(metrics.recovery_queries, 1);
}

#[tokio::test]
async fn router_resolved_after_answering_as_a_referral_is_not_cached() {
    // Router A refers B; B answers before B's own lookup finishes, then resolves as a
    // router. Neither router may take a cache slot.
    use std::sync::{Arc, Condvar, Mutex};
    let sockets = bind_loopback(2).await;
    let addrs: Vec<SocketAddrV4> = sockets.iter().map(v4_addr).collect();
    let (router_a, router_b) = (addrs[0], addrs[1]);
    let mut sockets = sockets.into_iter();
    let peer: SocketAddrV4 = "10.0.0.2:2222".parse().unwrap();
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let resolver = Resolver::controlled({
        let gate = gate.clone();
        move |host| {
            if host.starts_with("late.") {
                let mut released = gate.0.lock().unwrap();
                while !*released {
                    released = gate.1.wait(released).unwrap();
                }
                Ok(vec![SocketAddr::V4(router_b)])
            } else {
                Ok(vec![SocketAddr::V4(router_a)])
            }
        }
    });
    let (a_task, _) = scripted_router(sockets.next().unwrap(), move |_, _, txid| {
        Some(response_with(txid, &[], &[([0x20; 20], router_b)]))
    });
    let b_task = answer_once(sockets.next().unwrap(), move |txid| {
        response_with(txid, &[peer], &[])
    });
    let release = gate.clone();
    let cache = NodeCache::new();
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let metrics = dht_query_walk_with_bootstraps(
        LookupQuery::GetPeers,
        &[0; 20],
        Duration::from_secs(3),
        &client,
        &["first.invalid:1", "late.invalid:1"],
        resolver.clone(),
        Some(&cache),
        false, // both routers are on loopback
        |_, response| {
            // B's reply has been accepted while B is still unresolved: only now let
            // its lookup finish.
            if response.peers.contains(&peer) {
                *release.0.lock().unwrap() = true;
                release.1.notify_all();
            }
            false
        },
    )
    .await;
    *gate.0.lock().unwrap() = true;
    gate.1.notify_all();
    a_task.abort();
    b_task.abort();
    resolver.finish_controlled().await;
    assert_eq!(metrics.peers_discovered, 1, "{metrics:?}");
    assert_eq!(metrics.bootstrap_seeded, 2, "B never resolved: {metrics:?}");
    assert!(
        cache
            .fresh(Instant::now(), usize::MAX, |_| false)
            .is_empty(),
        "a router took a cache slot"
    );
}

#[tokio::test]
async fn healthy_walk_never_asks_the_cache_but_teaches_it() {
    // The router hands over a referral that returns peers. The remembered node must not
    // be asked, and the referral that answered is remembered for later walks.
    let sockets = bind_loopback(3).await;
    let addrs: Vec<SocketAddrV4> = sockets.iter().map(v4_addr).collect();
    let (router, referral, remembered) = (addrs[0], addrs[1], addrs[2]);
    let mut sockets = sockets.into_iter();
    let peer: SocketAddrV4 = "10.0.0.3:3333".parse().unwrap();
    let (router_task, _) = scripted_router(sockets.next().unwrap(), move |_, _, txid| {
        Some(response_with(txid, &[], &[([0x20; 20], referral)]))
    });
    let (referral_task, _) = scripted_router(sockets.next().unwrap(), move |_, _, txid| {
        Some(response_with(txid, &[peer], &[]))
    });
    let (remembered_task, remembered_asked) =
        scripted_router(sockets.next().unwrap(), |_, _, _| None);
    let cache = NodeCache::new();
    cache.record(&[remembered], Instant::now());
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let metrics = dht_walk_from_bootstrap_seeds(
        &[0; 20],
        Duration::from_secs(5),
        &client,
        vec![router],
        Some(&cache),
        |_, response| response.peers.contains(&peer),
    )
    .await;
    router_task.abort();
    referral_task.abort();
    remembered_task.abort();
    assert_eq!(metrics.peers_discovered, 1);
    assert_eq!(metrics.recovery_queries, 0);
    assert!(remembered_asked.lock().unwrap().is_empty());
    assert_eq!(
        cache.fresh(Instant::now(), usize::MAX, |_| false),
        vec![referral, remembered],
        "the router is not cached, the answering referral is, newest first"
    );
}

#[tokio::test]
async fn spoofed_replies_never_enter_the_cache() {
    // A flood of well-formed but uncorrelated responses during a dead walk leaves the
    // cache empty: only a reply to a query we sent can add a node.
    let router_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let router = v4_addr(&router_sock);
    let (router_task, _) = scripted_router(router_sock, |_, _, _| None);
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client_addr = v4_addr(&client);
    let spoofer = tokio::spawn(async move {
        let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        for i in 0u16..64 {
            let resp = response_with(&i.to_be_bytes(), &[addr(9)], &[]);
            let _ = sock.send_to(&resp, client_addr).await;
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    });
    let cache = NodeCache::new();
    let metrics = dht_walk_from_bootstrap_seeds(
        &[0; 20],
        Duration::from_secs(10),
        &client,
        vec![router],
        Some(&cache),
        |_, _| false,
    )
    .await;
    spoofer.abort();
    router_task.abort();
    assert!(metrics.uncorrelated_responses > 0);
    assert_eq!(metrics.valid_responses, 0);
    assert!(cache
        .fresh(Instant::now(), usize::MAX, |_| false)
        .is_empty());
}

#[tokio::test]
async fn remembered_node_already_asked_this_walk_is_not_asked_again() {
    // The router's referral is also in the cache. It answered without peers, so asking it
    // the same question in the recovery round would only repeat that answer.
    let sockets = bind_loopback(2).await;
    let addrs: Vec<SocketAddrV4> = sockets.iter().map(v4_addr).collect();
    let (router, referral) = (addrs[0], addrs[1]);
    let mut sockets = sockets.into_iter();
    let (router_task, _) = scripted_router(sockets.next().unwrap(), move |n, _, txid| {
        (n == 0).then(|| response_with(txid, &[], &[([0x20; 20], referral)]))
    });
    let (referral_task, referral_asked) = scripted_router(sockets.next().unwrap(), |_, _, txid| {
        Some(response_with(txid, &[], &[]))
    });
    let cache = NodeCache::new();
    cache.record(&[referral], Instant::now());
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let metrics = dht_walk_from_bootstrap_seeds(
        &[0; 20],
        Duration::from_secs(10),
        &client,
        vec![router],
        Some(&cache),
        |_, _| false,
    )
    .await;
    router_task.abort();
    referral_task.abort();
    assert_eq!(referral_asked.lock().unwrap().len(), 1);
    assert_eq!(
        metrics.recovery_queries, 1,
        "only the router is asked again"
    );
    assert!(metrics.frontier_exhausted);
}

// Live DHT lookup against a real infohash:
//   ACE_INFOHASH=50e935...2d6e47 cargo test -p acestream-swarm dht_live -- --ignored --nocapture
#[tokio::test]
#[ignore]
async fn dht_live_finds_peers() {
    let hex = std::env::var("ACE_INFOHASH").expect("set ACE_INFOHASH=40hex");
    let mut ih = [0u8; 20];
    for i in 0..20 {
        ih[i] = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap();
    }
    let peers = dht_get_peers(&ih, std::time::Duration::from_secs(20)).await;
    println!("DHT found {} peer(s):", peers.len());
    for p in &peers {
        println!("  {p}");
    }
    assert!(!peers.is_empty(), "DHT returned no peers");
}

// Live check of the recovery seeds (#522): a warm-up walk with the real routers fills a
// cache, then a second walk toward another infohash runs with the routers replaced by
// five silent documentation addresses (TEST-NET-1), as on a network where none answers.
// Each run uses a fresh cache, so it measures a cache filled seconds earlier. Every run
// measures the same channel twice, once with the cache and once without; which arm goes
// first flips on each full pass over the channels, independently of the channel.
// Prints one `measured` line per walk.
//   ACE_INFOHASHES=<40hex>,<40hex>[,...] ACE_RUNS=20 \
//     cargo test --release -p acestream-swarm dht_live_recovery_cache -- --ignored --nocapture
#[tokio::test]
#[ignore]
async fn dht_live_recovery_cache_rescues_walks_without_routers() {
    let parse = |hex: &str| {
        let mut ih = [0u8; 20];
        for (i, byte) in ih.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap();
        }
        ih
    };
    let hashes: Vec<[u8; 20]> = std::env::var("ACE_INFOHASHES")
        .expect("set ACE_INFOHASHES=40hex,40hex,...")
        .split(',')
        .map(|hex| parse(hex.trim()))
        .collect();
    assert!(hashes.len() >= 2, "need at least two infohashes");
    let runs: usize = std::env::var("ACE_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10);
    let silent_routers = Resolver::controlled(|host| {
        let last = match host.as_bytes()[0] {
            b'a' => vec![1, 2],
            b'b' => vec![3],
            b'c' => vec![4],
            _ => vec![5],
        };
        Ok(last
            .into_iter()
            .map(|i| SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, i), 6881)))
            .collect())
    });
    let mut rescued = [0usize; 2];
    for run in 0..runs {
        let warm = &hashes[run % hashes.len()];
        let measured = &hashes[(run + 1) % hashes.len()];
        let cache_first = (run / hashes.len()).is_multiple_of(2);
        let cache = NodeCache::new();
        let socket = UdpSocket::bind("0.0.0.0:0").await.unwrap();
        let mut warm_peers = 0;
        dht_walk_with_bootstraps(
            warm,
            Duration::from_secs(20),
            &socket,
            BOOTSTRAP,
            Resolver::global(),
            Some(&cache),
            |_, response| {
                warm_peers += response.peers.len();
                warm_peers >= DHT_PEER_TARGET
            },
        )
        .await;
        let cached = cache.fresh(Instant::now(), usize::MAX, |_| false).len();
        for use_cache in [cache_first, !cache_first] {
            let socket = UdpSocket::bind("0.0.0.0:0").await.unwrap();
            let start = Instant::now();
            let mut first_peer = None;
            let mut peers = 0;
            let metrics = dht_walk_with_bootstraps(
                measured,
                Duration::from_secs(20),
                &socket,
                // Four hosts, one behind two addresses: the five seeds a real walk gets, so
                // the cache only takes the three slots the routers would leave free.
                &[
                    "a.invalid:6881",
                    "b.invalid:6881",
                    "c.invalid:6881",
                    "d.invalid:6881",
                ],
                silent_routers.clone(),
                use_cache.then_some(&cache),
                |_, response| {
                    if !response.peers.is_empty() && first_peer.is_none() {
                        first_peer = Some(start.elapsed());
                    }
                    peers += response.peers.len();
                    peers >= DHT_PEER_TARGET
                },
            )
            .await;
            if metrics.peers_discovered > 0 {
                rescued[usize::from(use_cache)] += 1;
            }
            println!(
                    "measured run={run} channel={} cache={use_cache} cached={cached} warm_peers={warm_peers} \
                     peers={} queried={} valid={} recovery_queries={} first_peer_ms={} \
                     walk_ms={}",
                    (run + 1) % hashes.len(),
                    metrics.peers_discovered,
                    metrics.nodes_queried,
                    metrics.valid_responses,
                    metrics.recovery_queries,
                    first_peer.map_or(-1, |d| d.as_millis() as i64),
                    start.elapsed().as_millis(),
                );
        }
    }
    silent_routers.finish_controlled().await;
    println!(
        "summary runs={runs} with_peers_cache={} with_peers_no_cache={}",
        rescued[1], rescued[0]
    );
}

/// One node of a synthetic DHT: answers `get_peers` with its id, a token and the nodes it
/// refers, and records every `announce_peer` it receives.
struct AnnounceNode {
    id: [u8; 20],
    queries: std::sync::atomic::AtomicUsize,
    announces: std::sync::Mutex<Vec<(u16, Vec<u8>)>>,
}

fn announce_node_token(id: &[u8; 20]) -> Vec<u8> {
    let mut token = b"tk".to_vec();
    token.extend_from_slice(&id[..2]);
    token
}

fn spawn_announce_node(
    sock: UdpSocket,
    node: std::sync::Arc<AnnounceNode>,
    refers: Vec<([u8; 20], SocketAddrV4)>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        loop {
            let Ok((n, from)) = sock.recv_from(&mut buf).await else {
                continue;
            };
            let Ok(q) = Bencode::parse(&buf[..n]) else {
                continue;
            };
            let txid = buf_txid(&buf[..n]);
            match q.get(b"q").and_then(Bencode::as_bytes) {
                Some(b"get_peers") => {
                    node.queries.fetch_add(1, Ordering::SeqCst);
                    let mut r: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
                    r.insert(b"id".to_vec(), Bencode::Bytes(node.id.to_vec()));
                    r.insert(
                        b"token".to_vec(),
                        Bencode::Bytes(announce_node_token(&node.id)),
                    );
                    if !refers.is_empty() {
                        let mut nodes = Vec::new();
                        for (id, addr) in &refers {
                            nodes.extend_from_slice(id);
                            nodes.extend_from_slice(&addr.ip().octets());
                            nodes.extend_from_slice(&addr.port().to_be_bytes());
                        }
                        r.insert(b"nodes".to_vec(), Bencode::Bytes(nodes));
                    }
                    let mut top: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
                    top.insert(b"t".to_vec(), Bencode::Bytes(txid));
                    top.insert(b"y".to_vec(), Bencode::Bytes(b"r".to_vec()));
                    top.insert(b"r".to_vec(), Bencode::Dict(r));
                    let _ = sock.send_to(&Bencode::Dict(top).encode(), from).await;
                }
                Some(b"announce_peer") => {
                    let a = q.get(b"a").expect("announce_peer carries arguments");
                    let port = a.get(b"port").and_then(Bencode::as_int).unwrap() as u16;
                    let token = a.get(b"token").and_then(Bencode::as_bytes).unwrap();
                    node.announces.lock().unwrap().push((port, token.to_vec()));
                }
                _ => {}
            }
        }
    })
}

#[tokio::test]
async fn announce_goes_to_the_closest_token_holders_not_the_first_responders() {
    // A synthetic DHT of 24 nodes at known XOR distances from the infohash, every one of
    // them handing out a token. Node i has distance i + 1, so node 0 is the closest. The
    // walk starts at the four farthest nodes, and each node refers the four nodes just
    // closer than itself, so the first eight token holders to answer are all far away.
    // The announce must still reach the eight closest nodes, the ones a searcher's
    // lookup ends at, and nobody else.
    const NODES: usize = 24;
    let target = [0u8; 20];
    let socks = bind_loopback(NODES).await;
    let addrs: Vec<SocketAddrV4> = socks.iter().map(v4_addr).collect();
    let ids: Vec<[u8; 20]> = (0..NODES)
        .map(|i| {
            let mut id = [0u8; 20];
            id[0] = i as u8 + 1;
            id
        })
        .collect();
    let nodes: Vec<std::sync::Arc<AnnounceNode>> = ids
        .iter()
        .map(|id| {
            std::sync::Arc::new(AnnounceNode {
                id: *id,
                queries: std::sync::atomic::AtomicUsize::new(0),
                announces: std::sync::Mutex::new(Vec::new()),
            })
        })
        .collect();
    let mut tasks = Vec::new();
    for (i, sock) in socks.into_iter().enumerate() {
        let refers = (i.saturating_sub(4)..i)
            .map(|j| (ids[j], addrs[j]))
            .collect();
        tasks.push(spawn_announce_node(sock, nodes[i].clone(), refers));
    }
    let seeds = addrs[NODES - 4..].to_vec();

    let announced = announce_peer_from(
        item::Nodes::Seeds(seeds),
        &target,
        8621,
        Duration::from_secs(5),
        || true,
    )
    .await;
    // The announces are fire-and-forget; give the loopback nodes a moment to read them.
    tokio::time::sleep(Duration::from_millis(200)).await;
    for task in tasks {
        task.abort();
    }

    let queries: usize = nodes
        .iter()
        .map(|node| node.queries.load(Ordering::SeqCst))
        .sum();
    let receivers: Vec<usize> = (0..NODES)
        .filter(|&i| !nodes[i].announces.lock().unwrap().is_empty())
        .collect();
    eprintln!(
        "announce round: get_peers queries={queries} announced={announced} \
             receivers={receivers:?}"
    );
    assert_eq!(announced, ANNOUNCE_FANOUT);
    assert_eq!(receivers, (0..ANNOUNCE_FANOUT).collect::<Vec<_>>());
    for node in &nodes[..ANNOUNCE_FANOUT] {
        let announces = node.announces.lock().unwrap();
        assert_eq!(
            *announces,
            vec![(8621, announce_node_token(&node.id))],
            "each closest node gets one announce echoing its own token"
        );
    }
}

#[test]
fn announce_targets_wait_for_a_closer_referred_node() {
    let target = [0u8; 20];
    let addr: SocketAddrV4 = "127.0.0.1:1000".parse().unwrap();
    let id = |d: u8| {
        let mut id = [0u8; 20];
        id[0] = d;
        id
    };
    let reply = |d: u8, nodes: Vec<([u8; 20], SocketAddrV4)>| GetPeersResponse {
        id: Some(id(d)),
        token: Some(vec![d]),
        nodes,
        ..Default::default()
    };
    let mut targets = AnnounceTargets::new(target);
    // The first responder refers a node closer than everyone who will answer next.
    assert!(!targets.note(addr, &reply(20, vec![(id(1), addr)])));
    for d in 10..17 {
        assert!(!targets.note(addr, &reply(d, Vec::new())));
    }
    // Eight token holders, but node 1 could still displace the farthest: keep walking.
    assert_eq!(targets.closest.len(), ANNOUNCE_FANOUT);
    assert!(!targets.settled());
    // Once it answers, the closest set can no longer change.
    assert!(targets.note(addr, &reply(1, Vec::new())));
    let closest: Vec<u8> = targets.closest.keys().map(|d| d[0]).collect();
    assert_eq!(closest, vec![1, 10, 11, 12, 13, 14, 15, 16]);
    // A reply without a token is no candidate, but it is no longer pending either.
    let mut targets = AnnounceTargets::new(target);
    let mut no_token = reply(2, Vec::new());
    no_token.token = None;
    targets.note(addr, &reply(30, vec![(id(2), addr)]));
    targets.note(addr, &no_token);
    assert!(targets.pending.is_empty());
    assert!(targets.closest.keys().all(|d| d[0] == 30));
}

// Live DHT self-announce against a real infohash — confirms we can get tokens from real
// nodes and send announce_peer without erroring. Doesn't (can't, from one host) prove a
// third party subsequently finds us; that's what Task 7's reverse-direction proof needs.
//   ACE_INFOHASH=50e935...2d6e47 cargo test -p acestream-swarm dht_live_announce -- --ignored --nocapture
#[tokio::test]
#[ignore]
async fn dht_live_announce_sends_without_erroring() {
    let hex = std::env::var("ACE_INFOHASH").expect("set ACE_INFOHASH=40hex");
    let mut ih = [0u8; 20];
    for i in 0..20 {
        ih[i] = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap();
    }
    let announced = dht_announce_peer(&ih, 8621, std::time::Duration::from_secs(20)).await;
    println!("DHT announce_peer sent to {announced} node(s)");
    assert!(
        announced > 0,
        "no node handed us a token to announce back with"
    );
}

// --- Status reporting (#704) ---

fn status_of(cache: &NodeCache) -> DhtStatus {
    cache.stats.snapshot(cache.fresh_len(Instant::now()))
}

#[tokio::test]
async fn status_starts_pending_and_records_an_answering_router() {
    let cache = NodeCache::new();
    assert_eq!(
        status_of(&cache),
        DhtStatus {
            lookups_started: 0,
            lookups_in_flight: 0,
            bootstrap: BootstrapState::Pending,
            last_response_unix: None,
            last_success_unix: None,
            cached_nodes: 0,
        }
    );
    let router_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let router = v4_addr(&router_sock);
    let peer: SocketAddrV4 = "10.0.0.9:9999".parse().unwrap();
    let server = answer_once(router_sock, move |txid| response_with(txid, &[peer], &[]));
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    dht_walk_from_bootstrap_seeds(
        &[0; 20],
        Duration::from_secs(2),
        &client,
        vec![router],
        Some(&cache),
        |_, response| !response.peers.is_empty(),
    )
    .await;
    server.abort();
    let status = status_of(&cache);
    assert_eq!(status.lookups_started, 1);
    assert_eq!(status.lookups_in_flight, 0);
    assert_eq!(status.bootstrap, BootstrapState::Ok);
    assert!(status.last_response_unix.is_some());
    assert_eq!(status.last_success_unix, status.last_response_unix);
    // The router itself is never cached: the recovery round asks it anyway.
    assert_eq!(status.cached_nodes, 0);
}

#[tokio::test]
async fn status_reports_unanswered_routers_and_no_success() {
    let cache = NodeCache::new();
    let silent = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    dht_walk_from_bootstrap_seeds(
        &[0; 20],
        SLOT_TIMEOUT + Duration::from_millis(200),
        &client,
        vec![v4_addr(&silent)],
        Some(&cache),
        |_, _| false,
    )
    .await;
    let status = status_of(&cache);
    assert_eq!(status.bootstrap, BootstrapState::Unanswered);
    assert_eq!(status.last_response_unix, None);
    assert_eq!(status.last_success_unix, None);
    assert_eq!(status.lookups_in_flight, 0);
}

#[tokio::test]
async fn status_reports_unresolved_routers_and_a_reply_without_peers() {
    let cache = NodeCache::new();
    let remembered_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let remembered = v4_addr(&remembered_sock);
    let server = answer_once(remembered_sock, |txid| response_with(txid, &[], &[]));
    cache.record(&[remembered], Instant::now());
    let resolver = Resolver::controlled(|_| {
        Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "no such host",
        ))
    });
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    dht_walk_with_bootstraps(
        &[0; 20],
        Duration::from_secs(2),
        &client,
        &["router.invalid:1"],
        resolver,
        Some(&cache),
        |_, _| false,
    )
    .await;
    server.abort();
    let status = status_of(&cache);
    assert_eq!(status.bootstrap, BootstrapState::Unresolved);
    assert!(status.last_response_unix.is_some());
    assert_eq!(status.last_success_unix, None);
    assert_eq!(status.cached_nodes, 1);
}

#[tokio::test]
async fn a_cancelled_walk_leaves_the_in_flight_count() {
    let cache: &'static NodeCache = Box::leak(Box::new(NodeCache::new()));
    let silent = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&silent);
    let walk = tokio::spawn(async move {
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        dht_walk_from_bootstrap_seeds(
            &[0; 20],
            Duration::from_secs(30),
            &client,
            vec![seed],
            Some(cache),
            |_, _| false,
        )
        .await;
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while cache.stats.snapshot(0).lookups_in_flight == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("walk counted as in flight");
    walk.abort();
    let _ = walk.await;
    let status = status_of(cache);
    assert_eq!(status.lookups_started, 1);
    assert_eq!(status.lookups_in_flight, 0);
    // Cancelled before any verdict: the bootstrap state is untouched.
    assert_eq!(status.bootstrap, BootstrapState::Pending);
    drop(silent);
}

#[test]
fn fresh_len_ignores_expired_nodes_without_dropping_them() {
    let cache = NodeCache::new();
    let now = Instant::now();
    cache.record(&[addr(1)], now);
    if let Some(old) = now.checked_sub(NODE_CACHE_MAX_AGE) {
        cache.record(&[addr(2)], old);
        assert_eq!(cache.fresh_len(now), 1);
        assert_eq!(cache.nodes.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn announce_peer_from_skips_sends_when_port_changes_mid_walk() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let seed = v4_addr(&server);
    let still_current = Arc::new(AtomicBool::new(true));
    let still_current_srv = still_current.clone();
    let announce_packets = Arc::new(AtomicUsize::new(0));
    let announce_packets_srv = announce_packets.clone();

    let srv = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        while let Ok((n, src)) = server.recv_from(&mut buf).await {
            if let Ok(value) = Bencode::parse(&buf[..n]) {
                let q = value.get(b"q").and_then(|v| v.as_bytes());
                let t = value.get(b"t").and_then(|v| v.as_bytes()).unwrap_or(b"aa");
                if q == Some(b"get_peers") {
                    // Reply with a valid token, then simulate the runtime withdrawing the
                    // advertised port before the walk finishes.
                    let mut reply = Vec::new();
                    reply.extend_from_slice(b"d1:rd2:id20:");
                    reply.extend_from_slice(&[0x55; 20]);
                    reply.extend_from_slice(b"5:token4:tok1e1:t");
                    reply.extend_from_slice(format!("{}:", t.len()).as_bytes());
                    reply.extend_from_slice(t);
                    reply.extend_from_slice(b"1:y1:re");
                    let _ = server.send_to(&reply, src).await;
                    still_current_srv.store(false, Ordering::SeqCst);
                } else if q == Some(b"announce_peer") {
                    announce_packets_srv.fetch_add(1, Ordering::SeqCst);
                }
            }
        }
    });

    let sent = announce_peer_from(
        item::Nodes::Seeds(vec![seed]),
        &[0x11; 20],
        8621,
        Duration::from_millis(120),
        || still_current.load(Ordering::SeqCst),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    srv.abort();
    assert_eq!(
        sent, 0,
        "changed port mid-walk must skip announce_peer sends"
    );
    assert_eq!(
        announce_packets.load(Ordering::SeqCst),
        0,
        "no announce_peer UDP datagrams may be transmitted for a stale port"
    );
}
