//! Issue #570: a piece the pool stores is announced to its peers as a live HAVE.
use super::*;

fn runtime(id: u16, capacity: usize) -> (PeerRuntime, mpsc::Receiver<PeerCommand>) {
    let (commands, rx) = mpsc::channel(capacity);
    let worker = tokio::spawn(std::future::pending::<()>());
    (
        PeerRuntime {
            addr: SocketAddrV4::new([127, 0, 0, 1].into(), id),
            min_piece: 0,
            max_piece: 4,
            unchoked_peer: false,
            produced_output: false,
            seen_ids: HashSet::new(),
            commands,
            worker,
        },
        rx,
    )
}

struct Outcome {
    /// Live HAVEs each peer received, by peer id.
    haves: BTreeMap<u64, Vec<u32>>,
    stored: bool,
    /// Whether the peer whose command queue was full is still running.
    full_peer_alive: bool,
}

/// Peer 1 delivers piece 0, peer 2 is idle, and peer 3's command queue is full.
async fn deliver_piece(seeding: bool) -> Outcome {
    let store = Arc::new(tokio::sync::Mutex::new(PieceStore::new(4, 2, 4096)));
    deliver_piece_into(seeding, store).await
}

async fn deliver_piece_into(seeding: bool, store: Arc<tokio::sync::Mutex<PieceStore>>) -> Outcome {
    let info = StreamInfo {
        protection: None,
        infohash: [0; 20],
        piece_length: 4,
        chunk_length: 2,
        trackers: vec![],
        metadata: Default::default(),
        sig_len: 0,
        source_pubkey: vec![],
    };
    let identity = Identity::generate();
    let policy = LiveRecoveryConfig::default();
    let seed = SeedConfig {
        peer_policy: Default::default(),
        metrics: None,
        registry: SeedRegistry::new(),
        store_factory: test_store_factory(4096, None),
        enabled: seeding,
        prefetch_pieces: 0,
        live_recovery: policy,
        warm_peers: WarmPeerCache::memory(),
    };
    let (tx, _output) = mpsc::channel(8);
    let downloaded = Arc::new(AtomicU64::new(0));
    let uploaded = Arc::new(AtomicU64::new(0));
    let served = Arc::new(AtomicU32::new(0));
    let count = Arc::new(AtomicU32::new(0));
    let (mut continuity, _) = Continuity::fresh(&info, 0, 0, 0, policy);
    let mut candidates = SessionCandidates::default();
    let mut discovery = None;
    let (event_tx, event_rx) = mpsc::channel(128);
    let (pex_tx, refill_rx) = mpsc::channel(2);
    let window = WireLivePosition {
        min_piece: 0,
        max_piece: 4,
        position: 0,
        distance_from_source: 1,
    };
    let mut peers = BTreeMap::new();
    let mut receivers = BTreeMap::new();
    for (id, capacity) in [(1, 64), (2, 64), (3, 1)] {
        let (peer, commands) = runtime(id, capacity);
        continuity.register_active_peer(id as u64, peer.addr, window);
        peers.insert(id as u64, peer);
        receivers.insert(id as u64, commands);
    }
    peers[&3].commands.try_send(PeerCommand::Stop).unwrap();
    let producer = peers[&1].addr;
    let mut actor = PoolActor {
        output_reservation: None,
        activation: None,
        reciprocal: Default::default(),
        publication: None,
        gossip: None,
        closed_peer_events: BTreeMap::new(),
        observed_retry: Instant::now(),
        observed_capacity: (2, 0),
        refill_closed: true,
        next_peer_id: 4,
        loss_count: 0,
        peers,
        learned_pending: HashSet::new(),
        learned_connects: tokio::task::JoinSet::new(),
        pex_tx,
        refill_rx,
        event_rx,
        event_tx,
        _stats_guard: LiveStatsGuard(None),
        live_recovery: policy,
        info: &info,
        identity: &identity,
        chunks_per_piece: 2,
        tx: &tx,
        downloaded: &downloaded,
        uploaded: &uploaded,
        peers_served: &served,
        seed: &seed,
        store: &store,
        candidates: &mut candidates,
        peer_count: &count,
        reachability: None,
        discovery_run: &mut discovery,
        continuity: &mut continuity,
    };

    for chunk in 0u16..2 {
        let mut block = vec![0; 8];
        block.extend(chunk.to_be_bytes());
        block.extend([chunk as u8; 2]);
        actor
            .on_message(
                1,
                producer,
                PeerMessage::Piece {
                    index: 0,
                    begin: 0,
                    block,
                },
            )
            .await;
    }
    while actor.publication.is_some() {
        std::future::poll_fn(|cx| {
            if actor.poll_publication(cx) {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
    }
    tokio::task::yield_now().await;
    let full_peer_alive = !actor.peers[&3].worker.is_finished();
    let mut haves = BTreeMap::new();
    for (id, rx) in &mut receivers {
        let mut got = Vec::new();
        while let Ok(command) = rx.try_recv() {
            if let PeerCommand::LiveHave(piece) = command {
                got.push(piece);
            }
        }
        haves.insert(*id, got);
    }
    let stored = store.lock().await.has_piece(0);
    shutdown_peer_runtimes(&mut actor.peers).await;
    Outcome {
        haves,
        stored,
        full_peer_alive,
    }
}

#[tokio::test]
async fn a_stored_piece_is_announced_to_every_pool_peer_without_aborting_a_full_one() {
    let outcome = deliver_piece(true).await;
    assert!(outcome.stored);
    assert_eq!(outcome.haves[&1], vec![0], "the producer hears it too");
    assert_eq!(outcome.haves[&2], vec![0]);
    assert!(outcome.haves[&3].is_empty(), "a full queue skips the HAVE");
    assert!(
        outcome.full_peer_alive,
        "a full queue must not abort the peer"
    );
}

#[tokio::test]
async fn without_seeding_the_pool_announces_nothing() {
    let outcome = deliver_piece(false).await;
    assert!(outcome.stored);
    assert!(outcome.haves.values().all(Vec::is_empty));
}

/// Bounded synthetic benchmark of the #570 fan-out: one stored piece announced to a full
/// complement of pool peers, then each peer worker's frame build. Compared against sending
/// an owned `live_have` message, which allocates its payload and its encoding per peer.
#[test]
#[ignore = "bounded synthetic live HAVE fan-out benchmark; run explicitly in release mode"]
fn live_have_fanout_measurement() {
    use std::hint::black_box;
    const PEERS: u16 = 16;
    const PIECES: u32 = 200_000;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let _guard = runtime.enter();
    let mut peers = Vec::new();
    for id in 1..=PEERS {
        peers.push(self::runtime(id, 64));
    }
    for trial in 0..=5 {
        let start = Instant::now();
        for piece in 0..PIECES {
            for (peer, _) in &peers {
                let _ = peer.commands.try_send(PeerCommand::LiveHave(piece));
            }
            for (_, rx) in &mut peers {
                if let Ok(PeerCommand::LiveHave(piece)) = rx.try_recv() {
                    black_box(ace_wire::live_codec::live_have_frame(piece));
                }
            }
        }
        let frame = start.elapsed();
        let start = Instant::now();
        for piece in 0..PIECES {
            for (peer, _) in &peers {
                let _ = peer
                    .commands
                    .try_send(PeerCommand::Send(ace_wire::live_codec::live_have(piece)));
            }
            for (_, rx) in &mut peers {
                if let Ok(PeerCommand::Send(msg)) = rx.try_recv() {
                    black_box(msg.encode());
                }
            }
        }
        let owned = start.elapsed();
        if trial > 0 {
            let per = |d: Duration| d.as_nanos() as f64 / (PIECES as f64 * PEERS as f64);
            eprintln!(
                "trial={trial} peers={PEERS} pieces={PIECES} frame_ns_per_peer={:.1} owned_message_ns_per_peer={:.1}",
                per(frame),
                per(owned)
            );
        }
    }
    for (peer, _) in &peers {
        peer.worker.abort();
    }
}

/// End to end through `run()`, with a disk store whose publication completes
/// asynchronously. Either of the run loop's publication polls (the inline one or the
/// select wake) may finish it, and both announce; scheduling decides which one runs here.
#[tokio::test]
async fn the_run_loop_announces_a_piece_stored_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let info = StreamInfo {
        protection: None,
        infohash: [0; 20],
        piece_length: 4,
        chunk_length: 2,
        trackers: vec![],
        metadata: Default::default(),
        sig_len: 0,
        source_pubkey: vec![],
    };
    let identity = Identity::generate();
    let policy = LiveRecoveryConfig::default();
    let seed = SeedConfig {
        peer_policy: Default::default(),
        metrics: None,
        registry: SeedRegistry::new(),
        store_factory: test_store_factory(4096, None),
        enabled: true,
        prefetch_pieces: 0,
        live_recovery: policy,
        warm_peers: WarmPeerCache::memory(),
    };
    let store = Arc::new(tokio::sync::Mutex::new(
        PieceStore::new_disk(4, 2, 4096, dir.path().join("cache")).unwrap(),
    ));
    let (tx, mut output) = mpsc::channel(8);
    let downloaded = Arc::new(AtomicU64::new(0));
    let uploaded = Arc::new(AtomicU64::new(0));
    let served = Arc::new(AtomicU32::new(0));
    let count = Arc::new(AtomicU32::new(0));
    let (mut continuity, _) = Continuity::fresh(&info, 0, 0, 0, policy);
    let mut candidates = SessionCandidates::default();
    let mut discovery = None;
    let (event_tx, event_rx) = mpsc::channel(128);
    let (pex_tx, refill_rx) = mpsc::channel(2);
    let (peer, mut commands) = runtime(1, 64);
    let addr = peer.addr;
    continuity.register_active_peer(
        1,
        addr,
        WireLivePosition {
            min_piece: 0,
            max_piece: 4,
            position: 0,
            distance_from_source: 1,
        },
    );
    let actor = PoolActor {
        output_reservation: None,
        activation: None,
        reciprocal: Default::default(),
        publication: None,
        gossip: None,
        closed_peer_events: BTreeMap::new(),
        observed_retry: Instant::now(),
        observed_capacity: (2, 0),
        refill_closed: true,
        next_peer_id: 2,
        loss_count: 0,
        peers: BTreeMap::from([(1, peer)]),
        learned_pending: HashSet::new(),
        learned_connects: tokio::task::JoinSet::new(),
        pex_tx,
        refill_rx,
        event_rx,
        event_tx: event_tx.clone(),
        _stats_guard: LiveStatsGuard(None),
        live_recovery: policy,
        info: &info,
        identity: &identity,
        chunks_per_piece: 2,
        tx: &tx,
        downloaded: &downloaded,
        uploaded: &uploaded,
        peers_served: &served,
        seed: &seed,
        store: &store,
        candidates: &mut candidates,
        peer_count: &count,
        reachability: None,
        discovery_run: &mut discovery,
        continuity: &mut continuity,
    };
    for chunk in 0u16..2 {
        let mut block = vec![0; 8];
        block.extend(chunk.to_be_bytes());
        block.extend([chunk as u8; 2]);
        event_tx
            .send(PeerEvent::Message {
                peer_id: 1,
                addr,
                msg: PeerMessage::Piece {
                    index: 0,
                    begin: 0,
                    block,
                },
            })
            .await
            .unwrap();
    }
    let mut run = Box::pin(actor.run());
    let announced = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                _ = &mut run => break None,
                _ = output.recv() => {}
                command = commands.recv() => {
                    if let Some(PeerCommand::LiveHave(piece)) = command {
                        break Some(piece);
                    }
                }
            }
        }
    })
    .await
    .ok()
    .flatten();
    output.close();
    drop(run);
    assert_eq!(announced, Some(0));
    assert!(store.lock().await.has_piece(0));
}
