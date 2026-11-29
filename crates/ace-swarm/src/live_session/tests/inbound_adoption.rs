//! End to end through the listener and a running pool (#589): a peer that dials us with a
//! window at or above the pool's floor becomes an upstream; one below the floor is served by
//! the seeder exactly as without adoption.
use super::*;
use crate::listen::{InboundPolicy, PeerListener};

struct Harness {
    listen: std::net::SocketAddr,
    peer_count: Arc<AtomicU32>,
    registry: SeedRegistry,
    _source: PeerSession<TcpStream>,
    _rx: mpsc::Receiver<LiveOutput>,
    pool: tokio::task::JoinHandle<FollowEnd>,
    listener: tokio::task::JoinHandle<()>,
}

/// A pool following one source at window 7..7 (so its floor is 7), plus a listener on the
/// same registry with adoption enabled.
async fn start() -> Harness {
    let info = info();
    let registry = SeedRegistry::new();
    registry.enable_inbound_adoption();
    let store = Arc::new(tokio::sync::Mutex::new(PieceStore::new(4, 2, 1024)));
    registry.register(info.infohash, store.clone());

    let accept = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source_client = TcpStream::connect(accept.local_addr().unwrap())
        .await
        .unwrap();
    let source_addr = match source_client.local_addr().unwrap() {
        std::net::SocketAddr::V4(addr) => addr,
        _ => unreachable!(),
    };
    let (source_server, _) = accept.accept().await.unwrap();
    let seed = LiveSeedOptions {
        peer_policy: Default::default(),
        metrics: None,
        registry: registry.clone(),
        store_factory: test_store_factory(4096, None),
        enabled: true,
        prefetch_pieces: 0,
        live_recovery: default_live_recovery(),
        warm_peers: WarmPeerCache::memory(),
    };
    let peer_count = Arc::new(AtomicU32::new(0));
    let (tx, rx) = mpsc::channel(1);
    let pool = tokio::spawn({
        let peer_count = peer_count.clone();
        async move {
            let mut continuity = None;
            let mut candidates = SessionCandidates::default();
            follow_peer_pool(
                vec![ConnectedUpstream {
                    session: PeerSession::new(source_client),
                    addr: source_addr,
                    window: live_pos(7, 7),
                    unchoked: false,
                    yourip: None,
                }],
                &info,
                &Identity::generate(),
                2,
                &tx,
                &Arc::new(AtomicU64::new(0)),
                &Arc::new(AtomicU64::new(0)),
                &Arc::new(AtomicU32::new(0)),
                &seed,
                &store,
                &mut continuity,
                vec![],
                vec![],
                completed_discovery(|_| Box::pin(async { vec![] })),
                &mut candidates,
                &peer_count,
                None,
            )
            .await
        }
    });

    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen = socket.local_addr().unwrap();
    let listener = tokio::spawn(PeerListener::serve_with_policy(
        socket,
        registry.clone(),
        *b"R30------listenerid0",
        [0; 8],
        InboundPolicy {
            max_inbound: 8,
            max_per_stream: 8,
            max_unchoked: 8,
        }
        .admission(),
        Arc::new(Identity::generate()),
        None,
    ));
    Harness {
        listen,
        peer_count,
        registry,
        _source: PeerSession::new(source_server),
        _rx: rx,
        pool,
        listener,
    }
}

/// Dial the listener as a peer advertising `max_piece`, and return the first frames it sends.
async fn dial(listen: std::net::SocketAddr, max_piece: i64) -> PeerSession<TcpStream> {
    let stream = TcpStream::connect(listen).await.unwrap();
    let mut peer = PeerSession::new(stream).with_timeout(Duration::from_secs(3));
    peer.perform_handshake(info().infohash, *b"R30------inboundpeer")
        .await
        .unwrap();
    peer.send_extended_handshake(&OutgoingExtendedHandshake {
        ace_metadata_version: 1,
        ut_metadata_id: 2,
        mi: Some(win(0, max_piece)),
        node: NodeFields::default(),
        peer_ip: None,
        metadata_size: None,
    })
    .await
    .unwrap();
    peer
}

/// The `mi` of the first extended handshake the peer receives.
async fn their_window(peer: &mut PeerSession<TcpStream>) -> WireLivePosition {
    loop {
        if let PeerMessage::Extended { ext_id: 0, payload } = peer.read_message().await.unwrap() {
            return parse_peer_window(&payload).unwrap().0;
        }
    }
}

#[tokio::test]
async fn inbound_peers_join_the_pool_above_its_floor_and_stay_with_the_seeder_below_it() {
    let h = start().await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !h.registry.inbound_ports().has_room(&info().infohash) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the pool publishes a free slot");

    // Below the floor: the seeder answers with its own window (distance -1) and the pool
    // never sees the peer.
    let mut behind = dial(h.listen, 3).await;
    let served = their_window(&mut behind).await;
    assert_eq!(served.distance_from_source, -1, "the seeder's handshake");

    // At the floor and ahead: the pool's client handshake (distance 1) and Interested.
    let mut ahead = dial(h.listen, 9).await;
    let adopted = their_window(&mut ahead).await;
    assert_eq!(adopted.distance_from_source, 1, "the pool's handshake");
    assert_eq!(ahead.read_message().await.unwrap(), PeerMessage::Interested);
    tokio::time::timeout(Duration::from_secs(5), async {
        while h.peer_count.load(Ordering::Relaxed) < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the adopted peer becomes an active upstream");

    // The peer below the floor is still being served on its connection.
    behind.send(&PeerMessage::Interested).await.unwrap();
    assert_eq!(behind.read_message().await.unwrap(), PeerMessage::Unchoke);

    h.pool.abort();
    h.listener.abort();
}

#[tokio::test]
async fn a_peer_the_pool_finds_stale_goes_back_to_the_seeder_intact() {
    let h = start().await;
    let ih = info().infohash;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !h.registry.inbound_ports().has_room(&ih) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the pool publishes a free slot");
    // An accepted connection whose peer advertises a window behind the pool's cursor, offered
    // as if the floor had moved after the listener's check.
    let accept = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut remote = PeerSession::new(
        TcpStream::connect(accept.local_addr().unwrap())
            .await
            .unwrap(),
    );
    let (ours, _) = accept.accept().await.unwrap();
    remote
        .send_extended_handshake(&OutgoingExtendedHandshake {
            ace_metadata_version: 1,
            ut_metadata_id: 2,
            mi: Some(win(0, 3)),
            node: NodeFields::default(),
            peer_ip: None,
            metadata_size: None,
        })
        .await
        .unwrap();
    let mut back = tokio::time::timeout(
        Duration::from_secs(5),
        inbound::offer_past_the_floor_check(
            h.registry.inbound_ports(),
            &ih,
            PeerSession::new(ours),
        ),
    )
    .await
    .expect("the pool decides promptly")
    .expect("declined, not closed");
    let PeerMessage::Extended { ext_id: 0, payload } = back.read_message().await.unwrap() else {
        panic!("the seeder must still see the peer's extended handshake");
    };
    assert_eq!(parse_peer_window(&payload).unwrap().0.max_piece, 3);
    assert_eq!(h.peer_count.load(Ordering::Relaxed), 1);
    h.pool.abort();
    h.listener.abort();
}
