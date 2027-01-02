use super::*;
use media::mpegts::TS_PACKET_LEN;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Notify};
use tokio::task::JoinSet;

const FIRST: u32 = 7;
const MISSING: u32 = FIRST + 1;
const STALE_MS: u64 = 600;
const OBSERVE: Duration = Duration::from_millis(2500);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Alternative {
    SameGeneration,
    NextGeneration,
    Unavailable,
}

#[derive(Debug, Default)]
struct PeerObservations {
    dials: AtomicU32,
    handshakes: AtomicU32,
    missing_requests: AtomicU32,
    missing_requested: Notify,
}

fn sparse_piece(index: u32) -> Vec<u8> {
    let mut payload = media_piece(if index == FIRST { 0x55 } else { 0x66 });
    if index == MISSING {
        for packet in payload.as_chunks_mut::<TS_PACKET_LEN>().0 {
            packet[3] += 4;
        }
    }
    payload
}

async fn spawn_peer(
    servers: &mut JoinSet<()>,
    serving_piece: u32,
) -> (SocketAddrV4, Arc<PeerObservations>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let std::net::SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    let events = Arc::<PeerObservations>::default();
    let probe = events.clone();
    servers.spawn(async move {
        let payload = sparse_piece(serving_piece);
        while let Ok((stream, _)) = listener.accept().await {
            probe.dials.fetch_add(1, Ordering::Relaxed);
            let mut session = PeerSession::new(stream);
            if session
                .accept_handshake(info().infohash, |_| true)
                .await
                .is_err()
            {
                continue;
            }
            probe.handshakes.fetch_add(1, Ordering::Relaxed);
            if session
                .send_extended_handshake(&OutgoingExtendedHandshake {
                    ace_metadata_version: 1,
                    ut_metadata_id: 2,
                    mi: Some(LivePosition {
                        min_piece: i64::from(FIRST),
                        max_piece: i64::from(MISSING),
                        position: -1,
                        distance_from_source: 1,
                    }),
                    node: NodeFields::default(),
                    peer_ip: None,
                    metadata_size: None,
                })
                .await
                .is_err()
                || session.send(&PeerMessage::Unchoke).await.is_err()
            {
                continue;
            }
            while let Ok(message) = session.read_message().await {
                let PeerMessage::Unknown {
                    id: live_id::REQUEST,
                    payload: request,
                } = message
                else {
                    continue;
                };
                let piece = u32::from_be_bytes(request[4..8].try_into().unwrap());
                if piece == MISSING {
                    probe.missing_requests.fetch_add(1, Ordering::Relaxed);
                    probe.missing_requested.notify_one();
                }
                if piece == serving_piece
                    && session
                        .send(&build_piece(0, piece, 0, [0; 8], &payload))
                        .await
                        .is_err()
                {
                    break;
                }
            }
        }
    });
    (addr, events)
}

async fn await_delivery_cursor(source: &dyn TsSource, cursor: u32) {
    tokio::time::timeout(Duration::from_millis(300), async {
        loop {
            if source
                .stats()
                .livepos
                .and_then(|position| position.delivered)
                == Some(u64::from(cursor))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the source stats should publish the delivered cursor");
}

async fn exercise_sparse_recovery(alternative: Alternative) {
    let mut servers = JoinSet::new();
    let (a_addr, a) = spawn_peer(&mut servers, FIRST).await;
    let (b_addr, b) = spawn_peer(&mut servers, MISSING).await;
    let (release_tx, release_rx) = oneshot::channel();
    let release = Arc::new(std::sync::Mutex::new(Some(release_rx)));
    let first_finished = Arc::new(Notify::new());
    let calls = Arc::new(AtomicU32::new(0));
    let discovery: PeerDiscovery = Arc::new({
        let calls = calls.clone();
        let first_finished = first_finished.clone();
        move |_, sender| {
            let generation = calls.fetch_add(1, Ordering::Relaxed) + 1;
            let release = release.lock().unwrap().take();
            let first_finished = first_finished.clone();
            Box::pin(async move {
                if generation == 1 {
                    sender.send(a_addr).await.unwrap();
                    release.unwrap().await.unwrap();
                    if alternative == Alternative::SameGeneration {
                        sender.send(b_addr).await.unwrap();
                        sender.closed().await;
                    } else {
                        drop(sender);
                        first_finished.notify_one();
                    }
                } else if generation == 2 && alternative == Alternative::NextGeneration {
                    sender.send(b_addr).await.unwrap();
                }
            })
        }
    });
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0)
        .with_prefetch_pieces(Some(1))
        .with_live_recovery(LiveRecoveryConfig {
            max_active_upstreams: 1,
            max_parallel_connect: 1,
            stale_upstream_timeout_ms: STALE_MS,
            request_timeout_ms: 100,
            request_check_interval_ms: 25,
            ..LiveRecoveryConfig::default()
        })
        .with_startup_buffer(StartupBufferConfig {
            target_ms: 0,
            ..StartupBufferConfig::default()
        });
    let mut source = provider
        .open_resolved("synthetic", info(), discovery)
        .await
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(3), source.next())
        .await
        .unwrap()
        .unwrap();
    let first_output = Instant::now();
    // Transport resync retains the last packet until the next piece arrives.
    let first_piece = sparse_piece(FIRST);
    let first_bytes = first_piece.len() - TS_PACKET_LEN;
    assert!(
        first.as_ref() == &first_piece[..first_bytes],
        "A must deliver the first three TS packets"
    );
    await_delivery_cursor(source.as_ref(), MISSING).await;
    tokio::time::timeout(Duration::from_millis(300), a.missing_requested.notified())
        .await
        .unwrap();
    let initial = source.stats();
    assert_eq!(initial.peers, 1);
    assert_eq!(initial.recovery.unwrap().active_upstreams, 1);
    assert_eq!(stale_teardown_count(source.as_ref()), 0);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(b.dials.load(Ordering::Relaxed), 0);
    release_tx.send(()).unwrap();
    if alternative != Alternative::SameGeneration {
        tokio::time::timeout(Duration::from_millis(300), first_finished.notified())
            .await
            .unwrap();
    }

    let observe = if alternative == Alternative::Unavailable {
        Duration::from_secs(4)
    } else {
        OBSERVE
    };
    let resumed = tokio::time::timeout(observe, source.next()).await;
    let elapsed = first_output.elapsed();
    if matches!(resumed, Ok(Some(_))) {
        await_delivery_cursor(source.as_ref(), MISSING + 1).await;
    }
    let stats = source.stats();
    let generations = calls.load(Ordering::Relaxed);
    let recovery = stats.recovery.as_ref().unwrap();
    let delivered = stats
        .livepos
        .as_ref()
        .and_then(|position| position.delivered);
    logging::alog!(
        "[test] sparse recovery: elapsed_ms={} generations={generations} A={a:?} B={b:?} delivered={delivered:?} downloaded={} recovery={recovery:?}",
        elapsed.as_millis(), stats.downloaded
    );
    tokio::time::timeout(Duration::from_secs(2), source.shutdown())
        .await
        .expect("the source must join discovery and peer workers on shutdown");
    servers.shutdown().await;

    if alternative == Alternative::Unavailable {
        assert!(
            resumed.is_err(),
            "withheld media should stall after rediscovery ends"
        );
        assert_eq!(
            generations, 2,
            "empty rediscovery must run once until output resumes"
        );
        assert!(
            recovery.stale_teardowns >= 2,
            "A should stall again after reconnecting"
        );
        assert!(a.dials.load(Ordering::Relaxed) >= 2);
        assert!(a.missing_requests.load(Ordering::Relaxed) > 1);
        assert_eq!(b.dials.load(Ordering::Relaxed), 0);
        assert_eq!(stats.downloaded, first_bytes as u64);
        return;
    }

    let expected = [
        &first_piece[first_bytes..],
        &sparse_piece(MISSING)[..first_bytes],
    ]
    .concat();
    assert!(matches!(resumed, Ok(Some(bytes)) if bytes.as_ref() == expected),
        "B must deliver the exact next TS piece within {OBSERVE:?}; elapsed={elapsed:?} generations={generations} A={a:?} B={b:?} stats={stats:?}");
    assert_eq!(
        generations,
        if alternative == Alternative::SameGeneration {
            1
        } else {
            2
        }
    );
    assert_eq!(a.dials.load(Ordering::Relaxed), 1);
    assert_eq!(a.handshakes.load(Ordering::Relaxed), 1);
    assert_eq!(b.dials.load(Ordering::Relaxed), 1);
    assert_eq!(b.handshakes.load(Ordering::Relaxed), 1);
    assert!(b.missing_requests.load(Ordering::Relaxed) > 0);
    assert_eq!(stats.downloaded, (first_bytes + expected.len()) as u64);
    assert_eq!(recovery.stale_teardowns, 1);
    assert_eq!(recovery.upstream_reconnects, 1);
    assert_eq!(recovery.skipped_evicted_gaps, 0);
    assert_eq!(recovery.active_upstreams, 1);
    assert!(elapsed < Duration::from_millis(STALE_MS + 800));
}

#[tokio::test]
async fn sole_stale_upstream_can_resume_from_the_same_discovery_generation() {
    exercise_sparse_recovery(Alternative::SameGeneration).await;
}

#[tokio::test]
async fn sole_stale_upstream_can_resume_from_a_new_discovery_generation() {
    exercise_sparse_recovery(Alternative::NextGeneration).await;
}

#[tokio::test]
async fn sole_stale_upstream_does_not_repeat_empty_rediscovery_without_output() {
    exercise_sparse_recovery(Alternative::Unavailable).await;
}
