//! Bounded full-pool scheduler measurement. Synthetic upstreams exchange events and commands
//! with the real actor over bounded channels, without socket or codec costs.
use super::*;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::pin::Pin;
use std::task::{Context, Waker};

struct MeasuringAllocator;

thread_local! {
    static ALLOCATIONS: Cell<Option<(u64, u64)>> = const { Cell::new(None) };
}

fn record_allocation(size: usize) {
    let _ = ALLOCATIONS.try_with(|counts| {
        if let Some((calls, bytes)) = counts.get() {
            counts.set(Some((calls + 1, bytes + size as u64)));
        }
    });
}

// SAFETY: all allocation operations forward their arguments unchanged to System.
unsafe impl GlobalAlloc for MeasuringAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record_allocation(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record_allocation(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record_allocation(size);
        unsafe { System.realloc(ptr, layout, size) }
    }
}

#[global_allocator]
static GLOBAL: MeasuringAllocator = MeasuringAllocator;

const PACKET_BYTES: usize = 188;
const PIECE_BYTES: usize = 2 * PACKET_BYTES;
const WARMUP: u32 = 512;
const PIECES: u32 = 20_000;

fn cpu_time() -> Duration {
    let mut time = std::mem::MaybeUninit::uninit();
    // SAFETY: clock_gettime initializes the timespec on success.
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, time.as_mut_ptr()) },
        0
    );
    let time = unsafe { time.assume_init() };
    Duration::new(time.tv_sec as u64, time.tv_nsec as u32)
}

fn send_event(
    events: &mpsc::Sender<PeerEvent>,
    peer_id: u64,
    addr: SocketAddrV4,
    msg: PeerMessage,
) {
    events
        .try_send(PeerEvent::Message { peer_id, addr, msg })
        .unwrap();
}

fn poll_actor(actor: Pin<&mut impl Future<Output = FollowEnd>>) {
    // This driver advances the actor explicitly. A cooperative-budget or output yield
    // must not register the test thread's own waker and affect which input gets polled.
    assert!(actor
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending());
}

async fn run(upstreams: usize, backpressure: bool, measure_allocations: bool) {
    let info = StreamInfo {
        protection: None,
        infohash: [0; 20],
        piece_length: PIECE_BYTES as u64,
        chunk_length: PIECE_BYTES as u64,
        trackers: vec![],
        metadata: Default::default(),
        sig_len: 0,
        source_pubkey: vec![],
    };
    let live_recovery = LiveRecoveryConfig {
        max_active_upstreams: upstreams,
        ..Default::default()
    };
    let seed = SeedConfig {
        peer_policy: Default::default(),
        metrics: None,
        registry: SeedRegistry::new(),
        store_factory: test_store_factory(4096, None),
        enabled: false,
        prefetch_pieces: 0,
        live_recovery,
        warm_peers: WarmPeerCache::memory(),
    };
    let identity = Identity::generate();
    let store = Arc::new(tokio::sync::Mutex::new(PieceStore::new(
        info.piece_length,
        info.chunk_length,
        4096,
    )));
    let (mut continuity, _) = Continuity::fresh(&info, 1, 1, 0, live_recovery);
    let mut peers = BTreeMap::new();
    let mut queues = Vec::new();
    for index in 0..upstreams {
        let id = index as u64 + 1;
        let addr = SocketAddrV4::new([127, 0, 0, id as u8].into(), 1);
        let (commands, rx) = mpsc::channel(1);
        queues.push((id, addr, commands.clone(), rx));
        peers.insert(
            id,
            PeerRuntime {
                addr,
                min_piece: 0,
                max_piece: 0,
                unchoked_peer: false,
                produced_output: false,
                seen_ids: HashSet::new(),
                commands,
                worker: tokio::spawn(std::future::pending::<()>()),
            },
        );
        continuity.register_active_peer(
            id,
            addr,
            WireLivePosition {
                min_piece: 0,
                max_piece: 0,
                position: 0,
                distance_from_source: 0,
            },
        );
        continuity.set_peer_unchoked(id, true);
    }
    let (tx, mut output) = mpsc::channel(1);
    let (event_tx, event_rx) = mpsc::channel(8);
    let (pex_tx, refill_rx) = mpsc::channel(1);
    let downloaded = Arc::new(AtomicU64::new(0));
    let uploaded = Arc::new(AtomicU64::new(0));
    let served = Arc::new(AtomicU32::new(0));
    let count = Arc::new(AtomicU32::new(0));
    let mut candidates = SessionCandidates::default();
    let mut discovery = None;
    let actor = PoolActor {
        output_reservation: None,
        activation: None,
        reciprocal: Default::default(),
        refresh: Default::default(),
        publication: None,
        gossip: None,
        closed_peer_events: BTreeMap::new(),
        observed_retry: Instant::now(),
        observed_capacity: (upstreams, 0),
        refill_closed: true,
        next_peer_id: upstreams as u64 + 1,
        loss_count: 0,
        peers,
        learned_pending: HashSet::new(),
        learned_connects: tokio::task::JoinSet::new(),
        inbound: Default::default(),
        pex_tx,
        refill_rx,
        event_rx,
        event_tx: event_tx.clone(),
        _stats_guard: LiveStatsGuard(None),
        live_recovery,
        info: &info,
        identity: &identity,
        chunks_per_piece: 1,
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
    let mut actor = std::pin::pin!(tokio::task::unconstrained(actor.run()));
    let mut packet = [0xff; PACKET_BYTES];
    packet[..4].copy_from_slice(&[0x47, 0x1f, 0xff, 0x10]);
    let mut drive = |first, last| {
        for piece in first..=last {
            let (id, addr, tx, rx) = &mut queues[(piece as usize - 1) % upstreams];
            // Only the upstream that advertised this piece covers the new cursor.
            if backpressure {
                tx.try_send(PeerCommand::Send(PeerMessage::KeepAlive))
                    .unwrap();
            }
            send_event(&event_tx, *id, *addr, PeerMessage::Have(piece));
            poll_actor(actor.as_mut());
            if backpressure {
                assert!(matches!(
                    rx.try_recv().unwrap(),
                    PeerCommand::Send(PeerMessage::KeepAlive)
                ));
                assert!(
                    rx.try_recv().is_err(),
                    "the full queue must defer the request"
                );
                send_event(&event_tx, *id, *addr, PeerMessage::KeepAlive);
                poll_actor(actor.as_mut());
            }
            assert!(matches!(
                rx.try_recv().unwrap(),
                PeerCommand::RequestPiece { piece: requested, chunks_per_piece: 1 }
                    if requested == u64::from(piece)
            ));

            let mut block = Vec::with_capacity(10 + PIECE_BYTES);
            block.extend_from_slice(&[0; 10]);
            block.extend_from_slice(&packet);
            block.extend_from_slice(&packet);
            send_event(
                &event_tx,
                *id,
                *addr,
                PeerMessage::Piece {
                    index: 0,
                    begin: piece,
                    block,
                },
            );
            let received = (0..8)
                .find_map(|_| {
                    poll_actor(actor.as_mut());
                    output.try_recv().ok()
                })
                .expect("piece delivered");
            // The aligner keeps one packet of lookahead, including after warmup.
            let expected_packets = if piece == 1 { 1 } else { 2 };
            assert_eq!(received.bytes.len(), expected_packets * PACKET_BYTES);
            let (packets, _) = received.bytes.as_chunks::<PACKET_BYTES>();
            assert!(packets.iter().all(|p| p == &packet));
        }
    };
    drive(1, WARMUP);
    if measure_allocations {
        ALLOCATIONS.set(Some((0, 0)));
    }
    let cpu_start = cpu_time();
    let start = Instant::now();
    drive(WARMUP + 1, WARMUP + PIECES);
    let wall = start.elapsed();
    let cpu = cpu_time() - cpu_start;
    let allocation = ALLOCATIONS.replace(None);
    assert_eq!(count.load(Ordering::Relaxed) as usize, upstreams);
    assert_eq!(
        downloaded.load(Ordering::Relaxed),
        u64::from(WARMUP + PIECES) * PIECE_BYTES as u64 - PACKET_BYTES as u64
    );
    drop(output);
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), &mut actor)
            .await
            .unwrap(),
        FollowEnd::ConsumerGone
    ));
    let (allocs, bytes) = allocation.unwrap_or_default();
    println!(
        "{{\"upstreams\":{upstreams},\"backpressure\":{backpressure},\"pieces\":{PIECES},\"counting\":{measure_allocations},\"allocations\":{allocs},\"allocated_bytes\":{bytes},\"cpu_ns_per_piece\":{:.1},\"wall_ns_per_piece\":{:.1}}}",
        cpu.as_nanos() as f64 / f64::from(PIECES),
        wall.as_nanos() as f64 / f64::from(PIECES),
    );
}

#[tokio::test]
#[ignore = "bounded synthetic full-pool scheduling benchmark; run explicitly in release mode"]
async fn pool_scheduling_measurement() {
    for upstreams in [4, 16] {
        for backpressure in [false, true] {
            for measure_allocations in [true, false] {
                run(upstreams, backpressure, measure_allocations).await;
            }
        }
    }
}
