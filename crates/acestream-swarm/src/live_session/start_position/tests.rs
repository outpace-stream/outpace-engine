//! Cold starts over loopback with signed synthetic media whose real rate differs from the
//! advertised one. The peer answers every request it gets, unless a case withholds a piece.
use super::*;
use acestream_wire::live_auth::LiveSourceAuth;
use std::sync::Mutex;

const PACKETS: u64 = 40;
const PAYLOAD: u64 = PACKETS * 188;
/// The newest piece the peers hold.
const HEAD: u64 = 1_000;
const TARGET: Duration = Duration::from_secs(20);

type Clock = Arc<dyn Fn(u64, u64) -> Option<u64> + Send + Sync>;

struct Case {
    /// Advertised seconds per piece; `None` advertises no bitrate.
    advertised: Option<f64>,
    /// PCR of packet `.1` of piece `.0`, if it carries one.
    clock: Clock,
    oldest: u64,
    withheld: fn(u64) -> bool,
    signed: bool,
    peers: usize,
    target: StartTarget,
}

struct Started {
    first: u64,
    requested: Vec<u64>,
    after: Duration,
}

/// Every eighth packet has a PCR, on a clock that runs `seconds(piece)` per piece.
fn clock(seconds: impl Fn(u64) -> f64 + Send + Sync + 'static) -> Clock {
    Arc::new(move |piece, packet| {
        let before: f64 = (500..piece).map(&seconds).sum();
        let at = before + seconds(piece) * packet as f64 / PACKETS as f64;
        packet
            .is_multiple_of(8)
            .then_some((at * 90_000.0) as u64 % (1 << 33))
    })
}

fn case(advertised: f64, clock: Clock) -> Case {
    Case {
        advertised: Some(advertised),
        clock,
        oldest: 600,
        withheld: |_| false,
        signed: true,
        peers: 2,
        target: StartTarget {
            duration: TARGET,
            max_pieces: 512,
        },
    }
}

fn media(clock: &Clock, piece: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(PAYLOAD as usize);
    for packet in 0..PACKETS {
        let mut p = [0xff; 188];
        p[..4].copy_from_slice(&[0x47, 0x01, 0x00, 0x30]);
        p[4..6].copy_from_slice(&[7, 0]);
        if let Some(pcr) = clock(piece, packet) {
            p[5] = 0x10;
            p[6..10].copy_from_slice(&((pcr >> 1) as u32).to_be_bytes());
            p[10] = (pcr << 7) as u8;
        }
        p[12..20].copy_from_slice(&piece.to_be_bytes());
        out.extend(p);
    }
    out
}

async fn start(case: Case) -> Started {
    let auth = LiveSourceAuth::generate();
    let trailer = auth.signature_len() as u64;
    let info = StreamInfo {
        protection: None,
        infohash: [0; 20],
        piece_length: PAYLOAD + trailer,
        chunk_length: (PAYLOAD + trailer) / 2,
        trackers: vec![],
        metadata: StreamMetadata {
            bitrate: case.advertised.map(|secs| (PAYLOAD as f64 / secs) as u64),
            ..Default::default()
        },
        sig_len: trailer as usize,
        source_pubkey: if case.signed {
            auth.pubkey_der()
        } else {
            vec![]
        },
    };
    let depth = case
        .advertised
        .map_or(32, |secs| (TARGET.as_secs_f64() / secs).ceil() as u64 + 2);
    let seed = SeedConfig {
        peer_policy: Default::default(),
        metrics: None,
        registry: SeedRegistry::new(),
        store_factory: test_store_factory(1 << 20, None),
        enabled: false,
        prefetch_pieces: depth,
        skip_repeats: false,
        live_recovery: LiveRecoveryConfig::default(),
        warm_peers: WarmPeerCache::memory(),
    };
    let requested = Arc::new(Mutex::new(Vec::new()));
    let auth = Arc::new(auth);
    let mut servers = tokio::task::JoinSet::new();
    let mut upstreams = Vec::new();
    for _ in 0..case.peers {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let std::net::SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
            unreachable!()
        };
        let client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let (auth, clock, requested) = (auth.clone(), case.clock.clone(), requested.clone());
        let (chunk_length, withheld) = (info.chunk_length as usize, case.withheld);
        servers.spawn(async move {
            let mut session = PeerSession::new(server);
            session.send(&PeerMessage::Unchoke).await.unwrap();
            while let Ok(message) = session.read_message().await {
                let PeerMessage::Unknown { id: 6, payload } = message else {
                    continue;
                };
                let piece = u32::from_be_bytes(payload[4..8].try_into().unwrap());
                let chunk = u16::from_be_bytes(payload[8..10].try_into().unwrap());
                if chunk == 0 {
                    requested.lock().unwrap().push(u64::from(piece));
                }
                if withheld(piece.into()) {
                    continue;
                }
                let mut wire = media(&clock, piece.into());
                wire.extend(auth.sign(&wire));
                let block = &wire[usize::from(chunk) * chunk_length..][..chunk_length];
                let reply = build_piece(0, piece, chunk, [0; 8], block);
                if session.send(&reply).await.is_err() {
                    return;
                }
            }
        });
        upstreams.push(ConnectedUpstream {
            session: PeerSession::new(client),
            addr,
            window: WireLivePosition {
                min_piece: case.oldest as i64,
                max_piece: HEAD as i64,
                position: -1,
                distance_from_source: 1,
            },
            unchoked: false,
            yourip: None,
            client: Default::default(),
        });
    }
    let store = Arc::new(tokio::sync::Mutex::new(PieceStore::new(
        info.piece_length,
        info.chunk_length,
        1 << 20,
    )));
    let (tx, mut rx) = mpsc::channel(4);
    let target = case.target;
    let began = Instant::now();
    let pool = tokio::spawn(async move {
        FollowPoolFixture::new(&info, 2, &tx, &seed, &store)
            .start_target(target)
            .run(upstreams)
            .await;
    });
    let output = tokio::time::timeout(Duration::from_secs(8), rx.recv())
        .await
        .expect("playback starts")
        .expect("the pool delivers");
    let after = began.elapsed();
    drop(rx);
    pool.await.unwrap();
    servers.shutdown().await;
    let requested = requested.lock().unwrap().clone();
    Started {
        first: u64::from_be_bytes(output.bytes[12..20].try_into().unwrap()),
        requested,
        after,
    }
}

#[tokio::test]
async fn an_accurate_bitrate_keeps_the_start_and_does_not_wait() {
    let started = start(case(1.0, clock(|_| 1.0))).await;
    assert_eq!(started.first, HEAD - 22);
    assert!(started.after < MEASURE_WAIT, "{:?}", started.after);
    assert!(started.requested.iter().all(|&piece| piece >= HEAD - 22));
}

#[tokio::test]
async fn an_understated_bitrate_moves_the_start_back() {
    // 20 s are 50 pieces of 0.4 s, not the 7 that 4 s pieces would need.
    let started = start(case(4.0, clock(|_| 0.4))).await;
    assert_eq!(started.first, HEAD - 52);
    let mut once = started.requested.clone();
    once.sort_unstable();
    once.dedup();
    assert_eq!(once.len(), started.requested.len(), "nothing asked twice");
}

#[tokio::test]
async fn a_slightly_understated_bitrate_is_corrected_too() {
    let started = start(case(1.0, clock(|_| 0.8))).await;
    assert_eq!(started.first, HEAD - 27);
}

#[tokio::test]
async fn an_overstated_bitrate_moves_the_start_closer() {
    let started = start(case(0.1, clock(|_| 2.0))).await;
    assert_eq!(started.first, HEAD - 12);
}

#[tokio::test]
async fn a_missing_bitrate_is_measured() {
    let mut unknown = case(1.0, clock(|_| 0.25));
    unknown.advertised = None;
    assert_eq!(start(unknown).await.first, HEAD - 82);
}

#[tokio::test]
async fn a_variable_bitrate_with_an_accurate_average_stays_near_it() {
    // Pieces of 0.6, 1.0 and 1.4 s in turn.
    let started = start(case(1.0, clock(|piece| 0.6 + 0.4 * (piece % 3) as f64))).await;
    let behind = HEAD - started.first;
    assert!((20..=27).contains(&behind), "{behind}");
}

#[tokio::test]
async fn a_quiet_opening_does_not_cost_the_cushion() {
    // The first 5 s have a fifth of the average bitrate. The start moves closer, then back by
    // what the pieces up to live turn out to hold.
    let started = start(case(1.0, clock(|p| if p < HEAD - 21 { 5.0 } else { 1.0 }))).await;
    let behind = HEAD - started.first;
    assert!((20..=22).contains(&behind), "{behind}");
}

#[tokio::test]
async fn a_clock_wrap_is_not_a_jump() {
    let wrap = (1u64 << 33) as f64 / 90_000.0;
    let real = clock(|_| 0.4);
    let started = start(case(
        4.0,
        Arc::new(move |piece, packet| {
            // The clock wraps a few seconds before the live edge.
            let shift = (wrap * 90_000.0) as u64 - (497.0 * 0.4 * 90_000.0) as u64;
            real(piece, packet).map(|pcr| (pcr + shift) % (1 << 33))
        }),
    ))
    .await;
    assert_eq!(started.first, HEAD - 52);
}

#[tokio::test]
async fn clock_jumps_do_not_count_as_media() {
    // The clock jumps by an hour every other piece, in the middle of the piece.
    let real = clock(|_| 0.4);
    let started = start(case(
        4.0,
        Arc::new(move |piece, packet| {
            let jumps = piece / 2 + u64::from(piece % 2 == 1 && packet >= 20);
            real(piece, packet).map(|pcr| (pcr + jumps * 3_600 * 90_000) % (1 << 33))
        }),
    ))
    .await;
    // A tenth of the steps are jumps. The startup buffer does not count those as media either.
    let behind = HEAD - started.first;
    assert!((52..=57).contains(&behind), "{behind}");
}

#[tokio::test]
async fn without_a_clock_the_advertised_start_stays() {
    let started = start(case(1.0, Arc::new(|_, _| None))).await;
    assert_eq!(started.first, HEAD - 22);
    assert!(started.after < MEASURE_WAIT * 3, "{:?}", started.after);
}

#[tokio::test]
async fn the_start_goes_no_further_back_than_the_peers_or_the_limit() {
    let mut short = case(4.0, clock(|_| 0.4));
    short.oldest = HEAD - 20;
    assert_eq!(start(short).await.first, HEAD - 20);

    let mut capped = case(4.0, clock(|_| 0.4));
    capped.target.max_pieces = 30;
    assert_eq!(start(capped).await.first, HEAD - 30);
}

#[tokio::test]
async fn earlier_pieces_that_never_come_do_not_block_the_start() {
    let mut case = case(4.0, clock(|_| 0.4));
    case.withheld = |piece| piece < HEAD - 7;
    let started = start(case).await;
    assert_eq!(started.first, HEAD - 7);
    assert!(
        started.after < REWIND_WAIT + MEASURE_WAIT,
        "{:?}",
        started.after
    );
}

#[tokio::test]
async fn unsigned_pieces_never_move_the_start() {
    let mut case = case(4.0, clock(|_| 0.4));
    case.signed = false;
    assert_eq!(start(case).await.first, HEAD - 7);
}

#[tokio::test]
async fn a_lone_peer_is_measured_while_its_window_is_checked() {
    let mut case = case(4.0, clock(|_| 0.4));
    case.peers = 1;
    let started = start(case).await;
    assert_eq!(started.first, HEAD - 52);
    assert!(
        started.after < LIVE_START_CORROBORATION + Duration::from_millis(300),
        "{:?}",
        started.after
    );
}

#[test]
fn an_early_estimate_moves_the_start_only_when_it_is_far_off() {
    assert_eq!(correction(22, 22, true), None);
    assert_eq!(correction(22, 43, true), None);
    assert_eq!(correction(22, 44, false), Some(Correction::Back));
    assert_eq!(correction(2, 4, true), None);
    assert_eq!(correction(2, 5, false), Some(Correction::Back));
    assert_eq!(correction(65, 22, false), None);
    assert_eq!(correction(66, 22, false), Some(Correction::Forward));
    assert_eq!(correction(34, 22, true), None);
    assert_eq!(correction(35, 22, true), Some(Correction::Forward));
}
