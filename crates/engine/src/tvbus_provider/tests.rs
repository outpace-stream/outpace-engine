use super::*;
use crate::config::StartupBufferConfig;
use crate::manager::StreamManager;
use crate::provider::ProviderRegistry;
use serde_json::json;
use tvbus::testing::{fake, Fake, Script, FIRST};

/// The synthetic address of protocol note 77: channel 11 at a reserved host name.
const ID: &str = "12R813tVL89596Gs7ZZzu69PJGfA1ayFy9S9nbRBXKtr5iJpZGo";

/// A block of 7 packets, each naming its block.
fn packets(id: u32) -> Vec<u8> {
    let mut packet = [0xff; 188];
    packet[..4].copy_from_slice(&[0x47, 0x01, 0x00, 0x10]);
    packet[4..8].copy_from_slice(&id.to_be_bytes());
    packet.repeat(7)
}

/// The same byte stream, cut 10 bytes away from the packet boundaries.
fn shifted_packets(id: u32) -> Vec<u8> {
    let mut media = packets(id)[10..].to_vec();
    media.extend(&packets(id + 1)[..10]);
    media
}

fn channel(scripts: Vec<Script>, media: fn(u32) -> Vec<u8>) -> Arc<Fake> {
    let mut fake = fake(scripts);
    let inner = Arc::get_mut(&mut fake).unwrap();
    inner.channel = 11;
    inner.media = media;
    fake
}

fn seeding(config: &Config) -> Seeding {
    let store = StorePolicy::from_config(config);
    Seeding::new(config, store, InboundSettings::from_config(config))
}

fn provider(fake: Arc<Fake>) -> TvbusProvider {
    provider_with_target(fake, 0)
}

fn provider_with_target(fake: Arc<Fake>, target_ms: u64) -> TvbusProvider {
    let policy = SessionPolicy {
        startup_buffer: StartupBufferConfig {
            target_ms,
            ..StartupBufferConfig::default()
        },
        ..SessionPolicy::default()
    };
    let config = Config::default();
    let seeding = seeding(&config);
    let transport = Box::new(move || fake.clone() as Arc<dyn Transport>);
    TvbusProvider::with_transport(transport, watch::channel(Arc::new(policy)).1, seeding)
}

fn first_id(chunk: &[u8]) -> u32 {
    u32::from_be_bytes(chunk[4..8].try_into().unwrap())
}

#[tokio::test(start_paused = true)]
async fn plays_a_channel_and_reports_statistics() {
    let fake = channel(vec![Script::default()], packets);
    let mut source = provider(fake.clone()).open(ID).await.unwrap();
    let mut last = None;
    for _ in 0..100 {
        let chunk = source.next().await.unwrap();
        assert!(is_aligned(&chunk) && !source.take_discontinuity());
        let id = first_id(&chunk);
        assert!(last.is_none_or(|last| id == last + 1));
        last = Some(id);
    }
    tokio::time::sleep(RATE_WINDOW).await;
    let stats = source.stats_handle().unwrap().snapshot();
    assert_eq!((stats.peers, stats.uploaded), (1, 0));
    assert!(stats.downloaded >= 100 * 7 * 188);
    assert!(stats.download_rate > 0);
    assert_eq!(stats.bitrate, stats.download_rate * 8);
    // The startup buffer passes everything on.
    let handle = source.stats_handle().unwrap();
    let position = stats.livepos.unwrap();
    assert!(position.pos.is_some() && position.head.is_some() && position.delivered.is_some());
    assert_eq!(stats.recent_piece_duration.unwrap().duration_ms, 500);
    assert_eq!(stats.recovery.unwrap().active_upstreams, 1);
    assert_eq!(handle.log_counters(), (1, 0));
    let peers = handle.peers();
    assert_eq!((peers.len(), peers[0].peer.addr.is_some()), (1, true));
    let mut changes = PeerChanges::default();
    handle.drain_peer_changes(&mut changes);
    assert_eq!((changes.joined(), changes.dropped()), (1, 0));
    let wait = Duration::from_millis(300);
    let window = handle.piece_window().unwrap().read(wait, wait).await;
    assert!(window.unwrap().1.states.contains('h'));
    source.shutdown().await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(fake.live.load(std::sync::atomic::Ordering::Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn starts_once_everything_the_peers_have_has_arrived() {
    // The peers keep about 53 s, and a start stays out of the oldest quarter, so 40 s is the most
    // there is. Waiting for the other 60 s would only collect media as fast as it plays.
    let fake = channel(vec![Script::default(); 2], packets);
    let provider = provider_with_target(fake, 100_000);
    let policy = provider.session_policy.clone();
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(provider));
    let manager = StreamManager::with_session_policy(registry, policy, 1);
    let (_session, mut sub) = manager.get_or_subscribe("tvbus", ID).await.unwrap();
    let next = |event| match event {
        crate::session::StreamEvent::Data(data) => first_id(&data),
        _ => panic!("expected contiguous media"),
    };
    let opened = tokio::time::Instant::now();
    let first = next(sub.rx.recv().await.unwrap());
    assert_eq!(first, FIRST + 26);
    let waited = opened.elapsed();
    assert!(waited < Duration::from_secs(3), "{waited:?}");
    // All of that was collected, so that none of it is left to wait for.
    let released = tokio::time::Instant::now();
    for id in first + 1..FIRST + 104 {
        assert_eq!(next(sub.rx.recv().await.unwrap()), id);
    }
    assert_eq!(released.elapsed(), Duration::ZERO);
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn realigns_blocks_that_split_packets() {
    let fake = channel(vec![Script::default()], shifted_packets);
    let mut source = provider(fake).open(ID).await.unwrap();
    let mut output = Vec::new();
    for _ in 0..20 {
        let chunk = source.next().await.unwrap();
        assert!(is_aligned(&chunk) && !source.take_discontinuity());
        output.extend_from_slice(&chunk);
    }
    // Seven packets of each block, with none lost where blocks meet.
    let ids: Vec<_> = output.chunks(188).map(first_id).collect();
    let whole = &ids[6..ids.len() - 7];
    assert!(whole
        .as_chunks::<7>()
        .0
        .iter()
        .all(|block| *block == [block[0]; 7]));
}

#[test]
fn marks_lost_packets_where_the_loss_is() {
    let block = |media: Vec<u8>| tvbus::Block {
        media: media.into(),
        discontinuity: false,
    };
    // Each packet is numbered, so that the output names what was kept.
    let numbered = |ids: std::ops::Range<u32>| -> Vec<u8> {
        ids.flat_map(|id| packets(id)[..188].to_vec()).collect()
    };
    let run = |blocks: Vec<Vec<u8>>| {
        let (mut realigner, mut ready) = (Realigner::default(), VecDeque::new());
        for media in blocks {
            realigner.push(block(media), &mut ready);
        }
        ready
            .into_iter()
            .map(|(media, lost)| (media.chunks(188).map(first_id).collect::<Vec<_>>(), lost))
            .collect::<Vec<_>>()
    };

    // The first packet of a block is damaged, after aligned output.
    let mut damaged = numbered(3..6);
    damaged[0] = 0;
    assert_eq!(
        run(vec![numbered(0..3), damaged, numbered(6..8)]),
        [(vec![0, 1, 2], false), (vec![4], true), (vec![5, 6], false)]
    );

    // Bytes are missing in the middle of a block: only what follows them is marked. The cut
    // packet, 3, is kept and takes the start of packet 4 with it.
    let mut cut = numbered(0..7);
    cut.drain(3 * 188 + 10..3 * 188 + 50);
    assert_eq!(run(vec![cut]), [(vec![0, 1, 2, 3], false), (vec![5], true)]);

    // Packets split between blocks lose nothing.
    let whole = numbered(3..9);
    let split = run(vec![
        numbered(0..3),
        whole[..500].to_vec(),
        whole[500..].to_vec(),
    ]);
    assert!(split.iter().all(|(_, lost)| !lost), "{split:?}");
    let ids: Vec<_> = split.into_iter().flat_map(|(ids, _)| ids).collect();
    assert_eq!(ids, (0..8).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn marks_media_that_no_peer_could_supply() {
    let script = Script {
        lacks: vec![FIRST + 100],
        ..Script::default()
    };
    let mut source = provider(channel(vec![script], packets))
        .open(ID)
        .await
        .unwrap();
    let mut gaps = Vec::new();
    for _ in 0..60 {
        let chunk = source.next().await.unwrap();
        if source.take_discontinuity() {
            gaps.push(first_id(&chunk));
        }
    }
    assert_eq!(gaps, [FIRST + 101]);
}

#[tokio::test(start_paused = true)]
async fn failures_are_classified_without_identifying_the_channel() {
    let refuse = |code: &str| {
        let fake = channel(vec![], packets);
        *fake.replies.lock().unwrap() = vec![json!({"result_code": code})];
        provider(fake)
    };
    let error = |provider: TvbusProvider, id: &'static str| async move {
        let error = provider.open(id).await.err().unwrap();
        assert!(!error.to_string().contains("example"), "{error}");
        error
    };
    assert!(matches!(
        error(refuse("-104"), ID).await,
        ProviderError::NoPeers(_)
    ));
    assert!(matches!(
        error(refuse("-210"), ID).await,
        ProviderError::Backend(_)
    ));
    // Registered, but no peer: fails at the start deadline instead of playing nothing.
    let empty = provider(channel(vec![], packets));
    assert!(matches!(error(empty, ID).await, ProviderError::NoPeers(_)));
    let not_ts = Script {
        media_type: 2,
        ..Script::default()
    };
    let not_ts = provider(channel(vec![not_ts], packets));
    assert!(matches!(
        error(not_ts, ID).await,
        ProviderError::Unresolvable(_)
    ));
    // Declared as MPEG-TS, but without a packet: fails at the start deadline too.
    let zeros = provider(channel(vec![Script::default()], |_| vec![0; 7 * 188]));
    assert!(matches!(
        error(zeros, ID).await,
        ProviderError::Unresolvable(_)
    ));
    for id in ["", "nonsense", "sop://broker.example:80/11"] {
        let provider = provider(channel(vec![], packets));
        assert!(matches!(
            provider.check_openable(id),
            Err(ProviderError::Unresolvable(_))
        ));
        assert!(matches!(
            error(provider, id).await,
            ProviderError::Unresolvable(_)
        ));
    }
}

#[tokio::test(start_paused = true)]
async fn both_spellings_share_one_session() {
    let fake = channel(vec![Script::default()], packets);
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(provider(fake.clone())));
    let manager = StreamManager::with_config(registry, 256, Default::default());
    let _first = manager.get_or_start("tvbus", ID).await.unwrap();
    let _second = manager
        .get_or_start("tvbus", &format!("TVBUS://{ID}"))
        .await
        .unwrap();
    assert_eq!(fake.posts.load(std::sync::atomic::Ordering::Relaxed), 1);
}

#[tokio::test]
async fn the_engine_transport_refuses_private_brokers_and_peers() {
    let config = Config {
        peer_listen: "127.0.0.1:0".parse().unwrap(),
        ..Config::default()
    };
    let transport = EngineTransport::new(&InboundSettings::from_config(&config));
    let request = HttpRequest {
        url: "http://127.0.0.1:9/v1/new_peer".into(),
        headers: vec![],
        body: vec![],
        direct_only: true,
    };
    let error = transport.post(request).await.unwrap_err();
    assert!(!error.to_string().contains("127.0.0.1"));
    let peer = "127.0.0.1:9".parse().unwrap();
    let error = transport.dial(peer).await.err().unwrap();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);

    // A datagram for a private address is dropped, and so is one from there.
    let ours = transport.bind_udp().await.unwrap();
    let port = ours.local_port();
    let other = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let SocketAddr::V4(there) = other.local_addr().unwrap() else {
        panic!()
    };
    let sent = std::future::poll_fn(|cx| ours.poll_send_to(cx, b"x", there)).await;
    assert!(sent.is_ok());
    other.send_to(b"x", ("127.0.0.1", port)).await.unwrap();
    let mut buffer = [0; 16];
    let quiet = Duration::from_millis(200);
    let received = async {
        let mut read = ReadBuf::new(&mut buffer);
        std::future::poll_fn(|cx| ours.poll_recv_from(cx, &mut read)).await
    };
    assert!(tokio::time::timeout(quiet, received).await.is_err());
    let mut buffer = [0; 16];
    let received = other.recv_from(&mut buffer);
    assert!(tokio::time::timeout(quiet, received).await.is_err());
    // Callers use the same port over TCP. Another test may already have it there, so try a few.
    let mut free = None;
    for _ in 0..20 {
        let port = transport.bind_udp().await.unwrap().local_port();
        if let Ok(listener) = transport.listen(port).await {
            free = Some((listener, port));
            break;
        }
    }
    let (mut listener, port) = free.expect("a port that is free over TCP");
    let call = tokio::net::TcpStream::connect(("127.0.0.1", port));
    let (_caller, accepted) = tokio::join!(call, listener.accept());
    assert!(accepted.is_ok());
}

#[test]
fn uploads_follow_the_seeding_settings() {
    let upload = |change: fn(&mut Config)| {
        let mut config = Config::default();
        change(&mut config);
        seeding(&config).upload()
    };
    let most = |change| *upload(change).unwrap().max_inbound.borrow();
    let defaults = upload(|_| {}).unwrap();
    assert_eq!(defaults.retention, Duration::from_secs(45));
    assert_eq!(defaults.max_bytes, 128 << 20);
    assert!(upload(|config| config.enable_seeding = false).is_none());
    assert_eq!(most(|_| {}), 16);
    assert_eq!(most(|config| config.enable_inbound = false), 0);
    assert_eq!(most(|config| config.max_inbound_per_stream = 0), 64);
    assert_eq!(most(|config| config.max_inbound_peers = 0), 1);
}

#[tokio::test]
async fn open_channels_follow_inbound_changes() {
    let mut config = Config::default();
    let settings = InboundSettings::from_config(&config);
    let store = StorePolicy::from_config(&config);
    let upload = Seeding::new(&config, store, settings.clone()).upload();
    let limit = upload.unwrap().max_inbound;
    config.max_inbound_per_stream = 1;
    settings.set_limits(&config);
    assert_eq!(*limit.borrow(), 1);
    config.enable_inbound = false;
    config.peer_listen = "[::1]:8621".parse().unwrap();
    settings.set_limits(&config);
    assert_eq!(*limit.borrow(), 1, "only a reload changes the listener");
    settings.set_listener(&config);
    assert_eq!(*limit.borrow(), 0);

    // An IPv6 address must not turn into every IPv4 address.
    let transport = EngineTransport::new(&settings);
    assert!(transport.bind_udp().await.is_err());
    assert!(transport.listen(0).await.is_err());
    config.peer_listen = "[::]:8621".parse().unwrap();
    settings.set_listener(&config);
    assert!(EngineTransport::new(&settings).bind_udp().await.is_ok());
    // A channel that is already open keeps all its sockets on one address.
    assert!(transport.bind_udp().await.is_err());
}
