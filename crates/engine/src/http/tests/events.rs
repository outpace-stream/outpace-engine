//! `GET /events`, the live event feed (#701), and the `/status` fields it carries.

use super::*;
use crate::http::events::test_support::{
    diff_across_restart, diff_kinds, mount_for_test, FeedProbe,
};
use crate::http::events::{
    LAG_DEADLINE, MAX_STREAMS, MAX_STREAM_ID_BYTES, MAX_SUBSCRIBERS, PEER_EVENT_LIMIT,
    SNAPSHOT_INTERVAL, SUBSCRIBER_QUEUE,
};
use crate::provider::{LiveRecoveryStats, PeerStatsRow, StatsReader};
use crate::start_status::StartPhase;
use acestream_swarm::live_session::{PeerClient, PeerTable, SyntheticPeer};
use futures::StreamExt;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

/// One stream's knobs: its peers, its media and its counters.
struct Control {
    table: PeerTable,
    peers: Mutex<Vec<SyntheticPeer>>,
    chunks: mpsc::UnboundedSender<Bytes>,
    rx: Mutex<Option<mpsc::UnboundedReceiver<Bytes>>>,
    reconnects: AtomicU64,
    position_stats: Mutex<SourceStats>,
    /// Report peers without addresses, as a private peer policy does.
    redact: AtomicBool,
    /// Cumulative byte counters, as `SourceStats::downloaded` and `uploaded`.
    downloaded: AtomicU64,
    uploaded: AtomicU64,
}

impl Control {
    fn new() -> Arc<Self> {
        let (chunks, rx) = mpsc::unbounded_channel();
        Arc::new(Self {
            table: PeerTable::new(),
            peers: Mutex::default(),
            chunks,
            rx: Mutex::new(Some(rx)),
            reconnects: AtomicU64::new(0),
            position_stats: Mutex::default(),
            redact: AtomicBool::new(false),
            downloaded: AtomicU64::new(0),
            uploaded: AtomicU64::new(0),
        })
    }

    fn add_peer(&self, last: u8) {
        let peer = self.table.register_synthetic(
            std::net::SocketAddrV4::new([192, 0, 2, last].into(), 8621),
            1,
            9,
            PeerClient::default(),
        );
        self.peers.lock().unwrap().push(peer);
    }

    fn drop_peers(&self) {
        self.peers.lock().unwrap().clear();
    }

    fn send_media(&self) {
        let _ = self.chunks.send(Bytes::from(vec![0x47; 188]));
    }
}

#[derive(Default)]
struct FeedProvider {
    controls: Mutex<HashMap<String, Arc<Control>>>,
}

impl FeedProvider {
    fn control(&self, id: &str) -> Arc<Control> {
        self.controls
            .lock()
            .unwrap()
            .entry(id.to_owned())
            .or_insert_with(Control::new)
            .clone()
    }
}

struct FeedStats(Arc<Control>);

impl StatsReader for FeedStats {
    fn snapshot(&self) -> SourceStats {
        SourceStats {
            peers: self.0.table.snapshot().len() as u32,
            download_rate: 1000,
            upload_rate: 250,
            recovery: Some(LiveRecoveryStats {
                upstream_reconnects: self.0.reconnects.load(Ordering::Relaxed),
                ..LiveRecoveryStats::default()
            }),
            downloaded: self.0.downloaded.load(Ordering::Relaxed),
            uploaded: self.0.uploaded.load(Ordering::Relaxed),
            ..self.0.position_stats.lock().unwrap().clone()
        }
    }

    fn peers(&self) -> Vec<PeerStatsRow> {
        let redact = self.0.redact.load(Ordering::Relaxed);
        self.0
            .table
            .snapshot()
            .into_iter()
            .map(|mut peer| {
                if redact {
                    peer.addr = None;
                }
                PeerStatsRow {
                    peer,
                    download_rate: 0,
                    upload_rate: 0,
                    has_percent: None,
                }
            })
            .collect()
    }

    fn drain_peer_changes(&self, out: &mut acestream_swarm::live_session::PeerChanges) {
        self.0.table.drain_changes(out);
    }
}

struct FeedSource {
    stats: Arc<FeedStats>,
    rx: mpsc::UnboundedReceiver<Bytes>,
}

#[async_trait]
impl TsSource for FeedSource {
    async fn next(&mut self) -> Option<Bytes> {
        self.rx.recv().await
    }
    fn stats(&self) -> SourceStats {
        self.stats.snapshot()
    }
    fn stats_handle(&self) -> Option<crate::provider::StatsHandle> {
        Some(self.stats.clone())
    }
}

struct SharedFeed(Arc<FeedProvider>);

#[async_trait]
impl StreamProvider for SharedFeed {
    fn network(&self) -> &'static str {
        "feed"
    }
    async fn open(&self, id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        let control = self.0.control(id);
        let rx = control.rx.lock().unwrap().take().expect("opened once");
        Ok(Box::new(FeedSource {
            stats: Arc::new(FeedStats(control)),
            rx,
        }))
    }
}

fn setup() -> (Arc<FeedProvider>, Arc<StreamManager>, Router, FeedProbe) {
    let provider = Arc::new(FeedProvider::default());
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(SharedFeed(provider.clone())));
    let manager = StreamManager::new(registry);
    let (app, probe) = mount_for_test(manager.clone());
    (provider, manager, app, probe)
}

#[derive(Debug)]
struct Message {
    id: Option<u64>,
    event: String,
    data: serde_json::Value,
    raw: String,
}

struct Reader {
    body: axum::body::BodyDataStream,
    buf: String,
}

impl Reader {
    fn new(response: Response) -> Self {
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[axum::http::header::CONTENT_TYPE],
            "text/event-stream"
        );
        Self {
            body: response.into_body().into_data_stream(),
            buf: String::new(),
        }
    }

    /// The next message, skipping heartbeat comments; `None` once the response ends.
    async fn next(&mut self) -> Option<Message> {
        loop {
            while let Some(end) = self.buf.find("\n\n") {
                let raw: String = self.buf.drain(..end + 2).collect();
                let mut message = Message {
                    id: None,
                    event: String::new(),
                    data: serde_json::Value::Null,
                    raw: raw.clone(),
                };
                for line in raw.lines() {
                    if let Some(id) = line.strip_prefix("id: ") {
                        message.id = Some(id.parse().unwrap());
                    } else if let Some(event) = line.strip_prefix("event: ") {
                        message.event = event.to_owned();
                    } else if let Some(data) = line.strip_prefix("data: ") {
                        message.data = serde_json::from_str(data).unwrap();
                    }
                }
                if !message.event.is_empty() {
                    return Some(message);
                }
            }
            let chunk = self.body.next().await?.unwrap();
            self.buf.push_str(std::str::from_utf8(&chunk).unwrap());
        }
    }

    /// Read until a message of `kind` arrives.
    async fn until(&mut self, kind: &str) -> Message {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let message = self.next().await.expect("feed ended");
                if message.event == kind {
                    return message;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no {kind} message"))
    }
}

async fn subscribe(app: &Router, query: &str) -> Reader {
    Reader::new(send_get(app, format!("/events{query}")).await)
}

#[tokio::test(start_paused = true)]
async fn greets_with_hello_and_an_immediate_snapshot() {
    let (_, manager, app, _probe) = setup();
    let mut feed = subscribe(&app, "?streams=feed:chan").await;
    let hello = feed.next().await.unwrap();
    assert_eq!(hello.event, "hello");
    assert!(hello.raw.contains("retry: 3000"), "{}", hello.raw);
    assert_eq!(hello.data["interval_ms"], 1000);
    assert_eq!(hello.data["heartbeat_ms"], 15000);
    assert_eq!(hello.data["max_streams"], MAX_STREAMS);
    assert_eq!(
        hello.data["streams"],
        json!([{"network": "feed", "id": "chan"}])
    );
    let snapshot = feed.next().await.unwrap();
    assert_eq!(snapshot.event, "snapshot");
    assert!(snapshot.raw.contains("retry: 3000"), "{}", snapshot.raw);
    assert!(snapshot.id.unwrap() > hello.id.unwrap());
    assert_eq!(
        snapshot.data,
        json!({
            "engine": {
                "active_sessions": 0, "viewers": 0, "occupied_sessions": 0,
                "max_sessions": null, "peers": 0, "download_bps": 0, "upload_bps": 0,
                "traffic": idle_traffic(),
            },
            "streams": [],
        })
    );
    // A named stream that is not running has no status and no peers.
    let stream = feed.next().await.unwrap();
    assert_eq!(stream.event, "stream");
    assert_eq!(
        stream.data,
        json!({"network": "feed", "id": "chan", "status": null, "peers": []})
    );
    manager.shutdown().await;
}

/// The `traffic` object of an engine that has moved nothing yet: the first read only takes
/// the rate baselines.
fn idle_traffic() -> serde_json::Value {
    let kind = json!({
        "downloaded": 0, "download_rate": null, "uploaded": 0, "upload_rate": null,
    });
    json!({ "played": kind, "seeding": kind, "broadcast": kind, "total": kind })
}

#[tokio::test(start_paused = true)]
async fn snapshot_traffic_splits_played_and_seeding_and_survives_stops() {
    let (provider, manager, app, _probe) = setup();
    let played = provider.control("played");
    let seeded = provider.control("seeded");
    played.downloaded.store(5_000, Ordering::Relaxed);
    played.uploaded.store(700, Ordering::Relaxed);
    seeded.downloaded.store(2_000, Ordering::Relaxed);
    seeded.uploaded.store(300, Ordering::Relaxed);
    let (_session, viewer) = manager.get_or_subscribe("feed", "played").await.unwrap();
    let pin = manager.acquire_support("feed", "seeded").await.unwrap();
    let mut feed = subscribe(&app, "").await;
    let snapshot = feed.until("snapshot").await;
    let traffic = &snapshot.data["engine"]["traffic"];
    assert_eq!(traffic["played"]["downloaded"], 5_000);
    assert_eq!(traffic["played"]["uploaded"], 700);
    assert_eq!(traffic["seeding"]["downloaded"], 2_000);
    assert_eq!(traffic["seeding"]["uploaded"], 300);
    assert_eq!(traffic["broadcast"]["downloaded"], 0);
    assert_eq!(traffic["total"]["downloaded"], 7_000);
    assert_eq!(traffic["total"]["uploaded"], 1_000);
    // The played stream moves more, then both stop: what they moved stays counted.
    played.downloaded.store(6_000, Ordering::Relaxed);
    drop(viewer);
    assert!(manager.stop("feed", "played").await);
    drop(pin);
    assert!(manager.stop("feed", "seeded").await);
    let report = manager.traffic().await;
    assert_eq!(report.played.downloaded, 6_000);
    assert_eq!(report.seeding.downloaded, 2_000);
    assert_eq!(report.total.downloaded, 8_000);
    assert_eq!(report.total.uploaded, 1_000);
    let snapshot = feed.until("snapshot").await;
    assert_eq!(snapshot.data["engine"]["active_sessions"], 0);
    assert_eq!(
        snapshot.data["engine"]["traffic"]["total"]["downloaded"],
        8_000
    );
    manager.shutdown().await;
}

/// Releasing a support source's last pin retires it as `seeding`, even when nothing read the
/// totals while it ran (#745).
#[tokio::test]
async fn a_released_support_source_counts_as_seeding() {
    let (provider, manager, _app, _probe) = setup();
    let seeded = provider.control("seeded");
    seeded.downloaded.store(1_234, Ordering::Relaxed);
    seeded.uploaded.store(56, Ordering::Relaxed);
    let pin = manager.acquire_support("feed", "seeded").await.unwrap();
    let session = pin.session().clone();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while session.stats().await.downloaded != 1_234 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(manager
        .release_support("feed", "seeded", pin)
        .await
        .unwrap());
    let report = manager.traffic().await;
    assert_eq!(report.seeding.downloaded, 1_234);
    assert_eq!(report.seeding.uploaded, 56);
    assert_eq!(report.played.downloaded, 0);
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn snapshots_arrive_once_per_interval_with_increasing_ids() {
    let (_, manager, app, _probe) = setup();
    let mut feed = subscribe(&app, "").await;
    let mut last = feed.until("snapshot").await.id.unwrap();
    let mut at = tokio::time::Instant::now();
    for _ in 0..5 {
        let snapshot = feed.until("snapshot").await;
        assert!(snapshot.id.unwrap() > last);
        last = snapshot.id.unwrap();
        let now = tokio::time::Instant::now();
        assert_eq!(now - at, SNAPSHOT_INTERVAL);
        at = now;
    }
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn snapshot_and_stream_messages_carry_the_stream_list_status_and_peers() {
    let (provider, manager, app, _probe) = setup();
    let control = provider.control("chan");
    control.add_peer(9);
    let (_session, viewer) = manager.get_or_subscribe("feed", "chan").await.unwrap();
    viewer.set_output(crate::session::Output::Cast);
    let mut feed = subscribe(&app, "?streams=feed:chan").await;
    let snapshot = feed.until("snapshot").await;
    assert_eq!(snapshot.data["engine"]["active_sessions"], 1);
    assert_eq!(snapshot.data["engine"]["viewers"], 1);
    assert_eq!(snapshot.data["engine"]["peers"], 1);
    assert_eq!(snapshot.data["engine"]["download_bps"], 8000);
    assert_eq!(snapshot.data["engine"]["upload_bps"], 2000);
    let entry = &snapshot.data["streams"][0];
    assert_eq!(entry["network"], "feed");
    assert_eq!(entry["id"], "chan");
    assert_eq!(entry["clients"], 1);
    assert_eq!(entry["client_list"][0]["output"], "cast");
    assert_eq!(entry["phase"], "buffering");
    assert_eq!(entry["stalled"], false);
    assert_eq!(entry["peers"], 1);
    assert_eq!(entry["outputs"], json!(["cast"]));
    let stream = feed.until("stream").await;
    let status = &stream.data["status"];
    assert_eq!(status["phase"], "buffering");
    assert_eq!(status["download_bps"], 8000);
    assert_eq!(status["upload_bps"], 2000);
    assert_eq!(status["outputs"], json!(["cast"]));
    assert_eq!(
        status["cushion"],
        json!({"startup": null, "reassembler": null, "hls": null, "ts_ring": {"retained_bytes":0,"retained_ms":0,"max_viewer_lag_ms":0}})
    );
    assert_eq!(stream.data["peers"][0]["address"], "192.0.2.9:8621");
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn status_distinguishes_startup_and_drained_live_cushion() {
    use crate::provider::{
        LivePositionStats, PieceDuration, StartupPrebufferPhase, StartupPrebufferStats,
    };

    let (provider, manager, _, _) = setup();
    let mut state = fixture_state(0);
    state.manager = manager.clone();
    let app = router(state);
    let control = provider.control("chan");
    let _session = manager.get_or_start("feed", "chan").await.unwrap();
    for (phase, phase_name, reservoir_ms) in [
        (StartupPrebufferPhase::Collecting, "collecting", 500),
        (StartupPrebufferPhase::Draining, "draining", 250),
        (StartupPrebufferPhase::Released, "released", 0),
    ] {
        *control.position_stats.lock().unwrap() = SourceStats {
            buffer_ms: reservoir_ms,
            startup_prebuffer: Some(StartupPrebufferStats {
                phase,
                reservoir_ms,
                target_ms: 1000,
            }),
            livepos: Some(LivePositionStats {
                pos: Some(10),
                head: Some(13),
                buffer_complete: true,
                ..LivePositionStats::default()
            }),
            recent_piece_duration: Some(PieceDuration {
                duration_ms: 1001,
                pieces: 2,
            }),
            ..SourceStats::default()
        };
        let status = response_json(send_get(&app, "/streams/feed/chan/status").await).await;
        assert_eq!(status["buffer_ms"], reservoir_ms);
        assert_eq!(
            status["cushion"],
            json!({
                "startup": {"phase": phase_name, "reservoir_ms": reservoir_ms, "target_ms": 1000},
                "reassembler": {"buffer_pieces": 0, "buffer_pieces_ms": 0, "buffer_complete": true},
                "hls": null,
                "ts_ring": {"retained_bytes":0,"retained_ms":0,"max_viewer_lag_ms":0},
            })
        );
        assert_eq!(status["lag"]["head_ms"], 1501);
    }
    control.position_stats.lock().unwrap().recent_piece_duration = None;
    let status = response_json(send_get(&app, "/streams/feed/chan/status").await).await;
    assert!(status["lag"]["head_ms"].is_null());
    manager.shutdown().await;
}

#[tokio::test]
async fn status_reports_rates_and_outputs_in_use() {
    let provider = Arc::new(FeedProvider::default());
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(SharedFeed(provider.clone())));
    let state = AppState {
        peer_policy: Default::default(),
        manager: StreamManager::new(registry),
        networks: vec!["feed".into()],
        resolve_content_ids_in_getstream: false,
        ace_sessions: Arc::new(AceSessionStore::default()),
        experimental_ace_compat: false,
        search: None,
        origin_hls: None,
        hls_as_ts: None,
        broadcasts: None,
    };
    let app = router(state.clone());
    let (_session, ts) = state
        .manager
        .get_or_subscribe("feed", "chan")
        .await
        .unwrap();
    let status = response_json(send_get(&app, "/streams/feed/chan/status").await).await;
    assert_eq!(status["download_bps"], 8000);
    assert_eq!(status["upload_bps"], 2000);
    assert_eq!(status["outputs"], json!(["ts"]));
    assert_eq!(status["client_list"][0]["output"], "ts");
    let (_, cast) = state
        .manager
        .get_or_subscribe("feed", "chan")
        .await
        .unwrap();
    cast.set_output(crate::session::Output::Cast);
    let (_, replay) = state
        .manager
        .get_or_subscribe("feed", "chan")
        .await
        .unwrap();
    replay.set_output(crate::session::Output::Timeshift);
    let status = response_json(send_get(&app, "/streams/feed/chan/status").await).await;
    assert_eq!(status["outputs"], json!(["ts", "timeshift", "cast"]));
    drop((ts, cast, replay));
    let status = response_json(send_get(&app, "/streams/feed/chan/status").await).await;
    assert_eq!(status["outputs"], json!([]));
    state.manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn start_stop_phase_and_peer_events_are_emitted() {
    let (provider, manager, app, _probe) = setup();
    let control = provider.control("chan");
    let mut feed = subscribe(&app, "?streams=feed:chan").await;
    feed.until("snapshot").await;

    manager.get_or_start("feed", "chan").await.unwrap();
    let started = feed.until("stream_started").await;
    assert_eq!(started.data, json!({"network": "feed", "id": "chan"}));
    // Let one tick record the session (connecting, no peers) before changing it.
    feed.until("stream").await;
    feed.until("stream").await;

    control.add_peer(7);
    // A tick lists stream events before peer events.
    let phase = feed.until("stream_phase").await;
    assert_eq!(
        phase.data,
        json!({"network": "feed", "id": "chan", "phase": "buffering", "previous": "connecting"})
    );

    let joined = feed.until("peer_joined").await;
    assert_eq!(joined.data["network"], "feed");
    assert_eq!(joined.data["id"], "chan");
    assert_eq!(joined.data["peer"]["address"], "192.0.2.7:8621");
    control.send_media();
    let phase = feed.until("stream_phase").await;
    assert_eq!(phase.data["phase"], "playing");
    assert_eq!(phase.data["previous"], "buffering");

    control.reconnects.store(2, Ordering::Relaxed);
    let reconnect = feed.until("upstream_reconnect").await;
    assert_eq!(
        reconnect.data,
        json!({"network": "feed", "id": "chan", "count": 2, "total": 2})
    );

    control.drop_peers();
    let dropped = feed.until("peer_dropped").await;
    assert_eq!(
        dropped.data,
        json!({"network": "feed", "id": "chan", "address": "192.0.2.7:8621"})
    );

    assert!(manager.stop("feed", "chan").await);
    let stopped = feed.until("stream_stopped").await;
    assert_eq!(
        stopped.data,
        json!({"network": "feed", "id": "chan", "reason": "stopped", "error": null})
    );
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn peer_events_stay_on_subscribers_of_the_stream_and_respect_private_mode() {
    let (provider, manager, app, _probe) = setup();
    let control = provider.control("chan");
    control.redact.store(true, Ordering::Relaxed);
    control.add_peer(7);
    manager.get_or_start("feed", "chan").await.unwrap();
    let mut named = subscribe(&app, "?streams=feed:chan").await;
    let mut other = subscribe(&app, "").await;
    let stream = named.until("stream").await;
    assert!(stream.data["peers"][0]["address"].is_null(), "{stream:?}");
    named.until("stream").await;
    control.drop_peers();
    let dropped = named.until("peer_dropped").await;
    assert!(dropped.data["address"].is_null());
    // The other subscriber sees snapshots, never this stream's detail or peer events.
    for _ in 0..4 {
        let message = other.next().await.unwrap();
        assert!(
            !matches!(
                message.event.as_str(),
                "stream" | "peer_dropped" | "peer_joined"
            ),
            "{message:?}"
        );
    }
    manager.shutdown().await;
}

#[test]
fn the_diff_reports_phase_stall_recovery_and_reconnects_after_a_baseline() {
    let ticks = diff_kinds(&[
        // The first tick only records state.
        (StartPhase::Connecting, false, 3),
        (StartPhase::Buffering, false, 3),
        (StartPhase::Playing, false, 3),
        (StartPhase::Playing, true, 3),
        (StartPhase::Playing, true, 3),
        (StartPhase::Playing, false, 4),
    ]);
    let kinds: Vec<Vec<&str>> = ticks
        .iter()
        .map(|events| events.iter().map(|(kind, _)| *kind).collect())
        .collect();
    assert_eq!(
        kinds,
        vec![
            vec![],
            vec!["stream_phase"],
            vec!["stream_phase"],
            vec!["stream_stalled"],
            vec![],
            vec!["stream_recovered", "upstream_reconnect"],
        ]
    );
    assert_eq!(
        ticks[3][0].1,
        json!({"network": "ace", "id": "chan", "idle_ms": 6000})
    );
    assert_eq!(ticks[5][0].1, json!({"network": "ace", "id": "chan"}));
    assert_eq!(
        ticks[5][1].1,
        json!({"network": "ace", "id": "chan", "count": 1, "total": 4})
    );
}

#[test]
fn a_stalled_stream_that_ends_does_not_recover() {
    let ticks = diff_kinds(&[
        (StartPhase::Playing, true, 0),
        (StartPhase::Ended, false, 0),
    ]);
    let kinds: Vec<&str> = ticks[1].iter().map(|(kind, _)| *kind).collect();
    assert_eq!(kinds, vec!["stream_phase"]);
}

#[tokio::test(start_paused = true)]
async fn changes_right_after_the_first_snapshot_are_reported() {
    let (provider, manager, app, _probe) = setup();
    let control = provider.control("chan");
    manager.get_or_start("feed", "chan").await.unwrap();
    let mut feed = subscribe(&app, "?streams=feed:chan").await;
    let stream = feed.until("stream").await;
    assert_eq!(stream.data["peers"], json!([]));
    // Before the ticker's first tick: the subscriber's own snapshot is the starting point.
    control.add_peer(7);
    let joined = feed.until("peer_joined").await;
    assert_eq!(joined.data["peer"]["address"], "192.0.2.7:8621");
    manager.shutdown().await;
}

#[tokio::test]
async fn a_restarted_stream_is_not_compared_with_its_previous_session() {
    let (_, manager, _app, _probe) = setup();
    // Two distinct sessions stand in for one stream before and after a restart.
    let first = manager.get_or_start("feed", "before").await.unwrap();
    let second = manager.get_or_start("feed", "after").await.unwrap();
    let ticks = diff_across_restart(&first, &second);
    // The new session is a new starting point: no recovery from the old stall, and its peer
    // (same key, new address) is not the old one.
    assert!(ticks[1].is_empty(), "{:?}", ticks[1]);
    assert_eq!(
        ticks[2],
        vec![(
            "peer_dropped",
            json!({"network": "feed", "id": "chan", "address": "192.0.2.9:8621"})
        )]
    );
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn shutdown_ends_a_stalled_feed_without_draining_its_queue() {
    let (_, manager, app, probe) = setup();
    // Never read until after shutdown, with a full queue.
    let stalled = send_get(&app, "/events").await;
    tokio::time::sleep(SNAPSHOT_INTERVAL * (SUBSCRIBER_QUEUE as u32 / 2)).await;
    assert!(manager.shutdown().await);
    let mut feed = Reader::new(stalled);
    let next = tokio::time::timeout(Duration::from_secs(5), feed.next())
        .await
        .expect("the feed ended");
    assert!(next.is_none(), "{next:?}");
    drop(feed);
    assert_eq!(probe.connections(), 0);
}

#[tokio::test(start_paused = true)]
async fn no_snapshot_work_happens_without_subscribers() {
    let (_, manager, app, probe) = setup();
    manager.get_or_start("feed", "chan").await.unwrap();
    tokio::time::sleep(SNAPSHOT_INTERVAL * 10).await;
    assert_eq!(probe.ticks(), 0);
    assert!(!probe.ticker_running());

    let mut feed = subscribe(&app, "").await;
    feed.until("snapshot").await;
    feed.until("snapshot").await;
    feed.until("snapshot").await;
    assert!(probe.ticks() >= 2);
    drop(feed);
    // The forwarder notices the closed client, then the ticker finds nobody and exits.
    tokio::time::sleep(SNAPSHOT_INTERVAL * 3).await;
    assert_eq!(probe.subscribers(), 0);
    assert!(!probe.ticker_running());
    let ticks = probe.ticks();
    tokio::time::sleep(SNAPSHOT_INTERVAL * 10).await;
    assert_eq!(probe.ticks(), ticks);
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_stalled_subscriber_is_dropped_and_cannot_grow_engine_memory() {
    let (_, manager, app, probe) = setup();
    // Never read: like a client whose socket stopped draining.
    let stalled = send_get(&app, "/events").await;
    let bus = manager.events();
    for n in 0..(SUBSCRIBER_QUEUE * 20) {
        bus.publish("snapshot", crate::events::Scope::All, || json!({ "n": n }));
        assert!(bus.retained() <= crate::events::RING_CAPACITY);
        tokio::task::yield_now().await;
    }
    // The forwarder waits for room at most LAG_DEADLINE, then drops the subscriber.
    tokio::time::sleep(LAG_DEADLINE * 2).await;
    assert_eq!(probe.subscribers(), 0);
    assert!(!bus.has_subscribers());
    assert_eq!(bus.retained(), 0);
    // The open connection still counts towards the cap until the client closes it.
    assert_eq!(probe.connections(), 1);
    // Nothing more is queued for it: draining it yields one queue, then `lagged`.
    let mut feed = Reader::new(stalled);
    let mut frames = Vec::new();
    while let Some(message) = feed.next().await {
        frames.push(message);
    }
    assert!(frames.len() <= SUBSCRIBER_QUEUE + 1, "{}", frames.len());
    let last = frames.last().unwrap();
    assert_eq!(last.event, "lagged");
    assert_eq!(last.data, json!({"reason": "slow_consumer"}));
    let ids: Vec<u64> = frames.iter().map(|frame| frame.id.unwrap()).collect();
    assert!(ids.windows(2).all(|pair| pair[0] < pair[1]), "{ids:?}");
    drop(feed);
    assert_eq!(probe.connections(), 0);
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_subscriber_that_reads_too_slowly_is_dropped_by_batch_age() {
    let (provider, manager, app, probe) = setup();
    let names: Vec<String> = (0..4).map(|n| format!("slow{n}")).collect();
    for name in &names {
        manager.get_or_start("feed", name).await.unwrap();
        let control = provider.control(name);
        for last in 1..=8 {
            control.add_peer(last);
        }
    }
    let query: Vec<String> = names.iter().map(|name| format!("feed:{name}")).collect();
    let query = format!("?streams={}", query.join(","));
    // A neighbour that keeps reading must not be affected.
    let mut keeper = subscribe(&app, &query).await;
    let keeper = tokio::spawn(async move {
        loop {
            match keeper.next().await {
                Some(message) if message.event == "lagged" => return false,
                Some(_) => {}
                None => return true,
            }
        }
    });
    // Five frames per tick, one read every half deadline: never blocked for a whole deadline
    // on a full queue, but further behind every tick.
    let mut slow = subscribe(&app, &query).await;
    let bus = manager.events();
    let bound = LAG_DEADLINE.as_secs() as usize + 2;
    let mut lagged = false;
    for _ in 0..200 {
        tokio::time::sleep(LAG_DEADLINE / 2).await;
        assert!(bus.retained() <= bound, "ring holds {}", bus.retained());
        match slow.next().await {
            Some(message) if message.event == "lagged" => {
                lagged = true;
                break;
            }
            Some(_) => {}
            None => break,
        }
    }
    assert!(lagged, "the slow reader was never dropped");
    // Ending the response drops its queue, which stops its forwarder.
    tokio::time::sleep(SNAPSHOT_INTERVAL).await;
    assert_eq!(probe.subscribers(), 1);
    manager.shutdown().await;
    assert!(keeper.await.unwrap(), "the reading neighbour lagged");
}

#[tokio::test(start_paused = true)]
async fn a_reader_that_pauses_then_reads_slowly_is_dropped() {
    let (_, manager, app, probe) = setup();
    let mut feed = subscribe(&app, "").await;
    assert_eq!(feed.next().await.unwrap().event, "hello");
    // Pause, then read one message per two ticks: the client falls a little further behind on
    // every read, but its queue never fills, so the forwarder never waits for room. Without an
    // age check at write time it would be served ever staler messages forever.
    tokio::time::sleep(SNAPSHOT_INTERVAL * 2).await;
    let mut lagged = None;
    let mut served = 0;
    for _ in 0..SUBSCRIBER_QUEUE {
        match feed.next().await {
            Some(message) if message.event == "lagged" => {
                lagged = Some(message);
                break;
            }
            Some(_) => served += 1,
            None => break,
        }
        tokio::time::sleep(SNAPSHOT_INTERVAL * 2).await;
    }
    assert!(served > 0, "the reader was dropped before it fell behind");
    // Messages are published once per tick and read once per two, so the reader is past the
    // deadline after a few reads, long before its queue could fill.
    assert!(
        served < SUBSCRIBER_QUEUE / 2,
        "served {served} messages before lagged"
    );
    let lagged = lagged.expect("the slow reader was never dropped");
    assert_eq!(lagged.data, json!({"reason": "slow_consumer"}));
    assert!(feed.next().await.is_none());
    // Its forwarder stopped and released its place.
    tokio::time::sleep(SNAPSHOT_INTERVAL).await;
    assert_eq!(probe.subscribers(), 0);
    drop(feed);
    assert_eq!(probe.connections(), 0);
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_ticker_that_exits_leaves_a_new_seed_alone() {
    let (_, manager, _app, probe) = setup();
    probe.ensure_ticker();
    assert!(probe.ticker_running());
    // A subscriber seeds the diff while the ticker is about to find nobody and exit.
    probe.mark_diff();
    tokio::time::sleep(SNAPSHOT_INTERVAL * 2).await;
    assert!(!probe.ticker_running());
    assert!(probe.diff_marked(), "the exiting ticker wiped the seed");
    // Only starting a new ticker resets the diff; finding one running does not.
    probe.ensure_ticker();
    assert!(!probe.diff_marked());
    probe.mark_diff();
    probe.ensure_ticker();
    assert!(probe.diff_marked());
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_dead_ticker_is_replaced_for_existing_subscribers() {
    let (_, manager, app, probe) = setup();
    let mut feed = subscribe(&app, "").await;
    feed.until("snapshot").await;
    feed.until("snapshot").await;
    // Kill the ticker the way a panic would (its guard clears the running flag).
    probe.abort_ticker();
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(!probe.ticker_running());
    let dead = probe.ticks();
    let at = tokio::time::Instant::now();
    // No new subscriber: the forwarder notices the missing ticks and starts a ticker.
    loop {
        feed.until("snapshot").await;
        if probe.ticks() > dead {
            break;
        }
    }
    assert!(tokio::time::Instant::now() - at <= SNAPSHOT_INTERVAL * 4);
    assert!(probe.ticker_running());
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_dropped_subscriber_that_stays_open_still_counts_towards_the_cap() {
    let (_, manager, app, probe) = setup();
    let stalled = send_get(&app, "/events").await;
    let mut feeds = Vec::new();
    for _ in 1..MAX_SUBSCRIBERS {
        feeds.push(subscribe(&app, "").await);
    }
    // The first subscriber never reads: once a snapshot per tick fills its queue, it is
    // dropped, while the others keep reading.
    let deadline = tokio::time::Instant::now()
        + SNAPSHOT_INTERVAL * SUBSCRIBER_QUEUE as u32
        + LAG_DEADLINE * 2;
    while tokio::time::Instant::now() < deadline {
        for feed in &mut feeds {
            let message = feed.next().await.unwrap();
            assert_ne!(message.event, "lagged");
        }
    }
    assert_eq!(probe.subscribers(), MAX_SUBSCRIBERS - 1);
    assert_eq!(probe.connections(), MAX_SUBSCRIBERS);
    let refused = send_get(&app, "/events").await;
    assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
    drop(stalled);
    let mut again = subscribe(&app, "").await;
    again.until("snapshot").await;
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_reading_subscriber_survives_a_burst_larger_than_its_queue() {
    let (provider, manager, app, _probe) = setup();
    let names: Vec<String> = (0..MAX_STREAMS).map(|n| format!("s{n}")).collect();
    for name in &names {
        manager.get_or_start("feed", name).await.unwrap();
    }
    let query: Vec<String> = names.iter().map(|name| format!("feed:{name}")).collect();
    let mut feed = subscribe(&app, &format!("?streams={}", query.join(","))).await;
    // The second snapshot is the ticker's first tick: the baseline the diff compares with.
    feed.until("snapshot").await;
    feed.until("snapshot").await;
    // One tick: 70 peers join the first stream, the limit joins each other one.
    let burst = 70;
    for (n, name) in names.iter().enumerate() {
        let control = provider.control(name);
        let count = if n == 0 { burst } else { PEER_EVENT_LIMIT };
        for last in 1..=count {
            control.add_peer(last as u8);
        }
    }
    let expected_joins = PEER_EVENT_LIMIT * (MAX_STREAMS - 1);
    assert!(1 + MAX_STREAMS + 1 + expected_joins > SUBSCRIBER_QUEUE);
    let (mut joins, mut summaries) = (0, Vec::new());
    let mut last = 0;
    // One deadline for the whole expectation: snapshots alone must not keep it waiting.
    tokio::time::timeout(Duration::from_secs(30), async {
        while joins < expected_joins || summaries.is_empty() {
            let message = feed.next().await.unwrap();
            assert_ne!(message.event, "lagged");
            assert!(message.id.unwrap() > last);
            last = message.id.unwrap();
            match message.event.as_str() {
                "peer_joined" => joins += 1,
                "peers_changed" => summaries.push(message.data),
                _ => {}
            }
        }
    })
    .await
    .expect("the burst's peer events never arrived");
    assert_eq!(joins, expected_joins);
    assert_eq!(
        summaries,
        vec![json!({"network": "feed", "id": "s0", "joined": burst, "dropped": 0})]
    );
    // It keeps receiving afterwards.
    feed.until("snapshot").await;
    feed.until("snapshot").await;
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn many_subscribers_naming_distinct_streams_do_not_lag() {
    let (_, manager, app, probe) = setup();
    let mut feeds = Vec::new();
    for sub in 0..MAX_SUBSCRIBERS {
        let query: Vec<String> = (0..MAX_STREAMS)
            .map(|n| format!("feed:s{sub}x{n}"))
            .collect();
        feeds.push(subscribe(&app, &format!("?streams={}", query.join(","))).await);
    }
    tokio::time::timeout(Duration::from_secs(60), async {
        for _ in 0..4 {
            for feed in &mut feeds {
                let mut streams = 0;
                loop {
                    let message = feed.next().await.unwrap();
                    assert_ne!(message.event, "lagged");
                    match message.event.as_str() {
                        "stream" => streams += 1,
                        "snapshot" if streams > 0 => panic!("a stream message is missing"),
                        _ => {}
                    }
                    if streams == MAX_STREAMS {
                        break;
                    }
                }
            }
            assert!(manager.events().retained() <= crate::events::RING_CAPACITY);
        }
    })
    .await
    .expect("stream messages never arrived");
    assert_eq!(probe.subscribers(), MAX_SUBSCRIBERS);
    manager.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ids_increase_for_subscribers_joining_while_events_are_published() {
    let (_, manager, app, _probe) = setup();
    let mut keeper = subscribe(&app, "").await;
    keeper.until("snapshot").await;
    let bus_manager = manager.clone();
    let publisher = tokio::spawn(async move {
        for n in 0u64..1_000_000 {
            bus_manager
                .events()
                .publish("probe", crate::events::Scope::All, || json!({ "n": n }));
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
    });
    for _ in 0..100 {
        let mut feed = subscribe(&app, "").await;
        let mut last = 0;
        for _ in 0..10 {
            let message = tokio::time::timeout(Duration::from_secs(10), feed.next())
                .await
                .unwrap()
                .unwrap();
            assert_ne!(message.event, "lagged");
            let id = message.id.unwrap();
            assert!(id > last, "id {id} after {last}");
            last = id;
        }
    }
    publisher.abort();
    drop(keeper);
    manager.shutdown().await;
}

#[tokio::test]
async fn a_panicking_ticker_clears_its_running_flag() {
    let (_, manager, _app, probe) = setup();
    assert!(probe.spawn_panicking_ticker().await.is_err());
    assert!(!probe.ticker_running());
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn subscribers_are_bounded_and_a_closed_slot_is_reused() {
    let (_, manager, app, probe) = setup();
    let mut feeds = Vec::new();
    for _ in 0..MAX_SUBSCRIBERS {
        feeds.push(subscribe(&app, "").await);
    }
    let refused = send_get(&app, "/events").await;
    assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(refused.headers()[axum::http::header::RETRY_AFTER], "5");
    assert_eq!(response_json(refused).await["error"]["code"], "capacity");
    feeds.pop();
    tokio::time::sleep(SNAPSHOT_INTERVAL * 2).await;
    assert_eq!(probe.subscribers(), MAX_SUBSCRIBERS - 1);
    let mut again = subscribe(&app, "").await;
    again.until("snapshot").await;
    manager.shutdown().await;
}

#[tokio::test]
async fn bad_stream_lists_are_refused() {
    let (_, manager, app, _probe) = setup();
    for query in ["?streams=nocolon", "?streams=:chan", "?streams=ace:ih:zz"] {
        let response = send_get(&app, format!("/events{query}")).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{query}");
        assert_eq!(
            response_json(response).await["error"]["code"],
            "invalid_stream"
        );
    }
    let too_long = format!(
        "/events?streams=feed:{}",
        "x".repeat(MAX_STREAM_ID_BYTES + 1)
    );
    let response = send_get(&app, too_long).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let many: Vec<String> = (0..=MAX_STREAMS).map(|n| format!("feed:s{n}")).collect();
    let response = send_get(&app, format!("/events?streams={}", many.join(","))).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        response_json(response).await["error"]["code"],
        "too_many_streams"
    );
    // Duplicates and a bare content id normalize to one native key.
    let mut feed = subscribe(
        &app,
        "?streams=ace:0123456789abcdef0123456789abcdef01234567,ace:cid:0123456789ABCDEF0123456789abcdef01234567",
    )
    .await;
    let hello = feed.until("hello").await;
    assert_eq!(
        hello.data["streams"],
        json!([{"network": "ace", "id": "cid:0123456789abcdef0123456789abcdef01234567"}])
    );
    manager.shutdown().await;
}

#[tokio::test]
async fn a_long_transport_url_playback_id_can_be_named() {
    let (_, manager, app, _probe) = setup();
    let url = format!("https://example.com/live.acelive?token={}", "a".repeat(400));
    let id = crate::transport_url::encode_transport_url(&url).unwrap();
    assert!(id.len() > 512);
    let mut feed = subscribe(&app, &format!("?streams=ace:{id}")).await;
    let hello = feed.until("hello").await;
    assert_eq!(hello.data["streams"], json!([{"network": "ace", "id": id}]));
    manager.shutdown().await;
}

#[tokio::test]
async fn closed_responses_whose_entries_linger_still_count_towards_the_cap() {
    let (_, manager, _app, probe) = setup();
    assert!(!probe.admits_over_lingering_entries());
    assert_eq!(probe.subscribers(), 0);
    manager.shutdown().await;
}

#[tokio::test]
async fn shutdown_ends_open_feeds_and_refuses_new_ones() {
    let (_, manager, app, _probe) = setup();
    let mut feed = subscribe(&app, "").await;
    feed.until("snapshot").await;
    assert!(manager.shutdown().await);
    tokio::time::timeout(Duration::from_secs(5), async {
        while feed.next().await.is_some() {}
    })
    .await
    .expect("the feed ended");
    let response = send_get(&app, "/events").await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response_json(response).await["error"]["code"],
        "shutting_down"
    );
}

#[tokio::test]
async fn the_host_guard_covers_the_feed() {
    let (_, manager, app, _probe) = setup();
    let app = crate::http::host_guard::layer(
        app,
        crate::http::host_guard::AllowedHosts::parse("outpace.example.com").unwrap(),
        crate::http::host_guard::HostCheck::Default,
    );
    let response = app
        .clone()
        .oneshot(get_request("/events", Some("attacker.example:6878")))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    manager.shutdown().await;
}

#[tokio::test]
async fn native_hls_playback_is_listed_as_an_hls_output() {
    let st = fixture_state(0);
    let app = router(st.clone());
    wait_for_hls_playlist(&app, "/streams/fix/chan.m3u8").await;
    let status = response_json(send_get(&app, "/streams/fix/chan/status").await).await;
    assert_eq!(status["outputs"], json!(["hls"]), "{status}");
    assert!(status["cushion"]["hls"]["retained_ms"].as_u64().unwrap() > 0);
    st.manager.shutdown().await;
}

/// The stream log's kinds and entries for `feed:chan`, read the way the log route reads them.
fn log_entries(manager: &StreamManager) -> Vec<serde_json::Value> {
    manager
        .stream_log("feed", "chan", 0)
        .expect("a log")
        .entries_json()
}

fn log_kinds(manager: &StreamManager) -> Vec<String> {
    log_entries(manager)
        .iter()
        .map(|entry| entry["type"].as_str().unwrap().to_owned())
        .collect()
}

/// Let the log's sampler take one more sample.
async fn next_sample(manager: &StreamManager) {
    let (_, before) = manager.stream_logs().sampler_probe();
    tokio::time::sleep(crate::stream_log::SAMPLE_INTERVAL).await;
    for _ in 0..100 {
        if manager.stream_logs().sampler_probe().1 > before {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("the sampler took no sample");
}

#[tokio::test(start_paused = true)]
async fn the_stream_log_records_events_without_any_feed_subscriber() {
    let (provider, manager, _app, probe) = setup();
    let control = provider.control("chan");
    let session = manager.get_or_start("feed", "chan").await.unwrap();
    next_sample(&manager).await;
    assert_eq!(
        log_kinds(&manager),
        ["stream_started"],
        "connecting, as at start"
    );

    control.add_peer(7);
    next_sample(&manager).await;
    control.send_media();
    for _ in 0..100 {
        if session.output_started() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(session.output_started());
    next_sample(&manager).await;
    control.reconnects.store(2, Ordering::Relaxed);
    next_sample(&manager).await;
    control.drop_peers();
    next_sample(&manager).await;
    // A peer that joins and drops between two samples is still logged.
    control.add_peer(8);
    control.drop_peers();
    next_sample(&manager).await;

    assert_eq!(probe.subscribers(), 0);
    assert!(!probe.ticker_running(), "the event feed never ran");
    let entries = log_entries(&manager);
    let kinds = log_kinds(&manager);
    assert_eq!(
        kinds,
        [
            "stream_started",
            "stream_phase",
            "peer_joined",
            "stream_phase",
            "upstream_reconnect",
            "peer_dropped",
            "peer_joined",
            "peer_dropped"
        ],
        "{entries:?}"
    );
    assert_eq!(entries[1]["phase"], "buffering");
    assert_eq!(entries[1]["previous"], "connecting");
    assert_eq!(entries[2]["address"], "192.0.2.7:8621");
    assert_eq!(entries[3]["phase"], "playing");
    assert_eq!(entries[4]["count"], 2);
    assert_eq!(entries[4]["total"], 2);
    assert_eq!(entries[7]["address"], "192.0.2.8:8621");
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn the_stream_log_and_the_feed_record_each_event_once() {
    let (provider, manager, app, _probe) = setup();
    let control = provider.control("chan");
    let mut feed = subscribe(&app, "?streams=feed:chan").await;
    feed.until("snapshot").await;
    manager.get_or_start("feed", "chan").await.unwrap();
    // Let one tick record the session before changing it.
    feed.until("stream").await;
    feed.until("stream").await;
    control.reconnects.store(1, Ordering::Relaxed);
    feed.until("upstream_reconnect").await;
    next_sample(&manager).await;
    next_sample(&manager).await;
    let kinds = log_kinds(&manager);
    assert_eq!(
        kinds
            .iter()
            .filter(|kind| *kind == "upstream_reconnect")
            .count(),
        1,
        "{kinds:?}"
    );
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn the_log_sampler_runs_only_while_a_stream_runs() {
    let (_provider, manager, _app, _probe) = setup();
    let logs = manager.stream_logs();
    assert_eq!(logs.sampler_probe(), (false, 0), "idle engine, no sampler");

    manager.get_or_start("feed", "chan").await.unwrap();
    assert!(logs.sampler_probe().0);
    next_sample(&manager).await;

    assert!(manager.stop("feed", "chan").await);
    for _ in 0..100 {
        if !logs.sampler_probe().0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(!logs.sampler_probe().0, "the last stop ends the sampler");
    let (_, samples) = logs.sampler_probe();
    tokio::time::sleep(crate::stream_log::SAMPLE_INTERVAL * 3).await;
    assert_eq!(
        logs.sampler_probe(),
        (false, samples),
        "nothing runs while idle"
    );

    // The next stream starts a new sampler, and a stop and start in quick succession keep one.
    manager.get_or_start("feed", "other").await.unwrap();
    assert!(manager.stop("feed", "other").await);
    manager.get_or_start("feed", "third").await.unwrap();
    assert!(logs.sampler_probe().0);
    next_sample(&manager).await;
    assert!(logs.sampler_probe().0);
    assert_eq!(
        logs.live_samplers(),
        (1, 1),
        "one sampler alive, and never two at once"
    );

    manager.shutdown().await;
    for _ in 0..100 {
        if !logs.sampler_probe().0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(!logs.sampler_probe().0, "shutdown ends the sampler");
    for _ in 0..100 {
        if logs.live_samplers().0 == 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(logs.live_samplers(), (0, 1));
}

#[tokio::test(start_paused = true)]
async fn a_stop_logs_what_changed_since_the_last_sample() {
    let (provider, manager, _app, _probe) = setup();
    let control = provider.control("chan");
    manager.get_or_start("feed", "chan").await.unwrap();
    control.add_peer(7);
    next_sample(&manager).await;
    assert_eq!(
        log_kinds(&manager),
        ["stream_started", "stream_phase", "peer_joined"]
    );
    // The last peer drops, and the stream stops before the sampler's next sample.
    control.drop_peers();
    assert!(manager.stop("feed", "chan").await);
    let entries = log_entries(&manager);
    assert_eq!(
        log_kinds(&manager),
        [
            "stream_started",
            "stream_phase",
            "peer_joined",
            "stream_phase",
            "peer_dropped",
            "stream_stopped"
        ],
        "{entries:?}"
    );
    assert_eq!(entries[3]["phase"], "connecting");
    assert_eq!(entries[3]["previous"], "buffering");
    assert_eq!(entries[4]["address"], "192.0.2.7:8621");
    manager.shutdown().await;
}
