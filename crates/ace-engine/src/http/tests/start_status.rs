//! Native start `phase` on the status route and typed failure codes on start-route bodies.
use super::*;
use crate::provider::StatsReader;
use crate::start_failure::ProviderStartFailure;
use crate::start_status::StartProgress;
use std::sync::atomic::AtomicU32;
use tokio::sync::Notify;

/// Fails every open with the error its id names.
struct FailingProvider;

#[async_trait]
impl StreamProvider for FailingProvider {
    fn network(&self) -> &'static str {
        "fail"
    }
    async fn open(&self, id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        Err(match id {
            "no-peers" => ProviderError::NoPeers("synthetic discovery diagnostic".into()),
            "network" => ProviderError::Network("synthetic catalog diagnostic".into()),
            "capacity" => ProviderError::CapacityExhausted,
            "protected" => ProviderError::ProtectedContent,
            "invalid-protection" => ProviderError::InvalidProtection,
            "unresolvable" => ProviderError::Unresolvable("synthetic user-facing reason".into()),
            "not-found" => ProviderError::NotFound,
            "resolver-busy" => ProviderError::ResolverBusy("synthetic resolver diagnostic".into()),
            "catalog-unreachable" => {
                ProviderError::UnresolvableNetwork("synthetic catalog diagnostic".into())
            }
            _ => ProviderError::Backend("synthetic backend diagnostic".into()),
        })
    }
    // Offline refusal before any open, as a bare infohash without a descriptor gets (#164).
    fn check_openable(&self, id: &str) -> Result<(), ProviderError> {
        match id {
            "refused" => Err(ProviderError::Unresolvable("synthetic refusal".into())),
            _ => Ok(()),
        }
    }
}

fn app_state(provider: Arc<dyn StreamProvider>) -> AppState {
    let mut registry = ProviderRegistry::new();
    let network = provider.network();
    registry.register(provider);
    AppState {
        peer_policy: Default::default(),
        manager: StreamManager::new(registry),
        networks: vec![network.into()],
        resolve_content_ids_in_getstream: false,
        ace_sessions: Arc::new(AceSessionStore::default()),
        experimental_ace_compat: false,
        search: None,
        origin_hls: None,
        hls_as_ts: None,
        broadcasts: None,
    }
}

async fn json_body(response: Response) -> serde_json::Value {
    response_json_limited(response, 1 << 16).await
}

#[tokio::test]
async fn native_start_failures_return_typed_json_and_status_retains_them() {
    let cases = [
        ("no-peers", StatusCode::NOT_FOUND, "no_peers"),
        ("network", StatusCode::NOT_FOUND, "network"),
        ("backend", StatusCode::NOT_FOUND, "internal"),
        ("not-found", StatusCode::NOT_FOUND, "not_found"),
        // Typed codes with the statuses of `Backend` and `Unresolvable` respectively.
        ("resolver-busy", StatusCode::NOT_FOUND, "capacity"),
        (
            "catalog-unreachable",
            StatusCode::UNPROCESSABLE_ENTITY,
            "network",
        ),
        ("capacity", StatusCode::SERVICE_UNAVAILABLE, "capacity"),
        ("protected", StatusCode::UNPROCESSABLE_ENTITY, "protected"),
        (
            "invalid-protection",
            StatusCode::UNPROCESSABLE_ENTITY,
            "protected",
        ),
        (
            "unresolvable",
            StatusCode::UNPROCESSABLE_ENTITY,
            "unresolvable",
        ),
    ];
    for suffix in [".ts", ".m3u8", ""] {
        let app = router(app_state(Arc::new(FailingProvider)));
        for (id, status, code) in cases {
            let response = send_get(&app, &format!("/streams/fail/{id}{suffix}")).await;
            assert_eq!(response.status(), status, "{id}{suffix}");
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                "application/json",
                "{id}{suffix}"
            );
            if status == StatusCode::SERVICE_UNAVAILABLE {
                assert_eq!(response.headers()[header::RETRY_AFTER], "1");
            }
            let body = json_body(response).await;
            assert_eq!(body["error"]["code"], code, "{id}{suffix}: {body}");
            let message = body["error"]["message"].as_str().unwrap();
            assert!(!message.contains("diagnostic"), "{id}{suffix}: {message}");

            // The failure outlives the (never created) session on the status route.
            let response = send_get(&app, &format!("/streams/fail/{id}/status")).await;
            assert_eq!(response.status(), StatusCode::OK, "{id}");
            let status_body = json_body(response).await;
            assert_eq!(status_body["phase"], "failed", "{id}: {status_body}");
            assert_eq!(status_body["error"], body["error"], "{id}");
            assert_eq!(status_body["peers"], 0);
            assert_eq!(status_body["clients"], 0);
            assert_eq!(status_body["client_list"], json!([]));
            assert_eq!(status_body["network"], "fail");
            assert_eq!(status_body["id"], id);
        }
    }
    let app = router(app_state(Arc::new(FailingProvider)));
    let response = send_get(&app, "/streams/fail/unresolvable.ts").await;
    assert_eq!(
        json_body(response).await["error"]["message"],
        "synthetic user-facing reason"
    );
}

#[tokio::test]
async fn an_offline_refusal_before_open_is_retained_on_status() {
    for suffix in [".ts", ".m3u8", ""] {
        let app = router(app_state(Arc::new(FailingProvider)));
        let response = send_get(&app, &format!("/streams/fail/refused{suffix}")).await;
        assert_eq!(
            response.status(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "{suffix}"
        );
        assert_eq!(
            json_body(response).await["error"]["code"],
            "unresolvable",
            "{suffix}"
        );
        let response = send_get(&app, "/streams/fail/refused/status").await;
        assert_eq!(response.status(), StatusCode::OK, "{suffix}");
        let body = json_body(response).await;
        assert_eq!(body["phase"], "failed", "{suffix}: {body}");
        assert_eq!(body["error"]["code"], "unresolvable", "{suffix}: {body}");
        assert_eq!(body["error"]["message"], "synthetic refusal", "{suffix}");
    }
}

/// Opens sources whose audio normalization has already failed, before any output.
struct NormalizationFailedProvider;

struct NormalizationFailedSource(crate::audio_normalize::PlaybackStateHandle);

#[async_trait]
impl TsSource for NormalizationFailedSource {
    async fn next(&mut self) -> Option<Bytes> {
        std::future::pending().await
    }
    fn stats(&self) -> SourceStats {
        SourceStats::default()
    }
    fn playback_state(&self) -> Option<crate::audio_normalize::PlaybackStateHandle> {
        Some(self.0.clone())
    }
}

#[async_trait]
impl StreamProvider for NormalizationFailedProvider {
    fn network(&self) -> &'static str {
        "norm"
    }
    async fn open(&self, id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        use crate::audio_normalize::{Failure, PlaybackPublisher};
        let (publisher, handle) = PlaybackPublisher::new();
        assert!(publisher.begin_generation(1));
        let reason = if id == "admission" {
            Failure::Admission
        } else {
            Failure::ChildExit
        };
        assert!(publisher.fail(1, reason));
        Ok(Box::new(NormalizationFailedSource(handle)))
    }
}

#[tokio::test]
async fn a_session_whose_normalization_failed_before_output_reports_failed() {
    let state = app_state(Arc::new(NormalizationFailedProvider));
    let app = router(state.clone());
    for (id, code, message) in [
        (
            "child",
            "internal",
            "audio normalization failed: child_exit",
        ),
        ("admission", "capacity", "audio conversion capacity reached"),
    ] {
        state.manager.get_or_start("norm", id).await.unwrap();
        let response = send_get(&app, &format!("/streams/norm/{id}/status")).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = json_body(response).await;
        assert_eq!(body["phase"], "failed", "{id}: {body}");
        assert_eq!(body["error"]["code"], code, "{id}: {body}");
        assert_eq!(body["error"]["message"], message, "{id}: {body}");
        assert_eq!(body["normalization"]["state"], "failed", "{id}: {body}");
    }
}

#[tokio::test]
async fn unknown_network_start_is_typed_not_found_and_leaves_no_status() {
    let app = router(app_state(Arc::new(FailingProvider)));
    for path in ["/streams/nope/x.ts", "/streams/nope/x.m3u8"] {
        let response = send_get(&app, path).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
        assert_eq!(json_body(response).await["error"]["code"], "not_found");
    }
    let response = send_get(&app, "/streams/nope/x/status").await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn vod_failures_return_typed_json_with_unchanged_statuses() {
    let app = router(state());
    let response = send_get(&app, "/vod/nope/x").await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(json_body(response).await["error"]["code"], "not_found");
    // The test network has no VOD path: an internal failure, still a 502.
    let response = send_get(&app, "/vod/test/x").await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    assert_eq!(json_body(response).await["error"]["code"], "internal");
}

/// Opens in controlled steps so each phase can be observed.
struct GatedProvider {
    entered: Notify,
    resolve: Notify,
    resolved: Notify,
    open: Notify,
    emit: Arc<Notify>,
    peers: Arc<AtomicU32>,
    /// When set, the open fails with `NoPeers` once released instead of opening a source.
    fail: std::sync::atomic::AtomicBool,
}

struct GatedSource {
    emit: Arc<Notify>,
    peers: Arc<AtomicU32>,
    sent: bool,
}

#[async_trait]
impl TsSource for GatedSource {
    async fn next(&mut self) -> Option<Bytes> {
        if self.sent {
            return std::future::pending().await;
        }
        self.emit.notified().await;
        self.sent = true;
        Some(Bytes::copy_from_slice(&FIXTURE[..188 * 4]))
    }
    fn stats(&self) -> SourceStats {
        PeerStats(self.peers.clone()).snapshot()
    }
    // Live counters, as the swarm source publishes them before any media arrives.
    fn stats_handle(&self) -> Option<crate::provider::StatsHandle> {
        Some(Arc::new(PeerStats(self.peers.clone())))
    }
}

struct PeerStats(Arc<AtomicU32>);

impl crate::provider::StatsReader for PeerStats {
    fn snapshot(&self) -> SourceStats {
        SourceStats {
            peers: self.0.load(Ordering::SeqCst),
            ..SourceStats::default()
        }
    }
}

#[async_trait]
impl StreamProvider for GatedProvider {
    fn network(&self) -> &'static str {
        "gate"
    }
    async fn open(&self, id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        self.open_with_progress(id, StartProgress::none())
            .await
            .map_err(ProviderError::from)
    }
    async fn open_with_progress(
        &self,
        _id: &str,
        progress: StartProgress,
    ) -> Result<Box<dyn TsSource>, ProviderStartFailure> {
        self.entered.notify_one();
        self.resolve.notified().await;
        progress.resolved();
        self.resolved.notify_one();
        self.open.notified().await;
        if self.fail.load(Ordering::SeqCst) {
            return Err(ProviderStartFailure::new(
                crate::start_failure::StartFailureKind::Discovery,
                ProviderError::NoPeers("synthetic discovery diagnostic".into()),
            ));
        }
        Ok(Box::new(GatedSource {
            emit: self.emit.clone(),
            peers: self.peers.clone(),
            sent: false,
        }))
    }
}

async fn phase(app: &Router) -> (StatusCode, serde_json::Value) {
    let response = send_get(app, "/streams/gate/chan/status").await;
    let status = response.status();
    if status != StatusCode::OK {
        return (status, serde_json::Value::Null);
    }
    let body = json_body(response).await;
    (status, body["phase"].clone())
}

#[tokio::test]
async fn status_reports_each_phase_from_the_start_request_through_playing() {
    let provider = Arc::new(GatedProvider {
        entered: Notify::new(),
        resolve: Notify::new(),
        resolved: Notify::new(),
        open: Notify::new(),
        emit: Arc::new(Notify::new()),
        peers: Arc::new(AtomicU32::new(0)),
        fail: Default::default(),
    });
    let state = app_state(provider.clone());
    let app = router(state.clone());
    assert_eq!(
        phase(&app).await.0,
        StatusCode::NOT_FOUND,
        "nothing started"
    );

    let request = tokio::spawn({
        let app = app.clone();
        async move { send_get(&app, "/streams/gate/chan.ts").await }
    });
    provider.entered.notified().await;
    assert_eq!(phase(&app).await, (StatusCode::OK, json!("resolving")));

    provider.resolve.notify_one();
    provider.resolved.notified().await;
    assert_eq!(phase(&app).await, (StatusCode::OK, json!("connecting")));

    provider.open.notify_one();
    let response = request.await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    // A session without peers is still connecting; the record of the attempt is gone.
    assert_eq!(phase(&app).await, (StatusCode::OK, json!("connecting")));
    assert!(state.manager.start_status("gate", "chan").is_none());

    provider.peers.store(1, Ordering::SeqCst);
    assert_eq!(phase(&app).await, (StatusCode::OK, json!("buffering")));

    provider.emit.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        while phase(&app).await.1 != json!("playing") {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("first media output reaches playing");
    let body = json_body(send_get(&app, "/streams/gate/chan/status").await).await;
    assert!(body["error"].is_null(), "{body}");
    assert_eq!(body["peers"], 1);
    drop(response);
    state.manager.shutdown().await;
}

#[tokio::test]
async fn cancelled_start_leaves_no_status_record() {
    let provider = Arc::new(GatedProvider {
        entered: Notify::new(),
        resolve: Notify::new(),
        resolved: Notify::new(),
        open: Notify::new(),
        emit: Arc::new(Notify::new()),
        peers: Arc::new(AtomicU32::new(0)),
        fail: Default::default(),
    });
    let state = app_state(provider.clone());
    let app = router(state.clone());
    let request = tokio::spawn({
        let app = app.clone();
        async move { send_get(&app, "/streams/gate/chan.ts").await }
    });
    provider.entered.notified().await;
    assert_eq!(phase(&app).await, (StatusCode::OK, json!("resolving")));
    // Stop fences the pending generation; the provider then finishes its (abandoned) open.
    let _ = state.manager.stop("gate", "chan").await;
    provider.resolve.notify_one();
    provider.open.notify_one();
    let _ = request.await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while state.manager.start_status("gate", "chan").is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("a cancelled start drops its record");
    assert_eq!(phase(&app).await.0, StatusCode::NOT_FOUND);
    state.manager.shutdown().await;
}

/// A stop during the open fences the start; a provider error that arrives afterwards (here
/// `NoPeers`) must not be recorded as a failed start on the status route.
#[tokio::test]
async fn a_provider_error_after_stop_leaves_no_status_record() {
    for suffix in [".ts", ".m3u8"] {
        let provider = Arc::new(GatedProvider {
            entered: Notify::new(),
            resolve: Notify::new(),
            resolved: Notify::new(),
            open: Notify::new(),
            emit: Arc::new(Notify::new()),
            peers: Arc::new(AtomicU32::new(0)),
            fail: true.into(),
        });
        let state = app_state(provider.clone());
        let app = router(state.clone());
        let request = tokio::spawn({
            let app = app.clone();
            let path = format!("/streams/gate/chan{suffix}");
            async move { send_get(&app, &path).await }
        });
        provider.entered.notified().await;
        assert_eq!(
            phase(&app).await,
            (StatusCode::OK, json!("resolving")),
            "{suffix}"
        );
        let _ = state.manager.stop("gate", "chan").await;
        provider.resolve.notify_one();
        provider.open.notify_one();
        let _ = request.await;
        assert!(
            state.manager.start_status("gate", "chan").is_none(),
            "{suffix}: {:?}",
            state.manager.start_status("gate", "chan")
        );
        assert_eq!(phase(&app).await.0, StatusCode::NOT_FOUND, "{suffix}");
        state.manager.shutdown().await;
    }
}

/// Opens sources that publish one chunk, then stay open until `end` is notified and end.
struct EndingProvider {
    end: Arc<Notify>,
}

struct EndingSource {
    end: Arc<Notify>,
    sent: bool,
}

#[async_trait]
impl TsSource for EndingSource {
    async fn next(&mut self) -> Option<Bytes> {
        if !self.sent {
            self.sent = true;
            return Some(Bytes::copy_from_slice(&FIXTURE[..188 * 4]));
        }
        self.end.notified().await;
        None
    }
    fn stats(&self) -> SourceStats {
        SourceStats::default()
    }
}

#[async_trait]
impl StreamProvider for EndingProvider {
    fn network(&self) -> &'static str {
        "end"
    }
    async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        Ok(Box::new(EndingSource {
            end: self.end.clone(),
            sent: false,
        }))
    }
}

async fn status_of(app: &Router, id: &str) -> (StatusCode, serde_json::Value) {
    let response = send_get(app, &format!("/streams/end/{id}/status")).await;
    let status = response.status();
    if status != StatusCode::OK {
        return (status, serde_json::Value::Null);
    }
    (status, json_body(response).await)
}

async fn wait_for_phase(app: &Router, id: &str, phase: &str) -> serde_json::Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (_, body) = status_of(app, id).await;
            if body["phase"] == phase {
                return body;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{id} reaches {phase}"))
}

#[tokio::test]
async fn status_reports_output_liveness_and_why_a_session_ended() {
    let provider = Arc::new(EndingProvider {
        end: Arc::new(Notify::new()),
    });
    let state = app_state(provider.clone());
    let app = router(state.clone());

    // Playing: liveness is reported, nothing has ended.
    state.manager.get_or_start("end", "eof").await.unwrap();
    let body = wait_for_phase(&app, "eof", "playing").await;
    assert!(body["idle_ms"].is_u64(), "{body}");
    assert_eq!(body["stalled"], false, "{body}");
    assert!(body["reason"].is_null(), "{body}");
    assert!(body["error"].is_null(), "{body}");

    // The source ends while the session is still in the manager: `ended`, not `playing`.
    provider.end.notify_one();
    let body = wait_for_phase(&app, "eof", "ended").await;
    assert_eq!(body["reason"], "source_ended", "{body}");
    assert_eq!(body["stalled"], false, "{body}");

    // Once retired, the end is still reported (with the reason) instead of a bare 404.
    state.manager.reap_idle_at(Instant::now()).await;
    assert!(state.manager.get("end", "eof").await.is_none());
    let (status, body) = status_of(&app, "eof").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["phase"], "ended", "{body}");
    assert_eq!(body["reason"], "source_ended", "{body}");
    assert!(body["error"].is_null(), "{body}");
    assert!(body["idle_ms"].is_null(), "{body}");
    assert_eq!(body["stalled"], false, "{body}");
    assert_eq!(body["clients"], 0);

    // A session retired after its last client left, with its source still open.
    state.manager.get_or_start("end", "idle").await.unwrap();
    wait_for_phase(&app, "idle", "playing").await;
    state.manager.reap_idle_at(Instant::now()).await;
    let (status, body) = status_of(&app, "idle").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["phase"], "ended", "{body}");
    assert_eq!(body["reason"], "idle", "{body}");

    // An operator stop.
    state.manager.get_or_start("end", "stop").await.unwrap();
    wait_for_phase(&app, "stop", "playing").await;
    let response = app
        .clone()
        .oneshot(
            Request::delete("/streams/end/stop")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let body = wait_for_phase(&app, "stop", "ended").await;
    assert_eq!(body["reason"], "stopped", "{body}");

    // A new start replaces the record: the running session answers again.
    state.manager.get_or_start("end", "stop").await.unwrap();
    let body = wait_for_phase(&app, "stop", "playing").await;
    assert!(body["reason"].is_null(), "{body}");
    state.manager.shutdown().await;
}

#[tokio::test]
async fn a_session_retired_after_normalization_failed_reports_failed() {
    let state = app_state(Arc::new(NormalizationFailedProvider));
    let app = router(state.clone());
    state.manager.get_or_start("norm", "child").await.unwrap();
    state.manager.reap_idle_at(Instant::now()).await;
    assert!(state.manager.get("norm", "child").await.is_none());
    let response = send_get(&app, "/streams/norm/child/status").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["phase"], "failed", "{body}");
    assert_eq!(body["error"]["code"], "internal", "{body}");
    assert!(body["reason"].is_null(), "{body}");
}

#[tokio::test]
async fn engine_shutdown_leaves_a_stopped_record_for_status_readers() {
    let provider = Arc::new(EndingProvider {
        end: Arc::new(Notify::new()),
    });
    let state = app_state(provider);
    let app = router(state.clone());
    state.manager.get_or_start("end", "shut").await.unwrap();
    wait_for_phase(&app, "shut", "playing").await;
    // A status read racing shutdown either sees the session or its end record, never 404.
    let reader = tokio::spawn({
        let app = app.clone();
        async move {
            let mut seen = Vec::new();
            for _ in 0..200 {
                let (status, body) = status_of(&app, "shut").await;
                seen.push((status, body["phase"].clone()));
                tokio::task::yield_now().await;
            }
            seen
        }
    });
    assert!(state.manager.shutdown().await);
    for (status, phase) in reader.await.unwrap() {
        assert_eq!(status, StatusCode::OK, "{phase}");
    }
    let (status, body) = status_of(&app, "shut").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["phase"], "ended", "{body}");
    assert_eq!(body["reason"], "stopped", "{body}");
}

/// A live source with one connected upstream, as the swarm provider reports it (#700).
struct PeerListProvider;
struct PeerListSource(Arc<PeerListStats>);
struct PeerListStats {
    table: ace_swarm::live_session::PeerTable,
    _peer: ace_swarm::live_session::SyntheticPeer,
    piece_window: ace_swarm::live_session::PieceWindowCell,
}

impl StatsReader for PeerListStats {
    fn snapshot(&self) -> SourceStats {
        SourceStats {
            peers: 1,
            ..SourceStats::default()
        }
    }
    fn peers(&self) -> Vec<crate::provider::PeerStatsRow> {
        self.table
            .snapshot()
            .into_iter()
            .map(|peer| crate::provider::PeerStatsRow {
                peer,
                download_rate: 7,
                upload_rate: 3,
                has_percent: Some(100.0 / 3.0),
            })
            .collect()
    }
    fn piece_window(&self) -> Option<ace_swarm::live_session::PieceWindowCell> {
        Some(self.piece_window.clone())
    }
}

#[async_trait]
impl TsSource for PeerListSource {
    async fn next(&mut self) -> Option<Bytes> {
        std::future::pending().await
    }
    fn stats(&self) -> SourceStats {
        self.0.snapshot()
    }
    fn stats_handle(&self) -> Option<crate::provider::StatsHandle> {
        Some(self.0.clone())
    }
}

#[async_trait]
impl StreamProvider for PeerListProvider {
    fn network(&self) -> &'static str {
        "peerlist"
    }
    async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        let table = ace_swarm::live_session::PeerTable::new();
        let peer = table.register_synthetic(
            std::net::SocketAddrV4::new([192, 0, 2, 9].into(), 8621),
            4,
            9,
            ace_swarm::live_session::PeerClient {
                version: Some((1 << 53) + 1),
                platform: None,
            },
        );
        peer.add_downloaded(1500);
        Ok(Box::new(PeerListSource(Arc::new(PeerListStats {
            table,
            _peer: peer,
            piece_window: ace_swarm::live_session::PieceWindowCell::new(),
        }))))
    }
}

#[tokio::test]
async fn peers_route_lists_connected_peers_separately_from_status() {
    let state = app_state(Arc::new(PeerListProvider));
    let app = router(state.clone());
    let response = send_get(&app, "/streams/peerlist/chan/peers").await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND, "no session yet");

    state
        .manager
        .get_or_start("peerlist", "chan")
        .await
        .unwrap();
    let response = send_get(&app, "/streams/peerlist/chan/peers").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["network"], "peerlist");
    assert_eq!(body["id"], "chan");
    let peers = body["peers"].as_array().unwrap();
    assert_eq!(peers.len(), 1, "{body}");
    let peer = &peers[0];
    assert_eq!(peer["address"], "192.0.2.9:8621");
    assert_eq!(peer["direction"], "out");
    assert_eq!(peer["source"], "discovery");
    assert_eq!(
        peer["client"],
        json!({"version": "9007199254740993", "platform": null}),
        "client codes above 2^53 survive JSON exactly"
    );
    assert_eq!(peer["distance_from_source"], 1);
    assert_eq!(peer["seeder"], false);
    assert_eq!(peer["am_choking"], true);
    assert_eq!(peer["am_interested"], true);
    assert_eq!(peer["peer_choking"], false);
    assert_eq!(peer["peer_interested"], false);
    assert_eq!(peer["window"], json!({"min_piece": 4, "max_piece": 9}));
    assert_eq!(peer["has_percent"], 33.3);
    assert_eq!(peer["download_rate"], 7);
    assert_eq!(peer["upload_rate"], 3);
    assert_eq!(peer["downloaded"], 1500);
    assert_eq!(peer["uploaded"], 0);
    assert!(peer["connected_ms"].is_u64(), "{peer}");

    let status = json_body(send_get(&app, "/streams/peerlist/chan/status").await).await;
    assert_eq!(status["peers"], 1);
    assert!(status.get("peer_list").is_none(), "status stays unchanged");
    state.manager.shutdown().await;
}

#[tokio::test]
async fn pieces_route_serves_the_window_separately_from_status() {
    use ace_swarm::live_session::{PieceCounts, PieceWindow};
    let state = app_state(Arc::new(PeerListProvider));
    let app = router(state.clone());
    let response = send_get(&app, "/streams/peerlist/chan/pieces").await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND, "no session yet");

    let session = state
        .manager
        .get_or_start("peerlist", "chan")
        .await
        .unwrap();
    // The pool has not built a snapshot yet: the route answers after its short wait.
    let response = send_get(&app, "/streams/peerlist/chan/pieces").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["network"], "peerlist");
    assert_eq!(body["id"], "chan");
    assert!(body["window"].is_null(), "{body}");

    session
        .piece_window()
        .expect("live cell")
        .publish(PieceWindow {
            from: 10,
            to: 15,
            pos: 12,
            delivered: Some(11),
            head: 15,
            last: 15,
            live_first: Some(11),
            live_last: Some(15),
            truncated: false,
            states: "pphrmm".into(),
            counts: PieceCounts {
                played: 2,
                have: 1,
                requested: 1,
                evicted: 0,
                missing: 2,
            },
            in_flight: vec![(13, 2)],
        });
    let body = json_body(send_get(&app, "/streams/peerlist/chan/pieces").await).await;
    let window = &body["window"];
    assert_eq!(window["from"], 10, "{body}");
    assert_eq!(window["to"], 15);
    assert_eq!(window["pos"], 12);
    assert_eq!(window["delivered"], 11);
    assert_eq!(window["head"], 15);
    assert_eq!(window["last"], 15);
    assert_eq!(window["live_first"], 11);
    assert_eq!(window["live_last"], 15);
    assert_eq!(window["truncated"], false);
    assert_eq!(window["states"], "pphrmm");
    assert_eq!(
        window["counts"],
        json!({"played": 2, "have": 1, "requested": 1, "evicted": 0, "missing": 2})
    );
    assert_eq!(window["in_flight"], json!([[13, 2]]));
    assert!(window["age_ms"].is_u64(), "{window}");
    assert!(
        !body.to_string().contains("192.0.2.9"),
        "no addresses: {body}"
    );

    let status = json_body(send_get(&app, "/streams/peerlist/chan/status").await).await;
    assert!(status.get("window").is_none(), "status stays unchanged");
    state.manager.shutdown().await;
}

// Paused, so no sampler tick lands between the exact-entry assertions below: the stop's own
// last sample is the only one taken.
#[tokio::test(start_paused = true)]
async fn log_route_serves_the_stream_log_with_since_and_keeps_it_after_stop() {
    let state = app_state(Arc::new(PeerListProvider));
    let app = router(state.clone());
    let response = send_get(&app, "/streams/peerlist/chan/log").await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND, "no session yet");

    state
        .manager
        .get_or_start("peerlist", "chan")
        .await
        .unwrap();
    let body = json_body(send_get(&app, "/streams/peerlist/chan/log").await).await;
    assert_eq!(body["network"], "peerlist");
    assert_eq!(body["id"], "chan");
    assert_eq!(body["running"], true);
    assert_eq!(body["capacity"], crate::stream_log::LOG_CAPACITY);
    let entries = body["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "{body}");
    assert_eq!(entries[0]["type"], "stream_started");
    let first = body["last_seq"].as_u64().unwrap();
    assert_eq!(entries[0]["seq"], first);

    // Reading records nothing.
    let again = json_body(send_get(&app, "/streams/peerlist/chan/log").await).await;
    assert_eq!(again["last_seq"], first);

    state.manager.stream_logs().record(
        &("peerlist".into(), "chan".into()),
        crate::stream_log::LogEvent::Stalled {
            idle_ms: Some(12000),
        },
    );
    let body =
        json_body(send_get(&app, &format!("/streams/peerlist/chan/log?since={first}")).await).await;
    let entries = body["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "{body}");
    assert_eq!(entries[0]["type"], "stream_stalled");
    assert_eq!(entries[0]["idle_ms"], 12000);
    assert_eq!(body["truncated"], false);

    let response = send_get(&app, "/streams/peerlist/chan/log?since=x").await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    assert!(state.manager.stop("peerlist", "chan").await);
    let body = json_body(send_get(&app, "/streams/peerlist/chan/log").await).await;
    assert_eq!(body["running"], false, "{body}");
    let kinds: Vec<&str> = body["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["type"].as_str().unwrap())
        .collect();
    // The stop's last sample logs the phase the sampler had not seen yet.
    assert_eq!(
        kinds,
        [
            "stream_started",
            "stream_stalled",
            "stream_phase",
            "stream_stopped"
        ]
    );
    let stopped = body["entries"].as_array().unwrap().last().unwrap();
    assert!(stopped["reason"].is_string(), "{stopped}");
    assert_eq!(
        state.manager.stream_logs().sampler_probe().1,
        0,
        "no sampler tick ran"
    );

    // The start record behind `/status` can be evicted before the log's retention ends; the
    // retained log is still served.
    state.manager.forget_start_status("peerlist", "chan");
    let response = send_get(&app, "/streams/peerlist/chan/status").await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let body = json_body(send_get(&app, "/streams/peerlist/chan/log").await).await;
    assert_eq!(body["running"], false, "{body}");
    assert_eq!(body["entries"].as_array().unwrap().len(), 4, "{body}");
    state.manager.shutdown().await;
}
