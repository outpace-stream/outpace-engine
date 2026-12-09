//! `POST /streams/{network}/{id}` starts a stream with no viewer (issue #703).
use super::*;
use crate::manager::WARM_HOLD;
use std::sync::atomic::AtomicUsize;

/// Every test is bounded, so a regression fails instead of hanging the suite.
async fn bounded(test: impl std::future::Future<Output = ()>) {
    tokio::time::timeout(Duration::from_secs(600), test)
        .await
        .expect("test timed out");
}

/// What every open of the test provider does after its gate.
#[derive(Clone, Copy)]
enum Outcome {
    Play,
    Fail,
    /// Resolves to an HLS origin instead of a swarm.
    Origin,
}

/// Counts opens; with `release`, every open waits for it first.
struct GatedProvider {
    opens: Arc<AtomicUsize>,
    release: Option<Arc<tokio::sync::Notify>>,
    outcome: Outcome,
}

#[async_trait]
impl StreamProvider for GatedProvider {
    fn network(&self) -> &'static str {
        "fix"
    }

    async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        if let Some(release) = &self.release {
            release.notified().await;
        }
        match self.outcome {
            Outcome::Play => {}
            Outcome::Fail => return Err(ProviderError::NoPeers("synthetic".into())),
            Outcome::Origin => {
                return Err(ProviderError::DirectHls(Box::new(
                    ace_swarm::resolve::HlsOrigin {
                        manifest_url: "https://cdn.example.test/master.m3u8".into(),
                        metadata: StreamMetadata::default(),
                    },
                )))
            }
        }
        // Replays the fixture once, then waits: no timer keeps paused time busy.
        Ok(Box::new(FixtureSource {
            bytes: Bytes::from_static(FIXTURE),
            pos: 0,
        }))
    }
}

struct Started {
    state: AppState,
    app: Router,
    opens: Arc<AtomicUsize>,
    release: Arc<tokio::sync::Notify>,
}

fn started_state(gated: bool, max_sessions: usize) -> Started {
    started_state_with(gated, max_sessions, Outcome::Play)
}

fn started_state_with(gated: bool, max_sessions: usize, outcome: Outcome) -> Started {
    let opens = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(tokio::sync::Notify::new());
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(GatedProvider {
        opens: opens.clone(),
        release: gated.then(|| release.clone()),
        outcome,
    }));
    let mut state = fixture_state(0);
    state.manager = StreamManager::with_session_limit(registry, max_sessions);
    Started {
        app: router(state.clone()),
        state,
        opens,
        release,
    }
}

fn post_request(uri: &str, origin: Option<&str>, host: Option<&str>) -> Request<Body> {
    let mut request = Request::post(uri);
    if let Some(origin) = origin {
        request = request.header(axum::http::header::ORIGIN, origin);
    }
    if let Some(host) = host {
        request = request.header(axum::http::header::HOST, host);
    }
    request.body(Body::empty()).unwrap()
}

async fn post(app: &Router, uri: &str) -> Response {
    app.clone()
        .oneshot(post_request(uri, None, None))
        .await
        .unwrap()
}

async fn status_json(app: &Router, id: &str) -> serde_json::Value {
    let response = send_get(app, format!("/streams/fix/{id}/status")).await;
    assert_eq!(response.status(), StatusCode::OK);
    response_json(response).await
}

/// Wait (in test time) until `(fix, id)` has left the manager.
async fn wait_gone(state: &AppState, id: &str) {
    for _ in 0..1000 {
        if state.manager.get("fix", id).await.is_none() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("session never stopped");
}

#[tokio::test]
async fn post_starts_a_stream_with_no_viewer() {
    bounded(async {
        let started = started_state(false, 0);
        let response = post(&started.app, "/streams/fix/chan").await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = response_json(response).await;
        assert_eq!(body["network"], "fix");
        assert_eq!(body["id"], "chan");
        assert_eq!(body["clients"], 0);
        assert_eq!(body["error"], serde_json::Value::Null);

        let session = started.state.manager.get("fix", "chan").await.unwrap();
        assert_eq!(session.subscriber_count(), 0, "the hold is not a viewer");
        assert_eq!(session.support_pin_count(), 1);
        let status = status_json(&started.app, "chan").await;
        assert_eq!(status["clients"], 0);
        assert_ne!(status["phase"], "ended");
        assert_eq!(started.opens.load(Ordering::SeqCst), 1);
        assert!(started.state.manager.shutdown().await);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_stream_never_viewed_stops_after_the_warm_hold() {
    bounded(async {
        let started = started_state(false, 0);
        assert_eq!(
            post(&started.app, "/streams/fix/chan.ts").await.status(),
            StatusCode::OK
        );
        tokio::time::sleep(WARM_HOLD - Duration::from_secs(5)).await;
        assert!(
            started.state.manager.get("fix", "chan").await.is_some(),
            "held until the warm hold ends"
        );
        tokio::time::sleep(Duration::from_secs(10)).await;
        wait_gone(&started.state, "chan").await;
        let status = status_json(&started.app, "chan").await;
        assert_eq!(status["phase"], "ended");
        assert_eq!(status["reason"], "idle");
        assert!(started.state.manager.shutdown().await);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_repeated_post_extends_the_hold_without_a_second_start() {
    bounded(async {
        let started = started_state(false, 0);
        assert_eq!(
            post(&started.app, "/streams/fix/chan").await.status(),
            StatusCode::OK
        );
        tokio::time::sleep(WARM_HOLD / 2).await;
        let again = post(&started.app, "/streams/fix/chan.m3u8").await;
        assert_eq!(again.status(), StatusCode::OK, "already running");
        assert_eq!(started.opens.load(Ordering::SeqCst), 1);
        let session = started.state.manager.get("fix", "chan").await.unwrap();
        assert_eq!(session.support_pin_count(), 1, "one hold per stream");
        // Past the first deadline, inside the refreshed one.
        tokio::time::sleep(WARM_HOLD * 3 / 4).await;
        assert!(started.state.manager.get("fix", "chan").await.is_some());
        tokio::time::sleep(WARM_HOLD).await;
        wait_gone(&started.state, "chan").await;
        assert!(started.state.manager.shutdown().await);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_viewer_that_joins_keeps_the_stream_after_the_hold() {
    bounded(async {
        let started = started_state(false, 0);
        assert_eq!(
            post(&started.app, "/streams/fix/chan").await.status(),
            StatusCode::OK
        );
        let viewer = send_get(&started.app, "/streams/fix/chan").await;
        assert_eq!(viewer.status(), StatusCode::OK);
        tokio::time::sleep(WARM_HOLD * 2).await;
        let session = started.state.manager.get("fix", "chan").await.unwrap();
        assert_eq!(session.support_pin_count(), 0, "the hold was released");
        assert_eq!(session.subscriber_count(), 1);
        assert_eq!(started.opens.load(Ordering::SeqCst), 1);
        drop(viewer);
        assert!(started.state.manager.shutdown().await);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_slow_start_answers_202_and_keeps_starting() {
    bounded(async {
        let started = started_state(true, 0);
        let response = post(&started.app, "/streams/fix/chan").await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let body = response_json(response).await;
        assert_eq!(body["phase"], "resolving");
        assert_eq!(body["clients"], 0);
        // A second request while starting neither opens again nor waits.
        let again = post(&started.app, "/streams/fix/chan").await;
        assert_eq!(again.status(), StatusCode::ACCEPTED);
        assert_eq!(started.opens.load(Ordering::SeqCst), 1);

        started.release.notify_one();
        for _ in 0..1000 {
            if started.state.manager.get("fix", "chan").await.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let again = post(&started.app, "/streams/fix/chan").await;
        assert_eq!(again.status(), StatusCode::OK);
        assert!(started.state.manager.shutdown().await);
    })
    .await;
}

#[tokio::test]
async fn post_respects_the_session_limit() {
    bounded(async {
        let started = started_state(false, 1);
        assert_eq!(
            post(&started.app, "/streams/fix/one").await.status(),
            StatusCode::OK
        );
        let refused = post(&started.app, "/streams/fix/two").await;
        assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(refused.headers()["retry-after"], "1");
        let body = response_json(refused).await;
        assert_eq!(body["error"]["code"], "capacity");
        assert!(started.state.manager.get("fix", "two").await.is_none());
        // Joining the running stream needs no new slot.
        assert_eq!(
            post(&started.app, "/streams/fix/one").await.status(),
            StatusCode::OK
        );
        // A failed start leaves no hold behind: the next attempt reports again.
        assert_eq!(
            post(&started.app, "/streams/fix/two").await.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert!(started.state.manager.shutdown().await);
    })
    .await;
}

#[tokio::test]
async fn post_refuses_cross_site_browser_requests() {
    bounded(async {
        let started = started_state(false, 0);
        let refused = started
            .app
            .clone()
            .oneshot(post_request(
                "/streams/fix/chan",
                Some("http://attacker.example"),
                Some("127.0.0.1:6878"),
            ))
            .await
            .unwrap();
        assert_eq!(refused.status(), StatusCode::FORBIDDEN);
        let body = response_json(refused).await;
        assert_eq!(body["error"]["code"], "cross_origin");
        assert_eq!(started.opens.load(Ordering::SeqCst), 0, "nothing started");

        // A same-origin page and a native client (no Origin) may start it.
        let same_origin = started
            .app
            .clone()
            .oneshot(post_request(
                "/streams/fix/chan",
                Some("http://127.0.0.1:6878"),
                Some("127.0.0.1:6878"),
            ))
            .await
            .unwrap();
        assert_eq!(same_origin.status(), StatusCode::OK);
        assert_eq!(
            post(&started.app, "/streams/fix/chan").await.status(),
            StatusCode::OK
        );
        assert!(started.state.manager.shutdown().await);
    })
    .await;
}

#[tokio::test]
async fn shutdown_does_not_wait_out_a_warm_hold() {
    let started = started_state(false, 0);
    assert_eq!(
        post(&started.app, "/streams/fix/chan").await.status(),
        StatusCode::OK
    );
    let done = tokio::time::timeout(Duration::from_secs(10), started.state.manager.shutdown())
        .await
        .expect("shutdown waited for the warm hold");
    assert!(done);
}

#[tokio::test]
async fn post_rejects_a_malformed_selector() {
    let started = started_state(false, 0);
    let mut state = started.state.clone();
    state.networks.push("ace".into());
    let app = router(state);
    let response = post(&app, "/streams/ace/ih:nothex").await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(started.opens.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn post_right_after_delete_starts_the_stream_again() {
    bounded(async {
        let started = started_state(false, 0);
        assert_eq!(
            post(&started.app, "/streams/fix/chan").await.status(),
            StatusCode::OK
        );
        let first = started.state.manager.get("fix", "chan").await.unwrap();
        let deleted = started
            .app
            .clone()
            .oneshot(
                Request::delete("/streams/fix/chan")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(deleted.status(), StatusCode::NO_CONTENT);

        // The old hold is still registered until its holder notices; it must not swallow this.
        let again = post(&started.app, "/streams/fix/chan").await;
        assert_eq!(again.status(), StatusCode::OK);
        let body = response_json(again).await;
        assert_ne!(body["phase"], "ended", "not the stopped session's record");
        assert_eq!(body["reason"], serde_json::Value::Null);
        let second = started.state.manager.get("fix", "chan").await.unwrap();
        assert!(!Arc::ptr_eq(&first, &second), "a new session");
        assert_eq!(second.support_pin_count(), 1);
        assert_eq!(started.opens.load(Ordering::SeqCst), 2);
        assert!(started.state.manager.shutdown().await);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_failure_after_the_202_shows_on_the_status_route() {
    bounded(async {
        let started = started_state_with(true, 0, Outcome::Fail);
        let response = post(&started.app, "/streams/fix/chan").await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        started.release.notify_one();
        let mut status = serde_json::Value::Null;
        for _ in 0..1000 {
            status = status_json(&started.app, "chan").await;
            if status["phase"] == "failed" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(status["phase"], "failed");
        assert_eq!(status["error"]["code"], "no_peers");
        assert!(started.state.manager.get("fix", "chan").await.is_none());
        assert!(started.state.manager.shutdown().await);
    })
    .await;
}

#[tokio::test]
async fn an_origin_hls_source_answers_409_without_a_redirect() {
    bounded(async {
        let started = started_state_with(false, 0, Outcome::Origin);
        let response = post(&started.app, "/streams/fix/chan").await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert!(response.headers().get(header::LOCATION).is_none());
        let body = response_json(response).await;
        assert_eq!(body["error"]["code"], "origin_hls");
        assert!(started.state.manager.get("fix", "chan").await.is_none());
        // GET keeps its handoff.
        let get = send_get(&started.app, "/streams/fix/chan").await;
        assert_eq!(get.status(), StatusCode::FOUND);
        assert!(started.state.manager.shutdown().await);
    })
    .await;
}
