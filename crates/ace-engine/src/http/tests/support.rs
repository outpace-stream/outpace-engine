use super::*;
use crate::{support::SupportService, support_config::SupportSources};
struct Idle;
#[async_trait]
impl TsSource for Idle {
    async fn next(&mut self) -> Option<Bytes> {
        std::future::pending().await
    }
    fn stats(&self) -> SourceStats {
        Default::default()
    }
}
struct Provider;
#[async_trait]
impl StreamProvider for Provider {
    fn network(&self) -> &'static str {
        "ace"
    }
    async fn open(&self, _: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        Ok(Box::new(Idle))
    }
}
async fn configured() -> (axum::Router, Arc<SupportService>, Arc<StreamManager>) {
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(Provider));
    let manager = StreamManager::with_session_limit(registry, 1);
    let sources = SupportSources::parse(Some(
        r#"{"synthetic":"https://example.invalid/descriptor?token=private-value"}"#,
    ))
    .unwrap();
    let service = SupportService::spawn(manager.clone(), &sources, Default::default())
        .await
        .unwrap();
    let mut state = state();
    state.manager = manager.clone();
    state.networks = vec!["ace".into()];
    (
        router_with_support(state, Some(service.clone())),
        service,
        manager,
    )
}
async fn json(response: axum::response::Response) -> serde_json::Value {
    response_json_limited(response, 16384).await
}
#[tokio::test]
async fn native_support_defaults_off_and_unknown_declarations_are_not_created() {
    let app = router(state());
    let response = send_get(&app, "/support").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json(response).await, serde_json::json!([]));
    let response = app
        .oneshot(
            Request::post("/support/unknown/start")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}
#[tokio::test]
async fn native_support_commands_are_declared_only_idempotent_and_private() {
    let (app, service, manager) = configured().await;
    let response = send_get(&app, "/support").await;
    let listed = json(response).await;
    assert_eq!(listed[0]["name"], "synthetic");
    let encoded = listed.to_string();
    assert!(
        !encoded.contains("example.invalid")
            && !encoded.contains("private-value")
            && !encoded.contains("turl-")
    );
    let mut previous = None;
    for _ in 0..2 {
        let response = app
            .clone()
            .oneshot(
                Request::post("/support/synthetic/stop")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let stopped = json(response).await;
        assert_eq!(stopped["running"], false);
        if let Some(previous) = previous {
            assert_eq!(stopped, previous);
        }
        previous = Some(stopped);
    }
    let response = app
        .clone()
        .oneshot(
            Request::post("/support/synthetic/start")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(json(response).await["running"], true);
    let response = app
        .oneshot(
            Request::post("/support/not-declared/start")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(service.status().len(), 1);
    assert!(service.shutdown().await);
    assert!(manager.shutdown().await);
}
#[tokio::test]
async fn native_support_commands_refuse_cross_site_browser_requests() {
    let (app, service, manager) = configured().await;
    let initial = service.status()[0].epoch;
    let post = |action: &'static str, origin: Option<&'static str>| {
        let mut request = Request::post(format!("/support/synthetic/{action}"))
            .header(header::HOST, "127.0.0.1:6878");
        if let Some(origin) = origin {
            request = request.header(header::ORIGIN, origin);
        }
        let app = app.clone();
        async move {
            let response = app
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            (response.status(), response_bytes(response).await)
        }
    };
    for action in ["start", "stop"] {
        for origin in ["http://evil.example", "null", "http://127.0.0.1:9999"] {
            let (status, body) = post(action, Some(origin)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{action} {origin}");
            assert_eq!(&body[..], br#"{"error":{"code":"cross_origin"}}"#);
        }
    }
    // An undeclared name is refused the same way, so the answer reveals no declarations.
    let response = app
        .clone()
        .oneshot(
            Request::post("/support/not-declared/start")
                .header(header::HOST, "127.0.0.1:6878")
                .header(header::ORIGIN, "http://evil.example")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        service.status()[0].epoch,
        initial,
        "refusal changes no intent"
    );

    // Same-origin browser requests and native clients without Origin are accepted.
    for origin in [Some("http://127.0.0.1:6878"), None] {
        for (action, running) in [("stop", false), ("start", true)] {
            let (status, body) = post(action, origin).await;
            assert_eq!(status, StatusCode::ACCEPTED, "{action} {origin:?}");
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["running"], running, "{action} {origin:?}");
        }
    }
    assert!(service.status()[0].epoch > initial);
    assert!(service.shutdown().await);
    assert!(manager.shutdown().await);
}
#[tokio::test(start_paused = true)]
async fn native_support_rejects_body_bytes_empty_frame_floods_and_stalled_bodies() {
    let (app, service, manager) = configured().await;
    let initial = service.status()[0].epoch;
    let bodies = [
        (Body::from("x"), StatusCode::BAD_REQUEST),
        (Body::from(vec![0; 8192]), StatusCode::PAYLOAD_TOO_LARGE),
        (
            Body::from_stream(futures::stream::iter(
                (0..16).map(|_| Ok::<_, std::convert::Infallible>(Bytes::new())),
            )),
            StatusCode::BAD_REQUEST,
        ),
        (
            Body::from_stream(futures::stream::pending::<Result<Bytes, std::io::Error>>()),
            StatusCode::REQUEST_TIMEOUT,
        ),
    ];
    for (body, expected) in bodies {
        let response = app
            .clone()
            .oneshot(Request::post("/support/synthetic/stop").body(body).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
        assert_eq!(
            service.status()[0].epoch,
            initial,
            "rejected body changed desired state"
        );
    }
    assert!(service.shutdown().await);
    assert!(manager.shutdown().await);
}
/// A running live source whose pieces are stored under a seed-registry key (#746).
const SEED_KEY: [u8; 20] = [7; 20];
struct Counted;
impl crate::provider::StatsReader for Counted {
    fn snapshot(&self) -> SourceStats {
        SourceStats {
            peers: 3,
            downloaded: 9_000,
            uploaded: 1_000,
            download_rate: 500,
            upload_rate: 40,
            peers_served: 2,
            ..Default::default()
        }
    }
    fn seed_key(&self) -> Option<[u8; 20]> {
        Some(SEED_KEY)
    }
}
struct Live;
#[async_trait]
impl TsSource for Live {
    async fn next(&mut self) -> Option<Bytes> {
        std::future::pending().await
    }
    fn stats(&self) -> SourceStats {
        crate::provider::StatsReader::snapshot(&Counted)
    }
    fn stats_handle(&self) -> Option<crate::provider::StatsHandle> {
        Some(Arc::new(Counted))
    }
}
struct LiveProvider;
#[async_trait]
impl StreamProvider for LiveProvider {
    fn network(&self) -> &'static str {
        "ace"
    }
    async fn open(&self, _: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        Ok(Box::new(Live))
    }
}
async fn support_until(app: &axum::Router, state: &str) -> serde_json::Value {
    for _ in 0..500 {
        let listed = json(send_get(app, "/support").await).await;
        if listed[0]["state"] == state && listed[0]["transition_pending"] == false {
            return listed[0].clone();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("support source never reached {state}");
}
#[tokio::test]
async fn native_support_reports_traffic_of_running_sources_only() {
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(LiveProvider));
    let manager = StreamManager::with_session_limit(registry, 1);
    let seeds = ace_swarm::listen::SeedRegistry::new();
    // The seed listener served 2,048 bytes from the session's store, one peer still connected.
    let (_store, _lease) =
        seeds.lease_store(SEED_KEY, || ace_swarm::store::PieceStore::new(4, 4, 1024));
    let coordinator = seeds.coordinator_for(&SEED_KEY, 4).unwrap();
    let (peer, _rx) = coordinator.join();
    let served = coordinator.track(peer, [192, 0, 2, 30]);
    served.fetch_add(2_048, Ordering::Relaxed);
    let sources = SupportSources::parse(Some(
        r#"{"synthetic":"https://example.invalid/descriptor?token=private-value"}"#,
    ))
    .unwrap();
    let service = SupportService::spawn(manager.clone(), &sources, seeds)
        .await
        .unwrap();
    let mut state = state();
    state.manager = manager.clone();
    state.networks = vec!["ace".into()];
    let app = router_with_support(state, Some(service.clone()));

    let running = support_until(&app, "running").await;
    assert_eq!(running["downloaded"], 9_000);
    assert_eq!(running["uploaded"], 3_048);
    assert_eq!(running["download_rate"], 500);
    // The seed listener's share is a baseline on the first read.
    assert_eq!(running["upload_rate"], 40);
    assert_eq!(running["peers"], 3);
    // The session's own count, as on the stream status route: no seed-listener peers added.
    assert_eq!(running["peers_served"], 2);
    let encoded = running.to_string();
    assert!(!encoded.contains("example.invalid") && !encoded.contains("private-value"));

    // A later read past the minimum interval counts what the seed listener served since.
    served.fetch_add(50_000, Ordering::Relaxed);
    tokio::time::sleep(ace_swarm::traffic::RATE_MIN_INTERVAL + Duration::from_millis(50)).await;
    let later = support_until(&app, "running").await;
    assert_eq!(later["uploaded"], 53_048);
    let rate = later["upload_rate"].as_u64().unwrap();
    assert!(
        rate > 40,
        "upload_rate {rate} includes the seed listener's share"
    );

    service.stop("synthetic").await.unwrap();
    let stopped = support_until(&app, "stopped").await;
    for field in [
        "uploaded",
        "download_rate",
        "upload_rate",
        "peers",
        "peers_served",
    ] {
        assert_eq!(stopped[field], serde_json::Value::Null, "{field}");
    }
    assert!(service.shutdown().await);
    assert!(manager.shutdown().await);
}
