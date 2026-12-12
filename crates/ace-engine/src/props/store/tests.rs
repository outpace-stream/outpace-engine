use super::*;
use crate::http::guards::{GuardedApp, GuardsRx};
use crate::test_dir::TestDir;
use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::routing::get;
use axum::Router;
use tower::ServiceExt;

/// A proxy URL used below; no response may contain its password.
const PROXY_SECRET: &str = "socks5://user:proxy-pass-sentinel@192.0.2.1:1080";
const SECRET_PART: &str = "proxy-pass-sentinel";

struct Fixture {
    store: Arc<PropertyStore>,
    guards: GuardsRx,
    manager: Arc<crate::manager::StreamManager>,
    sessions: Arc<crate::http::AceSessionStore>,
    session: crate::session_policy::SessionPolicyRx,
    _dir: TestDir,
}

/// A store over a fixed environment (never the process one) with its data directory in a
/// fresh temporary directory, publishing to a guards channel and a manager.
fn fixture(extra: &[(&'static str, &str)]) -> Fixture {
    fixture_with(extra, |_| {})
}

/// [`fixture`], with `adjust` changing the running configuration the store starts from, as an
/// embedder's [`Config`] can without any layer.
fn fixture_with(extra: &[(&'static str, &str)], adjust: impl FnOnce(&mut Config)) -> Fixture {
    fixture_layers(extra, Layers::default(), adjust)
}

/// [`fixture_with`], starting from `layers` (a `--set` value, say) as the runtime would.
fn fixture_layers(
    extra: &[(&'static str, &str)],
    layers: Layers,
    adjust: impl FnOnce(&mut Config),
) -> Fixture {
    let dir = TestDir::new("props-store");
    let mut vars: BTreeMap<String, OsString> =
        BTreeMap::from([("OUTPACE_DATA_DIR".to_owned(), dir.as_os_str().to_owned())]);
    for (name, value) in extra {
        vars.insert((*name).to_owned(), OsString::from(value));
    }
    let env: Env = Arc::new(move |name| vars.get(name).cloned());
    let mut config = check(&raws(&layers, &env)).expect("valid test configuration");
    adjust(&mut config);
    let (guards_tx, guards) = watch::channel(Arc::new(HttpGuards::from_config(&config)));
    let manager = crate::manager::StreamManager::new(crate::provider::ProviderRegistry::new());
    let sessions = Arc::new(crate::http::AceSessionStore::default());
    let (session_tx, session) = watch::channel(Arc::new(SessionPolicy::from_config(&config, None)));
    let store = PropertyStore::new(
        layers,
        config,
        env,
        Targets {
            guards: Some(guards_tx),
            manager: Some(manager.clone()),
            ace_sessions: Some(sessions.clone()),
            session: Some(session_tx),
            ..Targets::default()
        },
    );
    Fixture {
        store,
        guards,
        manager,
        sessions,
        session,
        _dir: dir,
    }
}

impl Fixture {
    /// The properties routes, `/engine`, a compat-gated `/server/api` route and an ungated
    /// `/plain` one, served by the live dispatch as the runtime assembles them.
    fn app(&self) -> GuardedApp {
        let app = Router::new()
            .route("/plain", get(|| async { "plain" }))
            .route("/streams/test/x/seg/1", get(|| async { "segment" }))
            .route(
                "/server/api",
                get(|| async { "gated" }).post(|| async { "gated" }),
            );
        let app = crate::engine_summary::mount_with_properties(
            app,
            crate::engine_summary::EngineSummary::from_config(
                &self.store.effective(),
                vec!["test".to_owned()],
            ),
            self.manager.clone(),
            Some(self.store.clone()),
        );
        let app = crate::props::api::mount_store(app, self.store.clone());
        let manager = self.manager.clone();
        GuardedApp::new(
            app,
            |app| crate::metrics::instrument(app, manager, &["test".to_owned()]),
            self.guards.clone(),
        )
    }
}

async fn send(app: GuardedApp, request: Request<Body>) -> (StatusCode, String) {
    let response = app.oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        !text.contains(SECRET_PART),
        "response leaked a secret: {text}"
    );
    (status, text)
}

fn patch_request(body: &JsonValue) -> Request<Body> {
    Request::patch("/properties")
        .header(header::HOST, "127.0.0.1:6878")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

async fn patch(app: GuardedApp, body: JsonValue) -> (StatusCode, JsonValue) {
    let (status, text) = send(app, patch_request(&body)).await;
    (status, serde_json::from_str(&text).unwrap())
}

async fn get_json(app: GuardedApp, uri: &str) -> JsonValue {
    let request = Request::get(uri)
        .header(header::HOST, "127.0.0.1:6878")
        .body(Body::empty())
        .unwrap();
    let (status, text) = send(app, request).await;
    assert_eq!(status, StatusCode::OK, "{uri}: {text}");
    serde_json::from_str(&text).unwrap()
}

#[test]
fn applies_reports_now_for_exactly_the_wired_properties() {
    let now: Vec<&str> = super::super::PROPS
        .iter()
        .filter(|prop| applies(prop) == "now")
        .map(|prop| prop.path)
        .collect();
    let wired: Vec<&str> = WIRED.iter().map(|prop| prop.path).collect();
    assert_eq!(now.len(), wired.len());
    for path in &wired {
        assert!(now.contains(path), "{path} is wired but does not apply now");
    }
    for prop in super::super::PROPS {
        assert!(matches!(applies(prop), "now" | "restart"), "{}", prop.path);
    }
}

#[test]
fn wired_properties_are_live_and_applied() {
    let dir = TestDir::new("props-wired");
    for prop in WIRED {
        assert!(
            matches!(prop.apply, super::super::Apply::Live(_)),
            "{} is wired but not live",
            prop.path
        );
    }
    // A non-default value for every wired property: applying the parsed result onto the
    // defaults must change each one, so `apply_wired` misses none.
    let values: &[(&Prop, &str)] = &[
        (&super::super::ENGINE_MAX_SESSIONS, "3"),
        (&super::super::HTTP_ALLOWED_HOSTS, "tv.example"),
        (&super::super::HTTP_HOST_CHECK, "strict"),
        (
            &super::super::HTTP_MEDIA_CORS_ORIGINS,
            "https://dash.example",
        ),
        (&super::super::COMPAT_ENABLED, "0"),
        (&super::super::COMPAT_TS_STARTUP_TIMEOUT_MS, "5000"),
        (&super::super::COMPAT_SEARCH_ENABLED, "1"),
        (&super::super::STREAM_ORIGIN_HLS_MANAGED, "1"),
        (&super::super::STREAM_ORIGIN_HLS_AS_TS, "1"),
        (&super::super::CAST_ENABLED, "1"),
        (&super::super::DIAGNOSTICS_METRICS_ENABLED, "1"),
        (&super::super::STREAM_SESSION_BUFFER, "512"),
        (&super::super::STREAM_PREFETCH_PIECES, "17"),
        (&super::super::STREAM_PREBUFFER_DURATION_MS, "10000"),
        (&super::super::STREAM_PREBUFFER_MAX_BYTES, "1000000"),
        (&super::super::STREAM_PREBUFFER_TIMEOUT_MS, "5000"),
        (&super::super::STREAM_RECOVERY_REQUEST_TIMEOUT_MS, "2000"),
        (
            &super::super::STREAM_RECOVERY_STALE_UPSTREAM_TIMEOUT_MS,
            "15000",
        ),
        (
            &super::super::STREAM_RECOVERY_REQUEST_CHECK_INTERVAL_MS,
            "500",
        ),
        (&super::super::STREAM_RECOVERY_MAX_ACTIVE_UPSTREAMS, "5"),
        (&super::super::STREAM_RECOVERY_MAX_PARALLEL_CONNECT, "20"),
        (&super::super::STREAM_RECOVERY_MAX_PIECE_ADVANCE, "300"),
        (&super::super::STREAM_RECOVERY_MAX_REASM_PIECES_AHEAD, "600"),
        (&super::super::STREAM_HLS_SEGMENT_PACKETS, "32768"),
        (&super::super::STREAM_HLS_WINDOW_SEGMENTS, "10"),
        (&super::super::STREAM_HLS_SEGMENT_DURATION_MS, "4000"),
        (&super::super::STREAM_HLS_STARTUP_SEGMENTS, "3"),
        (&super::super::STREAM_HLS_STARTUP_TIMEOUT_MS, "50000"),
        (&super::super::STREAM_HLS_HISTORY_MAX_SECONDS, "60"),
        (&super::super::STREAM_HLS_HISTORY_MAX_BYTES, "67108864"),
        (&super::super::STREAM_AUDIO_HLS_NORMALIZE, "1"),
        (&super::super::STREAM_AUDIO_LIVE_NORMALIZE, "1"),
        (&super::super::STREAM_AUDIO_FFMPEG_PATH, "/synthetic/ffmpeg"),
    ];
    assert_eq!(values.len(), WIRED.len());
    let mut raw: Vec<Option<OsString>> = vec![None; PROPS.len()];
    raw[index_of(&super::super::ENGINE_DATA_DIR)] = Some(dir.as_os_str().to_owned());
    for (prop, value) in values {
        assert!(is_wired(prop), "{} is not wired", prop.path);
        raw[index_of(prop)] = Some(OsString::from(value));
    }
    let next = check(&raw).expect("valid wired values");
    let mut effective = Config::default();
    for prop in WIRED {
        apply_wired(&mut effective, &next, prop);
    }
    for (prop, _) in values {
        assert_ne!(
            (prop.get)(&effective),
            (prop.get)(&Config::default()),
            "{} was not applied",
            prop.path
        );
        assert_eq!((prop.get)(&effective), (prop.get)(&next), "{}", prop.path);
    }
}

#[tokio::test]
async fn a_write_is_atomic_and_reports_every_error() {
    let fx = fixture(&[]);
    // One valid change and one that breaks a cross-field rule: nothing is applied.
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"engine.max_sessions": 4, "stream.hls.startup_segments": 50}}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["code"], "validation_failed");
    let errors = body["error"]["errors"].as_array().unwrap();
    assert!(
        errors
            .iter()
            .any(|error| error.to_string().contains("stream.hls.startup_segments")),
        "{body}"
    );
    assert_eq!(fx.store.revision(), 0);
    assert_eq!(fx.manager.admission_status().1, None);
    let read = get_json(fx.app(), "/properties/engine.max_sessions").await;
    assert_eq!(read["source"], "default");

    // Type errors are collected for every entry before anything is validated.
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"engine.max_sessions": "4", "compat.enabled": 1}}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let paths: Vec<&str> = body["error"]["errors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|error| error["path"].as_str().unwrap())
        .collect();
    assert_eq!(paths.len(), 2, "{body}");
    assert!(paths.contains(&"engine.max_sessions") && paths.contains(&"compat.enabled"));

    // Unknown paths are 404 and also apply nothing.
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"engine.max_sessions": 4}, "unset": ["engine.nope"]}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["errors"][0]["path"], "engine.nope");
    assert_eq!(fx.store.revision(), 0);
}

#[tokio::test]
async fn bad_requests_are_refused_before_anything_runs() {
    let fx = fixture(&[]);
    for (body, code) in [
        (json!([1]), "invalid_request"),
        (json!({"sett": {}}), "invalid_request"),
        (json!({"set": []}), "invalid_request"),
        (json!({"if_revision": "1"}), "invalid_request"),
        (json!({"dry_run": 1}), "invalid_request"),
        (
            json!({"set": {"engine.max_sessions": 1}, "unset": ["engine.max_sessions"]}),
            "invalid_request",
        ),
    ] {
        let (status, reply) = patch(fx.app(), body.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {reply}");
        assert_eq!(reply["error"]["code"], code);
    }
    let request = Request::patch("/properties")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from("{not json"))
        .unwrap();
    let (status, text) = send(fx.app(), request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(text.contains("invalid_json"));

    let large = format!(
        "{{\"set\": {{\"engine.max_sessions\": 1}}, \"pad\": \"{}\"}}",
        "x".repeat(crate::props::api::MAX_PATCH_BODY)
    );
    let request = Request::patch("/properties")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(large))
        .unwrap();
    let (status, text) = send(fx.app(), request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(text.contains("body_too_large"));
    assert_eq!(fx.store.revision(), 0);
}

#[tokio::test]
async fn cross_origin_and_non_json_writes_are_refused() {
    let fx = fixture(&[]);
    let body = json!({"set": {"engine.max_sessions": 2}}).to_string();
    // A browser page on another origin.
    let request = Request::patch("/properties")
        .header(header::HOST, "127.0.0.1:6878")
        .header(header::ORIGIN, "http://evil.example")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.clone()))
        .unwrap();
    let (status, text) = send(fx.app(), request).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(text.contains("cross_origin"), "{text}");
    // A "simple" request a page can send without a preflight.
    for content_type in [
        None,
        Some("text/plain"),
        Some("application/x-www-form-urlencoded"),
    ] {
        let mut request = Request::patch("/properties").header(header::HOST, "127.0.0.1:6878");
        if let Some(content_type) = content_type {
            request = request.header(header::CONTENT_TYPE, content_type);
        }
        let (status, text) = send(fx.app(), request.body(Body::from(body.clone())).unwrap()).await;
        assert_eq!(
            status,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "{content_type:?}"
        );
        assert!(text.contains("unsupported_media_type"));
    }
    assert_eq!(fx.store.revision(), 0);
    assert_eq!(fx.manager.admission_status().1, None);

    // The same origin, and a JSON type with parameters, pass.
    let request = Request::patch("/properties")
        .header(header::HOST, "127.0.0.1:6878")
        .header(header::ORIGIN, "http://127.0.0.1:6878")
        .header(header::CONTENT_TYPE, "Application/JSON; charset=utf-8")
        .body(Body::from(body))
        .unwrap();
    let (status, text) = send(fx.app(), request).await;
    assert_eq!(status, StatusCode::OK, "{text}");
}

#[tokio::test]
async fn dry_run_reports_without_committing() {
    let fx = fixture(&[]);
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"engine.max_sessions": 2, "stream.hls.history.total_bytes": 300000000}, "dry_run": true}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["dry_run"], true);
    assert_eq!(body["revision"], 0);
    assert_eq!(body["applied"][0]["path"], "engine.max_sessions");
    assert_eq!(body["pending"][0]["path"], "stream.hls.history.total_bytes");
    assert_eq!(fx.store.revision(), 0);
    assert_eq!(fx.manager.admission_status().1, None);
    let read = get_json(
        fx.app(),
        "/properties?prefix=engine.max_sessions,stream.hls.history.total_bytes",
    )
    .await;
    assert_eq!(
        read["properties"]["engine.max_sessions"]["source"],
        "default"
    );
    assert_eq!(read["pending"]["restart"], json!([]));
}

#[tokio::test]
async fn if_revision_makes_a_write_conditional() {
    let fx = fixture(&[]);
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"engine.max_sessions": 2}, "if_revision": 0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["revision"], 1);
    // Another writer got there first.
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"engine.max_sessions": 3}, "if_revision": 0}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        body,
        json!({"error": {"code": "revision_conflict", "revision": 1}})
    );
    assert_eq!(fx.manager.admission_status().1, Some(2));
    // Setting the current value changes nothing and keeps the revision.
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"engine.max_sessions": 2}, "if_revision": 1}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["revision"], 1);
    assert_eq!(body["unchanged"], json!(["engine.max_sessions"]));
}

#[tokio::test]
async fn max_sessions_applies_live_and_unset_restores_it() {
    let fx = fixture(&[("OUTPACE_MAX_SESSIONS", "5")]);
    assert_eq!(
        fx.manager.admission_status().1,
        None,
        "the fixture manager starts unlimited"
    );
    let (status, body) = patch(fx.app(), json!({"set": {"engine.max_sessions": 1}})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["applied"],
        json!([{"path": "engine.max_sessions", "apply": "live", "effect": "now"}])
    );
    assert_eq!(body["pending"], json!([]));
    assert_eq!(fx.manager.admission_status().1, Some(1));
    // The API layer wins over the environment until it is unset (decision D3).
    let read = get_json(fx.app(), "/properties/engine.max_sessions?layers=true").await;
    assert_eq!(read["value"], 1);
    assert_eq!(read["source"], "api");
    assert_eq!(read["pending"], JsonValue::Null);
    let layers = read["layers"].as_array().unwrap();
    assert_eq!(layers.last().unwrap()["source"], "api");
    assert_eq!(
        layers[layers.len() - 2]["source"],
        "env:OUTPACE_MAX_SESSIONS"
    );
    let (status, _) = patch(fx.app(), json!({"unset": ["engine.max_sessions"]})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(fx.manager.admission_status().1, Some(5));
    let read = get_json(fx.app(), "/properties/engine.max_sessions").await;
    assert_eq!(read["source"], "env:OUTPACE_MAX_SESSIONS");
    assert_eq!(read["revision"], 2);
}

#[tokio::test]
async fn a_host_guard_change_reaches_the_next_request() {
    let fx = fixture(&[]);
    let plain = |host: &str| {
        Request::get("/plain")
            .header(header::HOST, host)
            .body(Body::empty())
            .unwrap()
    };
    let (status, _) = send(fx.app(), plain("tv.example")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"http.allowed_hosts": ["tv.example"]}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, text) = send(fx.app(), plain("tv.example")).await;
    assert_eq!((status, text.as_str()), (StatusCode::OK, "plain"));
    // `strict` stops trusting single-label names on the next request.
    let (status, _) = send(fx.app(), plain("outpace:6878")).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = patch(fx.app(), json!({"set": {"http.host_check": "strict"}})).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(fx.app(), plain("outpace:6878")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // `*` turns the guard off.
    let (status, _) = patch(fx.app(), json!({"set": {"http.allowed_hosts": ["*"]}})).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(fx.app(), plain("anything.example")).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn media_cors_and_route_gates_follow_writes() {
    let fx = fixture(&[("OUTPACE_ACE_COMPAT", "0")]);
    let segment = || {
        Request::get("/streams/test/x/seg/1")
            .header(header::HOST, "127.0.0.1:6878")
            .header(header::ORIGIN, "https://dash.example")
            .body(Body::empty())
            .unwrap()
    };
    let response = fx.app().oneshot(segment()).await.unwrap();
    assert!(response
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        .is_none());
    // With no origin configured, a media response is untouched.
    assert!(response.headers().get(header::VARY).is_none());
    let (status, _) = patch(
        fx.app(),
        json!({"set": {"http.media_cors_origins": ["https://dash.example"]}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let response = fx.app().oneshot(segment()).await.unwrap();
    assert_eq!(
        response.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
        "https://dash.example"
    );

    // A closed gate answers an empty 404 for every method, like an unregistered path.
    for method in ["GET", "POST"] {
        let request = Request::builder()
            .method(method)
            .uri("/server/api")
            .header(header::HOST, "127.0.0.1:6878")
            .body(Body::empty())
            .unwrap();
        let (status, text) = send(fx.app(), request).await;
        assert_eq!(
            (status, text.as_str()),
            (StatusCode::NOT_FOUND, ""),
            "{method}"
        );
    }
    let (status, body) = patch(fx.app(), json!({"set": {"compat.enabled": true}})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let request = Request::get("/server/api")
        .header(header::HOST, "127.0.0.1:6878")
        .body(Body::empty())
        .unwrap();
    let (status, text) = send(fx.app(), request).await;
    assert_eq!((status, text.as_str()), (StatusCode::OK, "gated"));
}

#[tokio::test]
async fn other_changes_are_accepted_and_reported_pending() {
    let fx = fixture(&[("OUTPACE_HISTORY_TOTAL_BYTES", "200000000")]);
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"stream.hls.history.total_bytes": 300000000, "http.bind": "0.0.0.0:6878"}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["revision"], 1);
    assert_eq!(body["applied"], json!([]));
    assert_eq!(
        body["pending"],
        json!([
            {"path": "http.bind", "needs": "restart", "apply": "reload", "unit": "http"},
            {"path": "stream.hls.history.total_bytes", "needs": "restart", "apply": "live", "effect": "now"},
        ])
    );
    let read = get_json(
        fx.app(),
        "/properties?prefix=stream.hls.history.total_bytes,http.bind",
    )
    .await;
    assert_eq!(read["revision"], 1);
    assert_eq!(
        read["pending"],
        json!({"reload": [], "restart": ["http.bind", "stream.hls.history.total_bytes"]})
    );
    let window = &read["properties"]["stream.hls.history.total_bytes"];
    assert_eq!(window["value"], 300000000);
    assert_eq!(window["source"], "api");
    assert_eq!(
        window["pending"],
        json!({"needs": "restart", "apply": "live", "effect": "now", "effective": 200000000})
    );
    assert_eq!(
        crate::props::api::engine_json(Some(&fx.store.current().snapshot)),
        json!({"revision": 1, "pending": {"reload": [], "restart": ["http.bind", "stream.hls.history.total_bytes"]}})
    );
    // Unsetting restores the running value: nothing is pending any more.
    let (status, body) = patch(
        fx.app(),
        json!({"unset": ["stream.hls.history.total_bytes", "http.bind"]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["pending"], json!([]));
    assert_eq!(body["applied"].as_array().unwrap().len(), 2);
    let read = get_json(
        fx.app(),
        "/properties?prefix=stream.hls.history.total_bytes",
    )
    .await;
    assert_eq!(read["pending"]["restart"], json!([]));
    assert_eq!(
        read["properties"]["stream.hls.history.total_bytes"]["source"],
        "env:OUTPACE_HISTORY_TOTAL_BYTES"
    );
}

#[tokio::test]
async fn secrets_are_write_only() {
    let fx = fixture(&[]);
    let set = json!({"set": {"proxy.url": PROXY_SECRET}});
    let (status, body) = patch(fx.app(), set.clone()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["pending"][0]["path"], "proxy.url");
    let read = get_json(fx.app(), "/properties/proxy.url?layers=true&meta=true").await;
    assert_eq!(read["value"], JsonValue::Null);
    assert_eq!(read["set"], true);
    assert_eq!(read["source"], "api");
    assert_eq!(read["pending"]["effective"], JsonValue::Null);
    assert_eq!(read["pending"]["effective_set"], false);
    // The same value again is still a change, so a guess cannot be confirmed.
    let (status, body) = patch(fx.app(), set.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["unchanged"], json!([]));
    assert_eq!(body["pending"][0]["path"], "proxy.url");
    let (_, body) = patch(
        fx.app(),
        json!({"set": {"proxy.url": PROXY_SECRET}, "dry_run": true}),
    )
    .await;
    assert_eq!(body["unchanged"], json!([]));
    // An invalid secret is refused without repeating it (`send` checks every body).
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"proxy.url": "ftp://user:proxy-pass-sentinel@192.0.2.1"}}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["errors"][0]["path"], "proxy.url");
}

#[test]
fn startup_messages_never_repeat_a_supplied_value() {
    let error: Box<dyn std::error::Error> =
        "OUTPACE_PROXY_MODE=on cannot broadcast: peers cannot reach the engine".into();
    let entry = error_json(&*error, &[]);
    assert_eq!(entry["path"], "proxy.mode");
    assert_eq!(entry["code"], "invalid_value");
    assert_eq!(
        entry["message"],
        "proxy.mode (OUTPACE_PROXY_MODE) cannot broadcast: peers cannot reach the engine"
    );
    let error: Box<dyn std::error::Error> =
        "cannot create OUTPACE_CACHE_DIR /srv/private-cache: denied".into();
    let entry = error_json(&*error, &[OsString::from("/srv/private-cache")]);
    assert_eq!(entry["path"], "store.cache.dir");
    assert_eq!(entry["message"], "invalid value");
    let error: Box<dyn std::error::Error> =
        "OUTPACE_HLS_STARTUP_SEGMENTS must be <= OUTPACE_HLS_WINDOW_SEGMENTS".into();
    let entry = error_json(&*error, &[]);
    assert_eq!(
        entry["paths"],
        json!(["stream.hls.startup_segments", "stream.hls.window_segments"])
    );
}

#[tokio::test]
async fn live_changes_wait_for_the_pending_values_they_need() {
    // Private peer mode runs (it is restart-class) and search conflicts with it. A candidate
    // that leaves private mode and turns search on is valid as configured, but search cannot
    // run before the restart that leaves private mode, so it is held. The API cannot unset an
    // environment value, so the candidate is built here and committed as a write would.
    let fx = fixture(&[("OUTPACE_PRIVATE_PEERS", "192.0.2.10:8621")]);
    let current = fx.store.state();
    let mut layers = (*current.layers).clone();
    let leave_private = Setting {
        raw: None,
        display: "(set)".to_owned(),
        line: None,
        origin: None,
    };
    layers
        .api
        .insert(super::super::PRIVATE_PEERS.path, leave_private);
    let search =
        super::super::layers::api_setting(&super::super::COMPAT_SEARCH_ENABLED, &json!(true))
            .unwrap();
    layers
        .api
        .insert(super::super::COMPAT_SEARCH_ENABLED.path, search);
    // A pending change search does not need is not listed in `blocked_by`.
    let window = super::super::layers::api_setting(
        &super::super::STREAM_HLS_HISTORY_TOTAL_BYTES,
        &json!(300_000_000),
    )
    .unwrap();
    layers
        .api
        .insert(super::super::STREAM_HLS_HISTORY_TOTAL_BYTES.path, window);
    let mut next = evaluate(layers, &current, &fx.store.env, &[]).expect("valid as configured");
    assert!(!next.effective.acestream_services.enabled);
    assert!(next.pending(index_of(&super::super::STREAM_HLS_HISTORY_TOTAL_BYTES)));
    assert_eq!(
        next.blocked,
        BTreeMap::from([("compat.search.enabled", vec!["private.peers"])])
    );
    next.revision = 1;
    next.build_snapshot(&fx.store.env);
    *fx.store.state.write().unwrap() = Arc::new(next);

    let read = get_json(fx.app(), "/properties/compat.search.enabled").await;
    assert_eq!(read["pending"]["needs"], "restart");
    assert_eq!(read["pending"]["blocked_by"], json!(["private.peers"]));

    // The held change does not hold back a later one that can run now.
    let plain = || {
        Request::get("/plain")
            .header(header::HOST, "tv.example")
            .body(Body::empty())
            .unwrap()
    };
    let (status, _) = send(fx.app(), plain()).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"http.allowed_hosts": ["tv.example"]}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["applied"][0]["path"], "http.allowed_hosts");
    assert_eq!(body["pending"], json!([]));
    let (status, _) = send(fx.app(), plain()).await;
    assert_eq!(status, StatusCode::OK);
    let read = get_json(fx.app(), "/properties/compat.search.enabled").await;
    assert_eq!(read["pending"]["blocked_by"], json!(["private.peers"]));
    assert!(!fx.store.effective().acestream_services.enabled);
}

#[tokio::test]
async fn a_live_change_the_running_config_rejects_is_held() {
    // An embedder runs a private-mode `Config` that no layer or variable describes. Search
    // conflicts with private mode, as `build_runtime` checks, so turning it on is valid as
    // configured (the layers describe a public engine) but cannot run: it is held, not applied.
    let fx = fixture_with(&[], |config| {
        config.peer_policy =
            ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some("192.0.2.10:8621"))
                .unwrap();
    });
    let (status, body) = patch(fx.app(), json!({"set": {"compat.search.enabled": true}})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["applied"], json!([]), "{body}");
    assert_eq!(
        body["pending"][0]["path"], "compat.search.enabled",
        "{body}"
    );
    assert!(!fx.store.effective().acestream_services.enabled);
    assert!(!fx.guards.borrow().search);
    let read = get_json(fx.app(), "/properties/compat.search.enabled").await;
    assert_eq!(read["pending"]["needs"], "restart", "{read}");
    // Another live change in the same write still applies.
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"compat.search.enabled": true, "engine.max_sessions": 3}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["applied"][0]["path"], "engine.max_sessions", "{body}");
    assert_eq!(fx.manager.admission_status().1, Some(3));
    assert!(!fx.guards.borrow().search);
}

#[tokio::test]
async fn compound_settings_are_validated_with_the_candidate() {
    let fx = fixture(&[]);
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"discovery.catalog_hosts": ["not a host name!"]}}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        body["error"]["errors"][0]["path"],
        "discovery.catalog_hosts"
    );
    assert_eq!(fx.store.revision(), 0);
}

#[tokio::test]
async fn a_ts_startup_timeout_change_reaches_later_direct_requests() {
    let fx = fixture(&[]);
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"compat.ts_startup_timeout_ms": 5000}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["applied"][0]["path"], "compat.ts_startup_timeout_ms");
    assert_eq!(
        fx.sessions.direct_ts_startup_timeout(),
        Some(Duration::from_secs(5))
    );
    let (status, _) = patch(
        fx.app(),
        json!({"set": {"compat.ts_startup_timeout_ms": 0}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(fx.sessions.direct_ts_startup_timeout(), None);
}

#[tokio::test]
async fn engine_features_follow_each_revision() {
    let fx = fixture(&[]);
    let engine = get_json(fx.app(), "/engine").await;
    assert_eq!(engine["features"]["metrics"], false);
    assert_eq!(engine["properties"]["revision"], 0);
    let (status, _) = patch(
        fx.app(),
        json!({"set": {"diagnostics.metrics.enabled": true}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let engine = get_json(fx.app(), "/engine").await;
    assert_eq!(engine["features"]["metrics"], true);
    assert_eq!(engine["properties"]["revision"], 1);
    let (status, _) = patch(fx.app(), json!({"unset": ["diagnostics.metrics.enabled"]})).await;
    assert_eq!(status, StatusCode::OK);
    let engine = get_json(fx.app(), "/engine").await;
    assert_eq!(engine["features"]["metrics"], false);
    assert_eq!(engine["properties"]["revision"], 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_writes_with_one_revision_commit_exactly_one() {
    let fx = fixture(&[]);
    let write = |sessions: u64| {
        let app = fx.app();
        tokio::spawn(patch(
            app,
            json!({"set": {"engine.max_sessions": sessions}, "if_revision": 0}),
        ))
    };
    let (first, second) = tokio::join!(write(3), write(4));
    let mut statuses = [first.unwrap().0, second.unwrap().0];
    statuses.sort();
    assert_eq!(statuses, [StatusCode::OK, StatusCode::CONFLICT]);
    assert_eq!(fx.store.revision(), 1);
}

#[tokio::test]
async fn a_chunked_body_over_the_limit_is_refused() {
    let fx = fixture(&[]);
    // No Content-Length: the limit applies while the body is read.
    let chunk = bytes::Bytes::from(vec![b' '; 64 * 1024]);
    let chunks = (0..9).map(move |_| Ok::<_, std::io::Error>(chunk.clone()));
    let request = Request::patch("/properties")
        .header(header::HOST, "127.0.0.1:6878")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from_stream(futures::stream::iter(chunks)))
        .unwrap();
    assert!(request.headers().get(header::CONTENT_LENGTH).is_none());
    let (status, text) = send(fx.app(), request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{text}");
    assert!(text.contains("body_too_large"), "{text}");
    assert_eq!(fx.store.revision(), 0);
}

#[tokio::test]
async fn a_rebinding_page_is_stopped_by_the_host_guard_alone() {
    let fx = fixture(&[]);
    // A rebinding page is same-origin: its `Origin` names the `Host` it sends, so the
    // cross-site check passes it and the Host guard refuses it.
    let rebound = |host: &str| {
        Request::patch("/properties")
            .header(header::HOST, host)
            .header(header::ORIGIN, format!("http://{host}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({"set": {"engine.max_sessions": 1}}).to_string(),
            ))
            .unwrap()
    };
    let (status, text) = send(fx.app(), rebound("attacker.example:6878")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(text.contains("Host not allowed"), "{text}");
    assert_eq!(fx.store.revision(), 0);

    // With the guard off, any browser write is refused, and a native one still works.
    let (status, _) = patch(fx.app(), json!({"set": {"http.allowed_hosts": ["*"]}})).await;
    assert_eq!(status, StatusCode::OK);
    let (status, text) = send(fx.app(), rebound("attacker.example:6878")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(text.contains("host_guard_off"), "{text}");
    assert_eq!(fx.store.revision(), 1);
    let (status, _) = patch(fx.app(), json!({"set": {"engine.max_sessions": 1}})).await;
    assert_eq!(status, StatusCode::OK);
}

#[test]
fn secrets_from_every_layer_are_scrubbed_from_messages() {
    let fx = fixture(&[("OUTPACE_PROXY", PROXY_SECRET)]);
    let current = fx.store.state();
    let mut layers = (*current.layers).clone();
    layers.cli.insert(
        super::super::PROXY_URL.path,
        Setting {
            raw: Some(OsString::from(
                "socks5://cli-secret-sentinel@192.0.2.2:1080",
            )),
            display: String::new(),
            line: None,
            origin: None,
        },
    );
    let configured_raw = raws(&layers, &fx.store.env);
    let scrub = scrub_values(&layers, &fx.store.env, &current, &configured_raw, &[]);
    for secret in [PROXY_SECRET, "socks5://cli-secret-sentinel@192.0.2.2:1080"] {
        assert!(scrub.contains(&OsString::from(secret)), "{secret}");
        let error: Box<dyn std::error::Error> =
            format!("OUTPACE_PROXY_MODE cannot use proxy {secret}").into();
        assert_eq!(error_json(&*error, &scrub)["message"], "invalid value");
    }
    // A non-secret value is not scrubbed.
    assert!(!scrub.iter().any(|value| value
        == fx.store.state().configured_raw[index_of(&super::super::ENGINE_DATA_DIR)]
            .as_ref()
            .unwrap()));
}

#[tokio::test]
async fn pending_reports_the_running_value_and_derived_changes() {
    let fx = fixture(&[]);
    let running_cache = fx.store.effective().cache_dir.display().to_string();
    let other = TestDir::new("props-other-data");
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"http.bind": "0.0.0.0:6878", "engine.data_dir": other.to_str().unwrap()}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // No layer set `http.bind` at startup: the running default is reported, not "".
    let bind = get_json(fx.app(), "/properties/http.bind").await;
    assert_eq!(bind["pending"]["effective"], "127.0.0.1:6878", "{bind}");
    // `store.cache.dir` is derived from the data directory: its configured value moved with
    // it while the engine still uses the old one.
    let cache = get_json(fx.app(), "/properties/store.cache.dir").await;
    assert_ne!(cache["value"], running_cache.as_str(), "{cache}");
    assert_eq!(
        cache["pending"]["effective"],
        running_cache.as_str(),
        "{cache}"
    );
    let read = get_json(fx.app(), "/properties?prefix=store.cache.dir").await;
    assert_eq!(
        read["pending"]["restart"],
        json!(["engine.data_dir", "http.bind", "store.cache.dir"])
    );
}

#[tokio::test]
async fn a_live_write_keeps_running_values_it_does_not_change() {
    // An embedder's cap, set in `Config` without any layer or variable.
    let fx = fixture_with(&[], |config| config.max_sessions = 5);
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"diagnostics.metrics.enabled": true}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(fx.store.effective().metrics);
    assert_eq!(fx.store.effective().max_sessions, 5);
    assert_eq!(fx.manager.admission_status().1, Some(5));
    // Nothing is pending: the cap the engine runs is not a change, and no derived value moved.
    let read = get_json(fx.app(), "/properties").await;
    assert_eq!(
        read["pending"],
        json!({"reload": [], "restart": []}),
        "{}",
        read["pending"]
    );
    // The cap still reads back as the one the engine runs.
    let cap = &read["properties"]["engine.max_sessions"];
    assert_eq!(cap["value"], 5, "{cap}");
    assert_eq!(cap["pending"], JsonValue::Null, "{cap}");
    // An explicit cap write still applies.
    let (status, body) = patch(fx.app(), json!({"set": {"engine.max_sessions": 2}})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(fx.manager.admission_status().1, Some(2));
}

#[tokio::test]
async fn unsigned_integers_reach_the_property_parser() {
    let fx = fixture(&[]);
    // Above `i64::MAX`: a `usize` on a 64-bit build, as `--set` accepts it.
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"engine.max_sessions": 9_223_372_036_854_775_808_u64}}),
    )
    .await;
    if cfg!(target_pointer_width = "64") {
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            fx.store.effective().max_sessions as u64,
            9_223_372_036_854_775_808
        );
        // It reads back as the number that was set, not `null`.
        let read = get_json(fx.app(), "/properties/engine.max_sessions?layers=true").await;
        assert_eq!(read["source"], "api");
        assert_eq!(
            read["value"],
            json!(9_223_372_036_854_775_808_u64),
            "{read}"
        );
        let layers = read["layers"].as_array().unwrap();
        assert_eq!(
            layers.last().unwrap()["value"],
            json!(9_223_372_036_854_775_808_u64),
            "{read}"
        );
    } else {
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert_eq!(
            body["error"]["errors"][0]["code"], "invalid_value",
            "{body}"
        );
    }
    // Past `u64::MAX`, a fraction, a negative number and a string are still type errors.
    for value in [
        serde_json::from_str::<JsonValue>("18446744073709551616").unwrap(),
        json!(1.5),
        json!(-1),
        json!("4"),
    ] {
        let (status, body) = patch(fx.app(), json!({"set": {"engine.max_sessions": value}})).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{value}: {body}");
        assert_eq!(
            body["error"]["errors"][0]["code"], "invalid_type",
            "{value}: {body}"
        );
    }
}

#[cfg(target_pointer_width = "64")]
#[tokio::test]
async fn a_set_value_above_i64_max_reads_back_as_a_number() {
    let mut layers = Layers::default();
    let (prop, setting) =
        super::super::layers::parse_set("engine.max_sessions=9223372036854775808").unwrap();
    layers.cli.insert(prop.path, setting);
    let fx = fixture_layers(&[], layers, |_| {});
    let read = get_json(fx.app(), "/properties/engine.max_sessions?layers=true").await;
    assert_eq!(read["source"], "cli", "{read}");
    assert_eq!(
        read["value"],
        json!(9_223_372_036_854_775_808_u64),
        "{read}"
    );
    let layers = read["layers"].as_array().unwrap();
    assert_eq!(
        layers.last().unwrap()["value"],
        json!(9_223_372_036_854_775_808_u64),
        "{read}"
    );
}

#[tokio::test]
async fn repeated_unset_paths_are_reported_once_in_order() {
    let fx = fixture(&[]);
    let mut unset: Vec<String> = (0..20_000).map(|n| format!("no.such.path{n}")).collect();
    unset.insert(1, "no.such.path0".to_owned());
    let (status, body) = patch(fx.app(), json!({"unset": unset})).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let errors = body["error"]["errors"].as_array().unwrap();
    assert_eq!(errors.len(), 20_000);
    assert_eq!(errors[0]["path"], "no.such.path0");
    assert_eq!(errors[1]["path"], "no.such.path1");
}

/// The `stream.*` session properties apply to the next session (#792): a write publishes a new
/// session policy, and the manager's next session reads it.
#[tokio::test]
async fn session_properties_publish_a_new_session_policy() {
    let fx = fixture(&[]);
    let before = fx.session.borrow().clone();
    let (status, body) = patch(
        fx.app(),
        json!({"set": {
            "stream.session_buffer": 64,
            "stream.prefetch_pieces": 9,
            "stream.prebuffer.duration_ms": 0,
            "stream.recovery.max_active_upstreams": 6,
            "stream.hls.window_segments": 10,
            "stream.hls.startup_timeout_ms": 60000,
            "stream.hls.history.max_seconds": 30,
        }}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["applied"].as_array().unwrap().len(), 7, "{body}");
    assert!(body["pending"].as_array().unwrap().is_empty(), "{body}");
    let policy = fx.session.borrow().clone();
    assert!(!Arc::ptr_eq(&before, &policy));
    assert_eq!(policy.session_buffer, 64);
    assert_eq!(policy.prefetch_pieces, Some(9));
    assert_eq!(policy.startup_buffer.target_ms, 0);
    assert_eq!(policy.live_recovery.max_active_upstreams, 6);
    assert_eq!(policy.hls.window_segments, 10);
    assert_eq!(policy.hls.startup_timeout_ms, 60_000);
    assert_eq!(policy.hls_history.max_seconds, 30);
    // The history total stays a startup value until its own step.
    assert_eq!(
        policy.hls_history.global_max_bytes,
        before.hls_history.global_max_bytes
    );
    let read = get_json(fx.app(), "/properties/stream.hls.window_segments").await;
    assert_eq!(read["value"], 10, "{read}");
    assert!(read["pending"].is_null(), "{read}");

    // Unset restores the startup value for the next session.
    let (status, body) = patch(fx.app(), json!({"unset": ["stream.session_buffer"]})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(fx.session.borrow().session_buffer, 256);
}

/// A cross-field rule inside the session scope refuses the whole write, and nothing is
/// published.
#[tokio::test]
async fn an_invalid_session_change_publishes_nothing() {
    let fx = fixture(&[]);
    let before = fx.session.borrow().clone();
    let (status, body) = patch(
        fx.app(),
        json!({"set": {
            "stream.recovery.max_piece_advance": 1000,
            "stream.recovery.max_reasm_pieces_ahead": 500,
        }}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(fx.store.revision(), 0);
    assert!(Arc::ptr_eq(&before, &fx.session.borrow()));
}

/// A session value an embedder set in its `Config` without any layer still takes part in the
/// scope's cross-field rules: a change the running configuration would reject is held.
#[tokio::test]
async fn a_session_change_the_running_config_rejects_is_held() {
    let fx = fixture_with(&[], |config| {
        config.hls.window_segments = 4;
        config.hls.startup_segments = 2;
    });
    let (status, body) = patch(fx.app(), json!({"set": {"stream.hls.startup_segments": 6}})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["pending"][0]["path"], "stream.hls.startup_segments",
        "{body}"
    );
    assert_eq!(fx.store.effective().hls.startup_segments, 2);
    assert_eq!(fx.session.borrow().hls.startup_segments, 2);
}

/// The FFmpeg preflight runs in validation: a broken `stream.audio.ffmpeg_path` is refused
/// before anything applies, a dry run included, and no session ever sees it.
#[tokio::test]
async fn a_broken_ffmpeg_is_refused_before_it_applies() {
    let fx = fixture(&[]);
    let dir = TestDir::new("props-ffmpeg");
    let missing = dir.join("no-such-ffmpeg");
    for dry_run in [true, false] {
        let (status, body) = patch(
            fx.app(),
            json!({
                "set": {
                    "stream.audio.hls_normalize": true,
                    "stream.audio.ffmpeg_path": missing.to_str().unwrap(),
                },
                "dry_run": dry_run,
            }),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert_eq!(body["error"]["code"], "validation_failed", "{body}");
        assert_eq!(
            body["error"]["errors"][0]["path"], "stream.audio.ffmpeg_path",
            "{body}"
        );
        assert!(
            !body.to_string().contains("no-such-ffmpeg"),
            "the message never repeats the path: {body}"
        );
        assert_eq!(fx.store.revision(), 0);
        assert!(fx.session.borrow().normalizer().is_none());
        assert!(!fx.store.effective().hls_audio.normalize);
    }
    // Changing only the path while conversion is off runs no FFmpeg and applies.
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"stream.audio.ffmpeg_path": missing.to_str().unwrap()}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(fx.store.revision(), 1);
}

/// Turning conversion on prepares FFmpeg once and publishes it; switching between HLS-only and
/// shared conversion with the same executable reuses it.
#[tokio::test]
#[ignore = "requires OUTPACE_TEST_NORMALIZER_FFMPEG_PATH, a direct FFmpeg binary"]
async fn turning_audio_conversion_on_publishes_the_prepared_ffmpeg() {
    let ffmpeg = std::env::var("OUTPACE_TEST_NORMALIZER_FFMPEG_PATH")
        .expect("set OUTPACE_TEST_NORMALIZER_FFMPEG_PATH to a direct FFmpeg binary");
    let fx = fixture(&[]);
    let (status, body) = patch(
        fx.app(),
        json!({"set": {
            "stream.audio.hls_normalize": true,
            "stream.audio.ffmpeg_path": ffmpeg,
        }}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let policy = fx.session.borrow().clone();
    assert!(policy.hls_normalizer.is_some() && policy.live_normalizer.is_none());
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"stream.audio.hls_normalize": false, "stream.audio.live_normalize": true}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let next = fx.session.borrow().clone();
    assert!(next.hls_normalizer.is_none());
    assert_eq!(
        next.live_normalizer.as_ref().map(|n| &n.executable),
        policy.hls_normalizer.as_ref().map(|n| &n.executable)
    );
}

/// An embedder's running `Config` names its own FFmpeg, so the configured one differs from it
/// for good. A write to another property does not run the configured one, before or after the
/// first revision; a write that changes the configured conversion still does.
#[tokio::test]
async fn an_unrelated_write_does_not_probe_unchanged_configured_audio() {
    let dir = TestDir::new("props-ffmpeg-embedder");
    let configured = dir.join("configured-ffmpeg");
    let embedded = dir.join("embedded-ffmpeg");
    let extra = [
        ("OUTPACE_HLS_AUDIO_NORMALIZE", "1"),
        ("OUTPACE_FFMPEG_PATH", configured.to_str().unwrap()),
    ];
    let embed = |config: &mut Config| config.hls_audio.ffmpeg_path = embedded.clone();

    let fx = fixture_with(&extra, embed);
    for (revision, max) in [(1, 3), (2, 4)] {
        let (status, body) = patch(fx.app(), json!({"set": {"engine.max_sessions": max}})).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(fx.store.revision(), revision);
        assert_eq!(fx.store.effective().hls_audio.ffmpeg_path, embedded);
    }
    // The audio the engine would run next is still probed.
    let other = dir.join("other-ffmpeg");
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"stream.audio.ffmpeg_path": other.to_str().unwrap()}}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(fx.store.revision(), 2);

    // So is a changed configured conversion when the one that would run stays the same.
    let fx = fixture_with(&extra, embed);
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"stream.audio.live_normalize": true}}),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        body["error"]["errors"][0]["path"], "stream.audio.ffmpeg_path",
        "{body}"
    );
    assert_eq!(fx.store.revision(), 0);
}
