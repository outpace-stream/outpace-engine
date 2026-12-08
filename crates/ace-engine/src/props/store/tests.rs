use super::*;
use crate::http::guards::{self, GuardsRx};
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
    _dir: TestDir,
}

/// A store over a fixed environment (never the process one) with its data directory in a
/// fresh temporary directory, publishing to a guards channel and a manager.
fn fixture(extra: &[(&'static str, &str)]) -> Fixture {
    let dir = TestDir::new("props-store");
    let mut vars: BTreeMap<String, OsString> =
        BTreeMap::from([("OUTPACE_DATA_DIR".to_owned(), dir.as_os_str().to_owned())]);
    for (name, value) in extra {
        vars.insert((*name).to_owned(), OsString::from(value));
    }
    let env: Env = Arc::new(move |name| vars.get(name).cloned());
    let config = check(&raws(&Layers::default(), &env)).expect("valid test configuration");
    let (guards_tx, guards) = watch::channel(Arc::new(HttpGuards::from_config(&config)));
    let manager = crate::manager::StreamManager::new(crate::provider::ProviderRegistry::new());
    let store = PropertyStore::new(
        Layers::default(),
        config,
        env,
        Targets {
            guards: Some(guards_tx),
            manager: Some(manager.clone()),
            ..Targets::default()
        },
    );
    Fixture {
        store,
        guards,
        manager,
        _dir: dir,
    }
}

impl Fixture {
    /// The properties routes plus a gated `/gated` route and an ungated `/plain` one, behind
    /// the live guards layer, as the runtime assembles them.
    fn app(&self) -> Router {
        let gated = guards::gate(
            Router::new().route("/gated", get(|| async { "gated" })),
            self.guards.clone(),
            |guards| guards.compat,
        );
        let app = Router::new()
            .route("/plain", get(|| async { "plain" }))
            .route("/streams/test/x/seg/1", get(|| async { "segment" }))
            .merge(gated);
        let app = crate::props::api::mount_store(app, self.store.clone());
        guards::layer(app, self.guards.clone())
    }
}

async fn send(app: Router, request: Request<Body>) -> (StatusCode, String) {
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

async fn patch(app: Router, body: JsonValue) -> (StatusCode, JsonValue) {
    let (status, text) = send(app, patch_request(&body)).await;
    (status, serde_json::from_str(&text).unwrap())
}

async fn get_json(app: Router, uri: &str) -> JsonValue {
    let request = Request::get(uri)
        .header(header::HOST, "127.0.0.1:6878")
        .body(Body::empty())
        .unwrap();
    let (status, text) = send(app, request).await;
    assert_eq!(status, StatusCode::OK, "{uri}: {text}");
    serde_json::from_str(&text).unwrap()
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
    apply_wired(&mut effective, &next);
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
        json!({"set": {"engine.max_sessions": 2, "stream.hls.window_segments": 12}, "dry_run": true}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["dry_run"], true);
    assert_eq!(body["revision"], 0);
    assert_eq!(body["applied"][0]["path"], "engine.max_sessions");
    assert_eq!(body["pending"][0]["path"], "stream.hls.window_segments");
    assert_eq!(fx.store.revision(), 0);
    assert_eq!(fx.manager.admission_status().1, None);
    let read = get_json(
        fx.app(),
        "/properties?prefix=engine.max_sessions,stream.hls.window_segments",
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
            .uri("/gated")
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
    let request = Request::get("/gated")
        .header(header::HOST, "127.0.0.1:6878")
        .body(Body::empty())
        .unwrap();
    let (status, text) = send(fx.app(), request).await;
    assert_eq!((status, text.as_str()), (StatusCode::OK, "gated"));
}

#[tokio::test]
async fn other_changes_are_accepted_and_reported_pending() {
    let fx = fixture(&[("OUTPACE_HLS_WINDOW_SEGMENTS", "10")]);
    let (status, body) = patch(
        fx.app(),
        json!({"set": {"stream.hls.window_segments": 12, "http.bind": "0.0.0.0:6878"}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["revision"], 1);
    assert_eq!(body["applied"], json!([]));
    assert_eq!(
        body["pending"],
        json!([
            {"path": "http.bind", "needs": "restart", "apply": "reload", "reload_unit": "http"},
            {"path": "stream.hls.window_segments", "needs": "restart", "apply": "live", "effect": "new_hls_packagers"},
        ])
    );
    let read = get_json(
        fx.app(),
        "/properties?prefix=stream.hls.window_segments,http.bind",
    )
    .await;
    assert_eq!(read["revision"], 1);
    assert_eq!(
        read["pending"],
        json!({"reload": [], "restart": ["http.bind", "stream.hls.window_segments"]})
    );
    let window = &read["properties"]["stream.hls.window_segments"];
    assert_eq!(window["value"], 12);
    assert_eq!(window["source"], "api");
    assert_eq!(
        window["pending"],
        json!({"needs": "restart", "apply": "live", "effect": "new_hls_packagers", "effective": 10})
    );
    assert_eq!(
        crate::props::api::engine_json(Some(&fx.store)),
        json!({"revision": 1, "pending": {"reload": [], "restart": ["http.bind", "stream.hls.window_segments"]}})
    );
    // Unsetting restores the running value: nothing is pending any more.
    let (status, body) = patch(
        fx.app(),
        json!({"unset": ["stream.hls.window_segments", "http.bind"]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["pending"], json!([]));
    assert_eq!(body["applied"].as_array().unwrap().len(), 2);
    let read = get_json(fx.app(), "/properties?prefix=stream.hls.window_segments").await;
    assert_eq!(read["pending"]["restart"], json!([]));
    assert_eq!(
        read["properties"]["stream.hls.window_segments"]["source"],
        "env:OUTPACE_HLS_WINDOW_SEGMENTS"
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
    let mut next = evaluate(layers, &current, &fx.store.env, &[]).expect("valid as configured");
    assert!(!next.effective.acestream_services.enabled);
    assert_eq!(next.blocking_paths(), ["private.peers"]);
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
