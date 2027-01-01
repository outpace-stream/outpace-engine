//! The live route gates and the metrics switch, on the real routes `router_with_gates`
//! registers, served by [`guards::GuardedApp`] as the runtime serves them.
use super::*;
use crate::acestream_search::offline_service;
use crate::http::guards::{GuardedApp, HttpGuards};
use tokio::sync::watch;

fn gated_app() -> (GuardedApp, watch::Sender<Arc<HttpGuards>>) {
    let mut state = state();
    state.search = Some(Search::acestream_only(offline_service(Ok(
        br#"{"total":0,"time":0.0,"results":[]}"#.to_vec(),
    ))));
    let cast = Arc::new(crate::cast::CastService::new());
    cast.set_http_bind("192.168.1.2:6878".parse().unwrap());
    let manager = state.manager.clone();
    let app = router_with_gates(state, None, Some(cast), true);
    // Everything off, as `HttpGuards::default()`, with the Host guard off too.
    let (tx, rx) = watch::channel(Arc::new(HttpGuards::default()));
    let app = GuardedApp::new(
        app,
        |app| crate::metrics::instrument(app, manager, &["test".to_owned()]),
        rx,
    );
    (app, tx)
}

async fn call(app: &GuardedApp, method: &str, uri: &str) -> (StatusCode, String) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header(axum::http::header::HOST, "127.0.0.1:6878")
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&body).into_owned())
}

fn set(tx: &watch::Sender<Arc<HttpGuards>>, change: impl FnOnce(&mut HttpGuards)) {
    let mut guards = HttpGuards {
        compat: tx.borrow().compat,
        search: tx.borrow().search,
        cast: tx.borrow().cast,
        metrics: tx.borrow().metrics,
        ..HttpGuards::default()
    };
    change(&mut guards);
    tx.send_replace(Arc::new(guards));
}

#[tokio::test]
async fn gates_open_and_close_the_real_routes() {
    let (app, tx) = gated_app();
    let routes = [
        ("GET", "/server/api?method=get_version"),
        ("GET", "/webui/api/service?method=get_version"),
        ("GET", "/search"),
        ("GET", "/cast/targets/abc/status"),
    ];
    // Closed: an empty 404, as an unregistered path answers.
    for (method, uri) in routes {
        assert_eq!(
            call(&app, method, uri).await,
            (StatusCode::NOT_FOUND, String::new()),
            "{uri}"
        );
    }
    let (status, body) = call(&app, "GET", "/ace/getstream").await;
    assert_eq!((status, body.as_str()), (StatusCode::NOT_FOUND, ""));

    set(&tx, |guards| guards.compat = true);
    for uri in [
        "/server/api?method=get_version",
        "/webui/api/service?method=get_version",
    ] {
        assert_eq!(call(&app, "GET", uri).await.0, StatusCode::OK, "{uri}");
    }
    // The compat handler answers now: a request without an id is its own error, not the gate.
    assert_ne!(
        call(&app, "GET", "/ace/getstream").await,
        (StatusCode::NOT_FOUND, String::new())
    );
    assert_eq!(call(&app, "GET", "/search").await.0, StatusCode::NOT_FOUND);

    set(&tx, |guards| guards.search = true);
    assert_eq!(call(&app, "GET", "/search").await.0, StatusCode::OK);

    set(&tx, |guards| guards.cast = true);
    let (status, body) = call(&app, "GET", "/cast/targets/abc/status").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(body.contains("unknown_target"), "{body}");

    // Closing them again takes effect on the next request.
    set(&tx, |guards| {
        guards.compat = false;
        guards.search = false;
        guards.cast = false;
    });
    for (method, uri) in routes {
        assert_eq!(
            call(&app, method, uri).await,
            (StatusCode::NOT_FOUND, String::new()),
            "{uri}"
        );
    }
}

#[tokio::test]
async fn a_cast_can_be_stopped_while_cast_is_off() {
    let (app, _tx) = gated_app();
    // The stop route reaches the cast service (which knows no such target); nothing else does.
    let (status, body) = call(&app, "POST", "/cast/targets/abc/stop").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(body.contains("unknown_target"), "{body}");
    assert_eq!(
        call(&app, "POST", "/cast/targets/abc/play").await,
        (StatusCode::NOT_FOUND, String::new())
    );
}

#[tokio::test]
async fn metrics_counting_stops_and_resumes() {
    let (app, tx) = gated_app();
    let healthz_count = |text: &str| -> u64 {
        text.lines()
            .find(|line| {
                line.starts_with("outpace_http_requests_total{")
                    && line.contains("route=\"/healthz\"")
            })
            .and_then(|line| line.rsplit(' ').next())
            .map_or(0, |count| count.parse().unwrap())
    };
    // Off: `/metrics` is not a route, and requests are not counted.
    assert_eq!(
        call(&app, "GET", "/metrics").await,
        (StatusCode::NOT_FOUND, String::new())
    );
    call(&app, "GET", "/healthz").await;

    set(&tx, |guards| guards.metrics = true);
    call(&app, "GET", "/healthz").await;
    call(&app, "GET", "/healthz").await;
    let (status, text) = call(&app, "GET", "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(healthz_count(&text), 2, "{text}");

    set(&tx, |guards| guards.metrics = false);
    call(&app, "GET", "/healthz").await;
    assert_eq!(call(&app, "GET", "/metrics").await.0, StatusCode::NOT_FOUND);

    // On again: counting resumes from where it stopped.
    set(&tx, |guards| guards.metrics = true);
    call(&app, "GET", "/healthz").await;
    let (_, text) = call(&app, "GET", "/metrics").await;
    assert_eq!(healthz_count(&text), 3, "{text}");
}

/// Closing the compat gate refuses new admissions only: a lease minted before keeps reaching
/// its handlers, which still validate the token.
#[tokio::test]
async fn closing_compat_keeps_existing_leases_reachable() {
    let (app, tx) = gated_app();
    set(&tx, |guards| guards.compat = true);
    let (status, body) = call(
        &app,
        "GET",
        "/ace/getstream?format=json&infohash=0123456789abcdef0123456789abcdef01234567",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let body: serde_json::Value = serde_json::from_str(&body).unwrap();
    let stat = body["response"]["stat_url"]
        .as_str()
        .and_then(|url| url.strip_prefix("http://127.0.0.1:6878"))
        .expect("a stat URL")
        .to_owned();

    set(&tx, |guards| guards.compat = false);
    // New admissions answer the gate's empty 404...
    for uri in [
        "/ace/getstream?format=json&infohash=0123456789abcdef0123456789abcdef01234567",
        "/ace/manifest.m3u8?infohash=0123456789abcdef0123456789abcdef01234567",
    ] {
        assert_eq!(
            call(&app, "GET", uri).await,
            (StatusCode::NOT_FOUND, String::new()),
            "{uri}"
        );
    }
    // ...while the minted lease still reaches its handler and is accepted.
    let (status, body) = call(&app, "GET", &stat).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let polled: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(polled["error"].is_null(), "{polled}");
    // An unknown lease is still refused, by the handler.
    let (_, body) = call(&app, "GET", "/ace/stat/x/unknown").await;
    assert!(body.contains("invalid or expired"), "{body}");
}
