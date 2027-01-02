//! The `http_guards` scope of the runtime properties (design section 5.1): the Host guard,
//! media CORS and the route gates, published through one `watch` channel so a
//! `PATCH /properties` reaches the next request.
//!
//! Each request reads the current [`HttpGuards`] once, in [`GuardedApp`]: one uncontended read
//! lock, no `Arc` clone. Nothing here runs per chunk of a streaming body.

use super::host_guard::HostGuard;
use super::media_cors::{preflight, CorsFuture, Decision, MediaCors};
use crate::config::Config;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::future::RouteFuture;
use std::convert::Infallible;
use std::sync::Arc;
use tokio::sync::watch;

/// The request guards and route gates the HTTP API applies now.
#[derive(Debug, Default)]
pub struct HttpGuards {
    /// `None` when `http.allowed_hosts` contains `*`: every Host is served.
    pub(crate) host: Option<Arc<HostGuard>>,
    /// `None` when `http.media_cors_origins` is empty: no response gets CORS headers.
    pub(crate) cors: Option<Arc<MediaCors>>,
    /// `compat.enabled`: the AceStream-compatible routes.
    pub compat: bool,
    /// `compat.search.enabled`: `GET /search`.
    pub search: bool,
    /// `cast.enabled`: the `/cast/*` routes.
    pub cast: bool,
    /// `diagnostics.metrics.enabled`: `GET /metrics` and request counting.
    pub metrics: bool,
}

impl HttpGuards {
    /// The guards `config` asks for.
    pub fn from_config(config: &Config) -> Self {
        Self {
            host: (!config.allowed_hosts.allows_any())
                .then(|| HostGuard::new(config.allowed_hosts.clone(), config.host_check)),
            cors: MediaCors::new(&config.media_cors_origins),
            compat: config.experimental_ace_compat,
            search: config.acestream_services.enabled,
            cast: config.enable_cast,
            metrics: config.metrics,
        }
    }
}

/// The receiving end [`GuardedApp`] reads.
pub type GuardsRx = watch::Receiver<Arc<HttpGuards>>;

/// The gate `path` sits behind, `None` for an ungated route. Matched on the raw path, as the
/// router matches it, so a gated path is exactly a path one of the gated routes can match:
///
/// - `compat.enabled`: the routes that admit new playback, `/ace/getstream` and
///   `/ace/manifest.m3u8`, and the service API, `/server/api` and `/webui/api/service`. The
///   lease routes (playback, playlists, segments, stat and stop under `/ace/*`) stay open: each
///   validates its token, so a lease admitted before the switch was turned off keeps playing
///   and no new one can be minted;
/// - `compat.search.enabled`: `/search`, but not `/search/*`, whose handlers read each source's
///   own switch;
/// - `cast.enabled`: `/cast/*`, except `POST /cast/targets/{target}/stop`, so a cast started
///   before the switch was turned off can still be stopped.
fn route_gate(method: &Method, path: &str) -> Option<fn(&HttpGuards) -> bool> {
    if matches!(
        path,
        "/ace/getstream" | "/ace/manifest.m3u8" | "/server/api" | "/webui/api/service"
    ) {
        Some(|guards| guards.compat)
    } else if path == "/search" {
        Some(|guards| guards.search)
    } else if let Some(rest) = path.strip_prefix("/cast/") {
        let stop = method == Method::POST
            && rest
                .strip_prefix("targets/")
                .and_then(|rest| rest.strip_suffix("/stop"))
                .is_some_and(|target| !target.is_empty() && !target.contains('/'));
        (!stop).then_some(|guards: &HttpGuards| guards.cast)
    } else {
        None
    }
}

/// The served HTTP API: every route, behind the Host guard and, inside it, media CORS, with
/// the compat, search and cast gates and the metrics switch, all read from one `watch` value
/// per request.
///
/// Built from two routers: `plain`, the routes as given, and `tracked`, the same routes
/// instrumented (`GET /metrics` and request counting). Each request goes to `tracked` while
/// `diagnostics.metrics.enabled` is on and to `plain` otherwise, so with metrics off a request
/// pays nothing for them. Serve it directly (`axum::serve`), never through `Router::layer`:
/// axum boxes every route again under a layer, which costs more than this whole dispatch.
/// A closed gate answers an empty `404` before routing, as an unregistered path does, and such
/// a request is never counted.
#[derive(Clone)]
pub struct GuardedApp(Arc<Dispatch>);

struct Dispatch {
    plain: axum::Router,
    tracked: axum::Router,
    guards: GuardsRx,
}

impl GuardedApp {
    /// Serve `app`, with `instrument` adding the metrics route and counting to a copy of it.
    pub fn new(
        app: axum::Router,
        instrument: impl FnOnce(axum::Router) -> axum::Router,
        guards: GuardsRx,
    ) -> Self {
        Self(Arc::new(Dispatch {
            plain: app.clone(),
            tracked: instrument(app),
            guards,
        }))
    }
}

impl tower_service::Service<Request<Body>> for GuardedApp {
    type Response = Response;
    type Error = Infallible;
    type Future = futures::future::Either<
        std::future::Ready<Result<Response, Infallible>>,
        CorsFuture<RouteFuture<Infallible>>,
    >;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        // axum's `Router` is always ready and holds no per-readiness reservation.
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        use futures::future::Either;
        let refuse = |response| Either::Left(std::future::ready(Ok(response)));
        let (annotation, metrics) = {
            // One read of the current guards, released before the route runs.
            let guards = self.0.guards.borrow();
            if let Some(response) = guards.host.as_ref().and_then(|host| host.refuse(&request)) {
                return refuse(response);
            }
            let annotation = match guards.cors.as_ref().map(|cors| cors.decide(&request)) {
                None | Some(Decision::Pass) => None,
                Some(Decision::Media(origin)) => Some(origin),
                Some(Decision::Preflight(origin)) => return refuse(preflight(origin)),
            };
            if route_gate(request.method(), request.uri().path()).is_some_and(|open| !open(&guards))
            {
                return refuse(StatusCode::NOT_FOUND.into_response());
            }
            (annotation, guards.metrics)
        };
        let mut router = if metrics {
            self.0.tracked.clone()
        } else {
            self.0.plain.clone()
        };
        Either::Right(CorsFuture {
            inner: router.call(request),
            annotation,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::routing::get;
    use axum::Router;
    use std::time::Instant;
    use tower::ServiceExt;

    /// Per-request cost of the live dispatch against the static layers it replaces, in the
    /// default configuration (Host guard on, no media CORS origins), with metrics off and on,
    /// on a native segment route and a compat `/ace/*` segment route. Bounded and offline; run
    /// in release mode:
    /// `cargo test --release -p engine http_guard_request_measurement -- --ignored --nocapture`
    #[tokio::test(flavor = "current_thread")]
    #[ignore = "bounded synthetic measurement; run in release mode"]
    async fn http_guard_request_measurement() {
        const REQUESTS: u32 = 200_000;
        const PATHS: [&str; 2] = ["/streams/ace/x/seg/1", "/ace/c/session/1.ts"];
        let config = Config::default();
        let routes = || {
            Router::new()
                .route(
                    "/streams/{network}/{id}/seg/{seg}",
                    get(|| async { "segment" }),
                )
                .route("/ace/c/{session}/{segment}", get(|| async { "segment" }))
        };
        let networks = ["ace".to_owned()];
        let manager =
            || crate::manager::StreamManager::new(crate::provider::ProviderRegistry::new());
        let static_guard = |app| {
            crate::http::host_guard::layer(app, config.allowed_hosts.clone(), config.host_check)
        };
        let live = |metrics: bool| {
            let mut guards = HttpGuards::from_config(&config);
            guards.metrics = metrics;
            let (tx, rx) = watch::channel(Arc::new(guards));
            let app = GuardedApp::new(
                routes(),
                |app| crate::metrics::instrument(app, manager(), &networks),
                rx,
            );
            (tx, app)
        };
        // The stack `main` assembled before this change: the static Host guard, compat routes
        // registered without a gate, and, with metrics on, `metrics::instrument` as an
        // `axum::middleware::from_fn` doing the same per-request work (matched route, method,
        // clock, one locked map update).
        let from_fn_metrics = |app: Router| {
            use axum::extract::{MatchedPath, Request as AxumRequest};
            use axum::middleware::Next;
            type Totals =
                std::sync::Mutex<std::collections::BTreeMap<(String, String, u16), (u64, f64)>>;
            let totals: Arc<Totals> = Arc::default();
            let app = app.route("/metrics", get(|| async { "" }));
            app.route_layer(axum::middleware::from_fn(
                move |request: AxumRequest, next: Next| {
                    let totals = totals.clone();
                    async move {
                        let Some(route) = request
                            .extensions()
                            .get::<MatchedPath>()
                            .map(|path| path.as_str().to_owned())
                        else {
                            return next.run(request).await;
                        };
                        let method = request.method().as_str().to_owned();
                        let start = Instant::now();
                        let response = next.run(request).await;
                        let mut totals = totals.lock().unwrap();
                        let entry = totals
                            .entry((route, method, response.status().as_u16()))
                            .or_default();
                        entry.0 += 1;
                        entry.1 += start.elapsed().as_secs_f64();
                        response
                    }
                },
            ))
        };
        let before_off = static_guard(routes());
        let before_on = static_guard(from_fn_metrics(routes()));
        let (_off_tx, after_off) = live(false);
        let (_on_tx, after_on) = live(true);
        async fn run<S>(app: &S, path: &str) -> f64
        where
            S: tower_service::Service<
                    Request<Body>,
                    Response = Response,
                    Error = std::convert::Infallible,
                > + Clone,
        {
            let start = Instant::now();
            for _ in 0..REQUESTS {
                let request = Request::get(path)
                    .header(axum::http::header::HOST, "127.0.0.1:6878")
                    .body(Body::empty())
                    .unwrap();
                let response = app.clone().oneshot(request).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
            }
            start.elapsed().as_nanos() as f64 / f64::from(REQUESTS)
        }
        async fn sample(stacks: (&Router, &GuardedApp, &Router, &GuardedApp), path: &str) {
            let (before_off, after_off, before_on, after_on) = stacks;
            // Warm up every stack, then interleave so none benefits from running later.
            run(before_off, path).await;
            run(after_off, path).await;
            run(before_on, path).await;
            run(after_on, path).await;
            let mut samples = [const { Vec::new() }; 4];
            for _ in 0..5 {
                samples[0].push(run(before_off, path).await);
                samples[1].push(run(after_off, path).await);
                samples[2].push(run(before_on, path).await);
                samples[3].push(run(after_on, path).await);
            }
            let [before_off, after_off, before_on, after_on] = samples.map(|mut values| {
                values.sort_by(f64::total_cmp);
                values[values.len() / 2]
            });
            eprintln!(
                "http_guard_request_measurement {path} ({REQUESTS} requests x 5, median ns/request): metrics off: before {before_off:.0}, after {after_off:.0}; metrics on: before {before_on:.0}, after {after_on:.0}"
            );
        }
        for path in PATHS {
            sample((&before_off, &after_off, &before_on, &after_on), path).await;
        }
    }

    /// Every gated path, and the ungated paths next to them.
    #[test]
    fn route_gates_cover_exactly_the_gated_routes() {
        let guards = |compat, search, cast| HttpGuards {
            compat,
            search,
            cast,
            ..HttpGuards::default()
        };
        let open = |method: Method, path: &str, guards: &HttpGuards| {
            route_gate(&method, path).is_none_or(|open| open(guards))
        };
        let all_closed = guards(false, false, false);
        for path in [
            "/ace/getstream",
            "/ace/manifest.m3u8",
            "/server/api",
            "/webui/api/service",
            "/search",
            "/cast/targets",
            "/cast/targets/one/play",
        ] {
            assert!(!open(Method::GET, path, &all_closed), "{path}");
        }
        // Stopping a running cast stays possible while cast is off; nothing else does.
        assert!(open(Method::POST, "/cast/targets/one/stop", &all_closed));
        assert!(!open(Method::GET, "/cast/targets/one/stop", &all_closed));
        assert!(!open(Method::POST, "/cast/targets//stop", &all_closed));
        assert!(!open(Method::POST, "/cast/targets/a/b/stop", &all_closed));
        for path in [
            "/streams/ace/x.m3u8",
            // Lease routes: their handlers refuse an unknown token.
            "/ace/c/session/1.ts",
            "/ace/r/id/token",
            "/ace/m/id/token.m3u8",
            "/ace/stat/id/token",
            "/ace/cmd/id/token",
            "/ace/hlsts/token",
            "/ace",
            "/acex/getstream",
            "/server/api/x",
            "/searchx",
            // Each search source has its own switch, which the handlers read.
            "/search/sources",
            "/search/streams",
            "/cast",
            "/properties",
            "/metrics",
        ] {
            assert!(open(Method::GET, path, &all_closed), "{path}");
        }
        assert!(open(
            Method::GET,
            "/ace/getstream",
            &guards(true, false, false)
        ));
        assert!(open(Method::GET, "/search", &guards(false, true, false)));
        assert!(open(
            Method::GET,
            "/cast/targets",
            &guards(false, false, true)
        ));
    }
}
