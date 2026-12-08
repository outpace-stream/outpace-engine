//! The `http_guards` scope of the runtime properties (design section 5.1): the Host guard,
//! media CORS and the route gates, published through one `watch` channel so a
//! `PATCH /properties` reaches the next request.
//!
//! Each request reads the current [`HttpGuards`] once: one uncontended read lock and an `Arc`
//! clone in [`layer`], and one read lock in each [`gate`] it passes. Nothing here runs per
//! chunk of a streaming body.

use super::host_guard::HostGuard;
use super::media_cors::{preflight, CorsFuture, Decision, MediaCors};
use crate::config::Config;
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse, Response};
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

/// The receiving end every guarded layer reads.
pub type GuardsRx = watch::Receiver<Arc<HttpGuards>>;

/// Wrap `router` (every route, including merged and instrumented ones) in the Host guard and,
/// inside it, media CORS, both read from `guards` on each request. A refused Host never gets
/// CORS headers, as with the static layers.
pub fn layer(router: axum::Router, guards: GuardsRx) -> axum::Router {
    router.layer(GuardsLayer(guards))
}

#[derive(Clone)]
struct GuardsLayer(GuardsRx);

impl<S> tower_layer::Layer<S> for GuardsLayer {
    type Service = GuardsService<S>;
    fn layer(&self, inner: S) -> Self::Service {
        GuardsService {
            inner,
            guards: self.0.clone(),
        }
    }
}

#[derive(Clone)]
struct GuardsService<S> {
    inner: S,
    guards: GuardsRx,
}

impl<S, B> tower_service::Service<Request<B>> for GuardsService<S>
where
    S: tower_service::Service<Request<B>, Response = Response>,
    S::Future: Unpin,
{
    type Response = Response;
    type Error = S::Error;
    type Future = futures::future::Either<
        std::future::Ready<Result<Response, S::Error>>,
        CorsFuture<S::Future>,
    >;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        // A refused request or an answered preflight consumes this readiness without calling
        // `inner`, which is fine for axum's always-ready `Router`.
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        use futures::future::Either;
        let guards = self.guards.borrow().clone();
        if let Some(response) = guards.host.as_ref().and_then(|host| host.refuse(&request)) {
            return Either::Left(std::future::ready(Ok(response)));
        }
        let annotation = match guards.cors.as_ref().map(|cors| cors.decide(&request)) {
            None | Some(Decision::Pass) => None,
            Some(Decision::Media(origin)) => Some(origin),
            Some(Decision::Preflight(origin)) => {
                return Either::Left(std::future::ready(Ok(preflight(origin))))
            }
        };
        Either::Right(CorsFuture {
            inner: self.inner.call(request),
            annotation,
        })
    }
}

/// Answer every route of `router` with an empty `404`, before method routing, while `open`
/// says its gate is closed: exactly what an unregistered path answers.
pub fn gate<S>(
    router: axum::Router<S>,
    guards: GuardsRx,
    open: fn(&HttpGuards) -> bool,
) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    router.layer(GateLayer { guards, open })
}

#[derive(Clone)]
struct GateLayer {
    guards: GuardsRx,
    open: fn(&HttpGuards) -> bool,
}

impl<S> tower_layer::Layer<S> for GateLayer {
    type Service = GateService<S>;
    fn layer(&self, inner: S) -> Self::Service {
        GateService {
            inner,
            guards: self.guards.clone(),
            open: self.open,
        }
    }
}

#[derive(Clone)]
struct GateService<S> {
    inner: S,
    guards: GuardsRx,
    open: fn(&HttpGuards) -> bool,
}

impl<S, B> tower_service::Service<Request<B>> for GateService<S>
where
    S: tower_service::Service<Request<B>, Response = Response>,
{
    type Response = Response;
    type Error = S::Error;
    type Future =
        futures::future::Either<std::future::Ready<Result<Response, S::Error>>, S::Future>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        use futures::future::Either;
        if (self.open)(&self.guards.borrow()) {
            Either::Right(self.inner.call(request))
        } else {
            Either::Left(std::future::ready(
                Ok(StatusCode::NOT_FOUND.into_response()),
            ))
        }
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

    /// Per-request cost of the live guards against the static layers they replace, in the
    /// default configuration (Host guard on, no media CORS origins, metrics off). Bounded and
    /// offline; run in release mode:
    /// `cargo test --release -p ace-engine http_guard_request_measurement -- --ignored --nocapture`
    #[tokio::test(flavor = "current_thread")]
    #[ignore = "bounded synthetic measurement; run in release mode"]
    async fn http_guard_request_measurement() {
        const REQUESTS: u32 = 200_000;
        let config = Config::default();
        let routes = || {
            Router::new().route(
                "/streams/{network}/{id}/seg/{seg}",
                get(|| async { "segment" }),
            )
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
            let app =
                crate::metrics::instrument_gated(routes(), manager(), &networks, Some(rx.clone()));
            (tx, layer(app, rx))
        };
        // The stack `main` assembled before this change: the static Host guard and, with
        // metrics on, `metrics::instrument` as an `axum::middleware::from_fn` doing the same
        // per-request work (matched route, method, clock, one locked map update).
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
        async fn run(app: &axum::Router) -> f64 {
            let start = Instant::now();
            for _ in 0..REQUESTS {
                let request = Request::get("/streams/ace/x/seg/1")
                    .header(axum::http::header::HOST, "127.0.0.1:6878")
                    .body(Body::empty())
                    .unwrap();
                let response = app.clone().oneshot(request).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
            }
            start.elapsed().as_nanos() as f64 / f64::from(REQUESTS)
        }
        let stacks = [&before_off, &after_off, &before_on, &after_on];
        // Warm up every stack, then interleave so none benefits from running later.
        for app in stacks {
            run(app).await;
        }
        let mut samples = [const { Vec::new() }; 4];
        for _ in 0..5 {
            for (app, samples) in stacks.iter().zip(samples.iter_mut()) {
                samples.push(run(app).await);
            }
        }
        let [before_off, after_off, before_on, after_on] = samples.map(|mut values| {
            values.sort_by(f64::total_cmp);
            values[values.len() / 2]
        });
        eprintln!(
            "http_guard_request_measurement ({REQUESTS} requests x 5, median ns/request): metrics off: before {before_off:.0}, after {after_off:.0}; metrics on: before {before_on:.0}, after {after_on:.0}"
        );
    }
}
