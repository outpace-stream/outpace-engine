//! Opt-in CORS for the read-only native media routes (`OUTPACE_MEDIA_CORS_ORIGINS`, #707).
//!
//! A dashboard page served from another origin can play HLS straight from the engine with
//! hls.js, which fetches manifests and segments with XHR and so needs CORS. This layer answers
//! that for an exact list of operator-configured origins, and only on `GET`/`HEAD` (plus the
//! matching `OPTIONS` preflight) of the media routes:
//!
//! - live HLS and TS: `/streams/{network}/{file}` (`{id}.m3u8`, `{id}.ts`, `{id}`) and
//!   `/streams/{network}/{id}/seg/{seg}`;
//! - VOD: `/vod/{network}/{id}`, `/vod/{network}/{id}/manifest.m3u8`,
//!   `/vod/{network}/{id}/seg/{seg}`;
//! - managed origin HLS: `/origin-hls/{token}/{resource}` (never `cmd`) and
//!   `/origin-hls/{token}/replay/{generation}/{resource}`.
//!
//! JSON API routes, state-changing routes and the compatibility `/ace/*` surface never get CORS
//! headers. Requests without an `Origin`, or with one not on the list, pass through untouched.
//! An empty list installs no layer, so the service stack is exactly the one without this
//! feature. The [`super::host_guard`] is separate and unchanged: it stays the outer layer.

use axum::http::{header, HeaderValue, Method, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Most `OUTPACE_MEDIA_CORS_ORIGINS` entries; matching is a linear scan.
const MAX_ENTRIES: usize = 16;
/// Longest accepted origin: scheme, a DNS-length host and a port.
const MAX_ORIGIN_LEN: usize = 8 + 253 + 6;
/// Response headers hls.js reads on media responses beyond the CORS-safelisted ones.
const EXPOSE_HEADERS: &str = "Content-Length, Content-Range, Accept-Ranges";
/// How long a browser may cache a successful preflight, in seconds.
const PREFLIGHT_MAX_AGE: &str = "600";

/// Browser origins allowed to read the media routes cross-origin, parsed from
/// `OUTPACE_MEDIA_CORS_ORIGINS`. Each entry is stored in the serialized form browsers send in
/// `Origin`: lowercase, without a default port. Serialized as the entry list; deserializing
/// validates it like [`Self::parse`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Vec<String>", into = "Vec<String>")]
pub struct MediaCorsOrigins(Vec<String>);

/// An invalid `OUTPACE_MEDIA_CORS_ORIGINS` value. The message never echoes the value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaCorsOriginsError {
    /// More than [`MAX_ENTRIES`] entries.
    TooMany,
    /// An entry that is not `http://host[:port]` or `https://host[:port]`.
    Invalid,
}

impl std::fmt::Display for MediaCorsOriginsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::TooMany => "lists more than 16 origins",
            Self::Invalid => {
                "entries must be exact origins like https://dash.example.com or http://192.0.2.10:8080 (no path, no wildcard)"
            }
        })
    }
}

impl std::error::Error for MediaCorsOriginsError {}

impl MediaCorsOrigins {
    /// Parse a comma-separated list of exact origins (`scheme://host[:port]`, scheme `http` or
    /// `https`). Empty entries are skipped. Wildcards, paths, user info and `null` are refused.
    pub fn parse(raw: &str) -> Result<Self, MediaCorsOriginsError> {
        let mut origins = Self::default();
        for entry in raw.split(',').map(str::trim).filter(|e| !e.is_empty()) {
            if origins.0.len() >= MAX_ENTRIES {
                return Err(MediaCorsOriginsError::TooMany);
            }
            let origin = normalize_origin(entry).ok_or(MediaCorsOriginsError::Invalid)?;
            if !origins.0.contains(&origin) {
                origins.0.push(origin);
            }
        }
        Ok(origins)
    }

    /// Whether no origin is configured (the default): no layer is installed.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// How many origins are listed.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    fn allows(&self, origin: &[u8]) -> bool {
        self.0
            .iter()
            .any(|o| o.as_bytes().eq_ignore_ascii_case(origin))
    }
}

impl TryFrom<Vec<String>> for MediaCorsOrigins {
    type Error = MediaCorsOriginsError;
    fn try_from(entries: Vec<String>) -> Result<Self, Self::Error> {
        Self::parse(&entries.join(","))
    }
}

impl From<MediaCorsOrigins> for Vec<String> {
    fn from(origins: MediaCorsOrigins) -> Self {
        origins.0
    }
}

/// The `Origin` serialization of `entry`, or `None` when it is not an exact http(s) origin.
fn normalize_origin(entry: &str) -> Option<String> {
    if entry.len() > MAX_ORIGIN_LEN || !entry.is_ascii() {
        return None;
    }
    let lower = entry.to_ascii_lowercase();
    let (scheme, rest) = lower.split_once("://")?;
    let default_port = match scheme {
        "http" => "80",
        "https" => "443",
        _ => return None,
    };
    // Anything after the authority (path, query, fragment, even a lone `/`) or user info.
    if rest.is_empty() || rest.contains(['/', '?', '#', '@']) {
        return None;
    }
    let (host, port) = if let Some(v6) = rest.strip_prefix('[') {
        let (addr, after) = v6.split_once(']')?;
        // Browsers serialize the address in its canonical compressed form.
        let addr = addr.parse::<std::net::Ipv6Addr>().ok()?;
        // Browsers write an IPv4-mapped address in hex (`[::ffff:c000:20a]`), Rust in dotted
        // form, so such an entry could never match. Refuse it; list the IPv4 origin instead.
        if addr.to_ipv4_mapped().is_some() {
            return None;
        }
        let port = match after {
            "" => None,
            _ => Some(after.strip_prefix(':')?),
        };
        (std::borrow::Cow::Owned(format!("[{addr}]")), port)
    } else {
        let (host, port) = match rest.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (rest, None),
        };
        // One final DNS root dot (`dash.example.com.`) is allowed and kept: browsers keep it
        // in `Origin`, and the dotted and undotted origins are distinct. Interior empty labels
        // (`dash..example.com`) are not.
        let labels = host.strip_suffix('.').unwrap_or(host);
        let valid = !labels.is_empty()
            && labels.len() <= 253
            && labels
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
            && !labels.split('.').any(str::is_empty);
        if !valid {
            return None;
        }
        (std::borrow::Cow::Borrowed(host), port)
    };
    let port = match port {
        None => None,
        Some(port) => {
            let value =
                (!port.is_empty() && port.len() <= 5 && port.bytes().all(|b| b.is_ascii_digit()))
                    .then(|| port.parse::<u16>().ok())
                    .flatten()
                    .filter(|&p| p != 0)?;
            // Browsers omit the scheme's default port from `Origin`.
            (value.to_string() != default_port).then(|| value.to_string())
        }
    };
    Some(match port {
        Some(port) => format!("{scheme}://{host}:{port}"),
        None => format!("{scheme}://{host}"),
    })
}

/// Whether `path` is one of the native media routes listed in the module docs. Pure, so the
/// classification is tested against the router's route table without serving anything.
pub(crate) fn is_media_path(path: &str) -> bool {
    let Some(rest) = path.strip_prefix('/') else {
        return false;
    };
    let mut parts = [""; 6];
    let mut count = 0;
    for part in rest.split('/') {
        if part.is_empty() || count == parts.len() {
            return false;
        }
        parts[count] = part;
        count += 1;
    }
    match &parts[..count] {
        ["streams", _, _] => true,
        ["streams", _, _, "seg", _] => true,
        ["vod", _, _] => true,
        ["vod", _, _, "manifest.m3u8"] => true,
        ["vod", _, _, "seg", _] => true,
        // `/origin-hls/status` has two segments; `/origin-hls/{token}/cmd` runs commands.
        ["origin-hls", _, resource] => *resource != "cmd",
        ["origin-hls", _, "replay", _, _] => true,
        _ => false,
    }
}

/// What the layer does with one request.
pub(super) enum Decision {
    /// Not ours: hand the request on untouched.
    Pass,
    /// A media `GET`/`HEAD`. Its response always gets `Vary: Origin`, so a shared cache keeps
    /// the CORS and CORS-less copies apart; a listed origin also gets the CORS headers.
    Media(Option<HeaderValue>),
    /// A preflight for a media `GET`/`HEAD` from a listed origin: answer it here.
    Preflight(HeaderValue),
}

#[derive(Debug)]
pub(crate) struct MediaCors {
    origins: MediaCorsOrigins,
}

impl MediaCors {
    /// The layer for `origins`; `None` when there is none, so no response changes.
    pub(crate) fn new(origins: &MediaCorsOrigins) -> Option<Arc<Self>> {
        (!origins.is_empty()).then(|| {
            Arc::new(MediaCors {
                origins: origins.clone(),
            })
        })
    }

    pub(super) fn decide<B>(&self, request: &Request<B>) -> Decision {
        let method = request.method();
        let preflight = method == Method::OPTIONS;
        if !(preflight || method == Method::GET || method == Method::HEAD)
            || !is_media_path(request.uri().path())
        {
            return Decision::Pass;
        }
        let origin = request
            .headers()
            .get(header::ORIGIN)
            .filter(|origin| self.origins.allows(origin.as_bytes()));
        if !preflight {
            return Decision::Media(origin.cloned());
        }
        let Some(origin) = origin else {
            return Decision::Pass;
        };
        let requested = request
            .headers()
            .get(header::ACCESS_CONTROL_REQUEST_METHOD)
            .map(HeaderValue::as_bytes);
        match requested {
            Some(b"GET" | b"HEAD") => Decision::Preflight(origin.clone()),
            _ => Decision::Pass,
        }
    }
}

fn annotate(response: &mut Response, origin: Option<HeaderValue>) {
    let headers = response.headers_mut();
    if let Some(origin) = origin {
        headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        headers.insert(
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            HeaderValue::from_static(EXPOSE_HEADERS),
        );
    }
    headers.append(header::VARY, HeaderValue::from_static("Origin"));
}

pub(super) fn preflight(origin: HeaderValue) -> Response {
    let mut response = StatusCode::NO_CONTENT.into_response();
    let headers = response.headers_mut();
    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, HEAD"),
    );
    // hls.js sends `Range` for byte-range segments; nothing else is allowed.
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("Range"),
    );
    headers.insert(
        header::ACCESS_CONTROL_MAX_AGE,
        HeaderValue::from_static(PREFLIGHT_MAX_AGE),
    );
    headers.insert(
        header::VARY,
        HeaderValue::from_static(
            "Origin, Access-Control-Request-Method, Access-Control-Request-Headers",
        ),
    );
    response
}

/// Tower layer for [`MediaCors`]. Hand-written like the host guard's: no boxing, and a
/// request that is not a media read goes straight through [`CorsFuture`] untouched.
#[derive(Clone)]
struct CorsLayer(Arc<MediaCors>);

impl<S> tower_layer::Layer<S> for CorsLayer {
    type Service = CorsService<S>;
    fn layer(&self, inner: S) -> Self::Service {
        CorsService {
            inner,
            cors: self.0.clone(),
        }
    }
}

#[derive(Clone)]
struct CorsService<S> {
    inner: S,
    cors: Arc<MediaCors>,
}

/// The inner response future, plus the headers to add once it resolves (`None`: none).
/// Requiring an `Unpin` inner future (axum's route future is) keeps this a plain struct with
/// no pin projection, no boxing and no extra dependency.
pub(super) struct CorsFuture<F> {
    pub(super) inner: F,
    pub(super) annotation: Option<Option<HeaderValue>>,
}

impl<F, E> std::future::Future for CorsFuture<F>
where
    F: std::future::Future<Output = Result<Response, E>> + Unpin,
{
    type Output = Result<Response, E>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        let mut result = std::task::ready!(std::pin::Pin::new(&mut this.inner).poll(cx));
        if let (Ok(response), Some(origin)) = (&mut result, this.annotation.take()) {
            annotate(response, origin);
        }
        std::task::Poll::Ready(result)
    }
}

impl<S, B> tower_service::Service<Request<B>> for CorsService<S>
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
        // A preflight answered here consumes this readiness without calling `inner`. That is
        // fine for axum's `Router`, which is always ready and holds no per-readiness reservation.
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        use futures::future::Either;
        let annotation = match self.cors.decide(&request) {
            Decision::Pass => None,
            Decision::Media(origin) => Some(origin),
            // Answered here, so `metrics::instrument` (an inner layer) never counts preflights.
            Decision::Preflight(origin) => {
                return Either::Left(std::future::ready(Ok(preflight(origin))))
            }
        };
        Either::Right(CorsFuture {
            inner: self.inner.call(request),
            annotation,
        })
    }
}

/// Wrap `router` in the media CORS layer. With no configured origin the router is returned
/// as is, so the default service stack and every response are unchanged.
pub fn layer(router: axum::Router, origins: &MediaCorsOrigins) -> axum::Router {
    if origins.is_empty() {
        return router;
    }
    router.layer(CorsLayer(Arc::new(MediaCors {
        origins: origins.clone(),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_normalizes_exact_origins() {
        let origins = MediaCorsOrigins::parse(
            " https://Dash.Example.com , ,http://192.0.2.10:8080,https://dash.example.com:443,http://[::1]:80,http://[2001:DB8:0::1]:8080,http://outpace:6878 ",
        )
        .unwrap();
        assert_eq!(
            Vec::<String>::from(origins),
            [
                "https://dash.example.com",
                "http://192.0.2.10:8080",
                "http://[::1]",
                "http://[2001:db8::1]:8080",
                "http://outpace:6878",
            ]
        );
        // A final DNS root dot is preserved: it is a distinct origin from the undotted one.
        let dotted =
            MediaCorsOrigins::parse("https://Dash.Example.com.,https://dash.example.com.:8443")
                .unwrap();
        assert!(dotted.allows(b"https://dash.example.com."));
        assert!(!dotted.allows(b"https://dash.example.com"));
        assert_eq!(
            Vec::<String>::from(dotted),
            [
                "https://dash.example.com.",
                "https://dash.example.com.:8443"
            ]
        );
        assert!(MediaCorsOrigins::parse("").unwrap().is_empty());
        assert!(MediaCorsOrigins::parse(" , ").unwrap().is_empty());
    }

    #[test]
    fn refuses_wildcards_paths_and_non_http_origins() {
        for raw in [
            "*",
            "null",
            "dash.example.com",
            "https://*.example.com",
            "https://dash.example.com/",
            "https://dash.example.com/app",
            "https://dash.example.com?x=1",
            "https://dash.example.com#x",
            "https://user@dash.example.com",
            "ftp://dash.example.com",
            "file://",
            "https://",
            "https://dash..example.com",
            "https://dash.example.com..",
            "https://.",
            "https://.dash.example.com",
            "https://dash.example.com:",
            "https://dash.example.com:0",
            "https://dash.example.com:65536",
            "https://dash.example.com:8x",
            "http://[::1",
            "http://[not-v6]",
            "http://[::1]x",
            "http://[::ffff:192.0.2.10]:8080",
            "http://[::ffff:c000:20a]",
            "https://dásh.example.com",
            "https://dash_example.com",
        ] {
            assert_eq!(
                MediaCorsOrigins::parse(raw),
                Err(MediaCorsOriginsError::Invalid),
                "{raw}"
            );
        }
        let many = (0..17)
            .map(|i| format!("https://d{i}.example"))
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(
            MediaCorsOrigins::parse(&many),
            Err(MediaCorsOriginsError::TooMany)
        );
    }

    #[test]
    fn deserializing_validates_like_parse() {
        let ok: MediaCorsOrigins =
            serde_json::from_value(serde_json::json!(["https://Dash.example"])).unwrap();
        assert_eq!(Vec::<String>::from(ok), ["https://dash.example"]);
        assert!(serde_json::from_value::<MediaCorsOrigins>(serde_json::json!(["*"])).is_err());
    }

    #[test]
    fn classifies_only_native_media_routes() {
        for path in [
            "/streams/acestream/0123456789abcdef0123456789abcdef01234567.m3u8",
            "/streams/test/demo.ts",
            "/streams/test/demo",
            "/streams/test/demo/seg/12.ts",
            "/vod/test/demo",
            "/vod/test/demo/manifest.m3u8",
            "/vod/test/demo/seg/3.ts",
            "/origin-hls/tok/0.m3u8",
            "/origin-hls/tok/seg-5.ts",
            "/origin-hls/tok/replay/2/0.m3u8",
        ] {
            assert!(is_media_path(path), "{path}");
        }
        for path in [
            "/",
            "",
            "/healthz",
            "/streams",
            "/streams/",
            "/streams/test",
            "/streams/test/demo/status",
            "/streams/test/demo/peers",
            "/streams/test/demo/pieces",
            "/streams/test/demo/seg",
            "/streams/test/demo/seg/",
            "/streams//demo.m3u8",
            "/streams/test/demo.m3u8/",
            "/streams/test/demo/seg/1/x",
            "/vod/test",
            "/vod/test/demo/other",
            "/vod/test/demo/seg/1/x",
            "/origin-hls/status",
            "/origin-hls/tok",
            "/origin-hls/tok/cmd",
            "/origin-hls/tok/replay/2",
            "/broadcast/name",
            "/broadcast/name/source",
            "/broadcast/name/peers",
            "/broadcasts",
            "/ace/getstream",
            "/ace/manifest.m3u8",
            "/ace/c/session/1.ts",
            "/ace/r/id/token",
            "/ace/m/id/manifest.m3u8",
            "/server/api",
            "/webui/api/service",
            "/search",
            "/cast/renderers",
            "/networks",
            "/network-policy",
            "/debug/memstats",
            "/engine",
            "/metrics",
            "/support/sources",
        ] {
            assert!(!is_media_path(path), "{path}");
        }
    }
}
