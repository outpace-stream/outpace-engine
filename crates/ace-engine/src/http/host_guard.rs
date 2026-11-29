//! DNS-rebinding guard for the HTTP API (#584).
//!
//! A page on `attacker.example` can re-resolve its own name to `127.0.0.1` or to this
//! daemon's LAN address. The browser then treats the daemon as same-origin with the attacking
//! page. It sends `Host: attacker.example:6878`, so neither CORS nor the [`super::cross_site`]
//! `Origin`-vs-`Host` check can tell the request apart from a legitimate one. The only reliable
//! signal is the `Host` header itself. A rebinding attack always carries a name in public DNS,
//! because the attacker has to control its records.
//!
//! So the guard accepts every `Host` an attacker cannot rebind:
//! - IP literals (a browser sends the literal it connected to, never a rebindable name);
//! - `localhost` and `*.localhost` (browsers resolve these to loopback without DNS);
//! - single-label names such as Docker service names or a LAN host name (`outpace`), which only
//!   resolve through local search domains, never through a public zone;
//! - names under special-use suffixes that public DNS never delegates (`.local`, `.internal`,
//!   `.home.arpa`, `.lan`, `.localdomain`);
//! - names the operator lists in `OUTPACE_ALLOWED_HOSTS`, for reverse proxies and public
//!   names. `*` turns the guard off.
//!
//! Every other dotted name gets `403` on every route. A request without `Host` (HTTP/1.0 tools)
//! is allowed, because browsers always send one.

use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Suffixes that public DNS never delegates, so an attacker cannot point them at a victim.
const LOCAL_SUFFIXES: &[&str] = &[
    ".localhost",
    ".local",
    ".internal",
    ".home.arpa",
    ".lan",
    ".localdomain",
];

/// Longest `OUTPACE_ALLOWED_HOSTS` entry, the DNS name limit.
const MAX_HOST_LEN: usize = 253;
/// Most `OUTPACE_ALLOWED_HOSTS` entries; matching is a linear scan.
const MAX_ENTRIES: usize = 64;

/// Operator-allowed `Host` names, parsed from `OUTPACE_ALLOWED_HOSTS`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AllowedHosts {
    any: bool,
    /// Lowercase exact names.
    exact: Vec<String>,
    /// Lowercase suffixes with their leading dot (`*.example.com` → `.example.com`).
    suffixes: Vec<String>,
}

/// An invalid `OUTPACE_ALLOWED_HOSTS` value. The message never echoes the value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllowedHostsError(&'static str);

impl std::fmt::Display for AllowedHostsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for AllowedHostsError {}

impl AllowedHosts {
    /// Parse a comma-separated list of host names. Each entry is an exact name, a
    /// `*.example.com` (or `.example.com`) suffix that matches subdomains only, or `*` alone,
    /// which allows any `Host`. Empty entries are skipped; ports are not accepted.
    pub fn parse(raw: &str) -> Result<Self, AllowedHostsError> {
        let mut hosts = Self::default();
        for entry in raw.split(',').map(str::trim).filter(|e| !e.is_empty()) {
            hosts.add(entry)?;
        }
        Ok(hosts)
    }

    /// Add one entry with the [`Self::parse`] syntax.
    pub fn add(&mut self, entry: &str) -> Result<(), AllowedHostsError> {
        if self.exact.len() + self.suffixes.len() >= MAX_ENTRIES {
            return Err(AllowedHostsError("lists more than 64 hosts"));
        }
        if entry == "*" {
            self.any = true;
            return Ok(());
        }
        let entry = entry.trim_end_matches('.').to_ascii_lowercase();
        let (suffix, name) = match entry.strip_prefix("*.").or_else(|| entry.strip_prefix('.')) {
            Some(name) => (true, name),
            None => (false, entry.as_str()),
        };
        if name.is_empty()
            || name.len() > MAX_HOST_LEN
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.' || b == b'_')
            || name.split('.').any(str::is_empty)
        {
            return Err(AllowedHostsError(
                "entries must be host names (no port or scheme), *.suffix, or *",
            ));
        }
        if suffix {
            self.suffixes.push(format!(".{name}"));
        } else {
            self.exact.push(name.to_string());
        }
        Ok(())
    }

    /// Whether the guard accepts every `Host`.
    pub fn allows_any(&self) -> bool {
        self.any
    }

    fn contains(&self, name: &str) -> bool {
        self.any
            || self.exact.iter().any(|e| e == name)
            || self.suffixes.iter().any(|s| name.ends_with(s.as_str()))
    }
}

/// The guard's shared state.
#[derive(Debug)]
pub struct HostGuard {
    allowed: AllowedHosts,
    rejected: AtomicU64,
}

impl HostGuard {
    pub fn new(allowed: AllowedHosts) -> Arc<Self> {
        Arc::new(Self {
            allowed,
            rejected: AtomicU64::new(0),
        })
    }

    /// Whether a raw `Host` header value is acceptable. `name` comparisons are ASCII
    /// case-insensitive and ignore the port and a trailing dot. No allocation unless the
    /// value has uppercase letters.
    pub fn allows(&self, host: &[u8]) -> bool {
        if self.allowed.any {
            return true;
        }
        let Ok(host) = std::str::from_utf8(host) else {
            return false;
        };
        let Some(name) = host_name(host) else {
            return false;
        };
        if name.starts_with('[') {
            // `[v6]`: an IP literal if it parses.
            return name
                .strip_prefix('[')
                .and_then(|n| n.strip_suffix(']'))
                .is_some_and(|n| n.parse::<std::net::Ipv6Addr>().is_ok());
        }
        if name.parse::<IpAddr>().is_ok() {
            return true;
        }
        let lower;
        let name = if name.bytes().any(|b| b.is_ascii_uppercase()) {
            lower = name.to_ascii_lowercase();
            lower.as_str()
        } else {
            name
        };
        name == "localhost"
            || !name.contains('.')
            || LOCAL_SUFFIXES.iter().any(|s| name.ends_with(s))
            || self.allowed.contains(name)
    }
}

/// Strip the optional `:port` and trailing dot from a `Host` value; `None` when it is empty
/// or malformed.
fn host_name(host: &str) -> Option<&str> {
    let host = host.trim();
    let name = if host.starts_with('[') {
        // `[v6]` or `[v6]:port`.
        let end = host.find(']')?;
        let (name, rest) = host.split_at(end + 1);
        if !(rest.is_empty() || rest.strip_prefix(':').is_some_and(valid_port)) {
            return None;
        }
        name
    } else {
        match host.rsplit_once(':') {
            Some((name, port)) if valid_port(port) => name,
            Some(_) => return None,
            None => host,
        }
    };
    let name = name.strip_suffix('.').unwrap_or(name);
    (!name.is_empty()).then_some(name)
}

fn valid_port(port: &str) -> bool {
    !port.is_empty() && port.len() <= 5 && port.bytes().all(|b| b.is_ascii_digit())
}

impl HostGuard {
    /// The `403` response for a request the guard refuses, or `None` to pass it on.
    fn refuse<B>(&self, request: &axum::http::Request<B>) -> Option<Response> {
        let host = match request.headers().get(header::HOST) {
            Some(host) => host.as_bytes(),
            // HTTP/2 carries the authority in the URI instead of a `Host` header.
            None => request.uri().authority()?.as_str().as_bytes(),
        };
        if self.allows(host) {
            return None;
        }
        let count = self.rejected.fetch_add(1, Ordering::Relaxed) + 1;
        // Bounded logging: the 1st, 2nd, 4th, 8th, ... refusal.
        if count.is_power_of_two() {
            let shown = String::from_utf8_lossy(&host[..host.len().min(64)]);
            crate::alog!(
                "[http] refused request with Host {shown:?} (possible DNS rebinding; {count} refused so far); add the name to OUTPACE_ALLOWED_HOSTS if it is yours"
            );
        }
        Some(
            (
                StatusCode::FORBIDDEN,
                "outpace: Host not allowed. Add this host name to OUTPACE_ALLOWED_HOSTS to serve it.\n",
            )
                .into_response(),
        )
    }
}

/// Tower layer for [`HostGuard`]. Hand-written rather than `axum::middleware::from_fn` so an
/// allowed request costs no boxed future: it goes straight to the inner service's future.
#[derive(Clone)]
struct GuardLayer(Arc<HostGuard>);

impl<S> tower_layer::Layer<S> for GuardLayer {
    type Service = GuardService<S>;
    fn layer(&self, inner: S) -> Self::Service {
        GuardService {
            inner,
            guard: self.0.clone(),
        }
    }
}

#[derive(Clone)]
struct GuardService<S> {
    inner: S,
    guard: Arc<HostGuard>,
}

impl<S, B> tower_service::Service<axum::http::Request<B>> for GuardService<S>
where
    S: tower_service::Service<axum::http::Request<B>, Response = Response>,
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

    fn call(&mut self, request: axum::http::Request<B>) -> Self::Future {
        match self.guard.refuse(&request) {
            Some(response) => futures::future::Either::Left(std::future::ready(Ok(response))),
            None => futures::future::Either::Right(self.inner.call(request)),
        }
    }
}

/// Wrap `router` (every route, including merged and instrumented ones) in the guard.
pub fn layer(router: axum::Router, allowed: AllowedHosts) -> axum::Router {
    if allowed.allows_any() {
        return router;
    }
    router.layer(GuardLayer(HostGuard::new(allowed)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::routing::get;
    use tower::ServiceExt;

    fn guard_with(raw: &str) -> Arc<HostGuard> {
        HostGuard::new(AllowedHosts::parse(raw).unwrap())
    }

    #[test]
    fn accepts_names_an_attacker_cannot_rebind() {
        let g = guard_with("");
        for host in [
            "127.0.0.1",
            "127.0.0.1:6878",
            "192.0.2.20:6878",
            "203.0.113.7",
            "[::1]:6878",
            "[fe80::1]",
            "localhost",
            "LOCALHOST:6878",
            "localhost.",
            "app.localhost",
            "outpace",
            "outpace:6878",
            "a0d7b954-outpace:6878",
            "nas.local:6878",
            "outpace.home.arpa",
            "outpace.internal",
            "box.lan",
            "box.localdomain",
        ] {
            assert!(g.allows(host.as_bytes()), "{host}");
        }
    }

    #[test]
    fn refuses_public_names_and_malformed_hosts() {
        let g = guard_with("");
        for host in [
            "attacker.example",
            "attacker.example:6878",
            "ATTACKER.example.",
            "127.0.0.1.attacker.example",
            "localhost.attacker.example",
            "local.attacker.example",
            "",
            ":6878",
            "host:port",
            "[::1",
            "[not-an-ip]:6878",
            "a.example:99999999",
        ] {
            assert!(!g.allows(host.as_bytes()), "{host}");
        }
        assert!(!g.allows(b"\xff.example"));
    }

    #[test]
    fn allowlist_matches_exact_names_and_suffixes() {
        let g = guard_with(" Outpace.Example.com. , *.tail.example, .lan.example");
        assert!(g.allows(b"outpace.example.com"));
        assert!(g.allows(b"OUTPACE.example.com:443"));
        assert!(!g.allows(b"evil.outpace.example.com"));
        assert!(g.allows(b"box.tail.example"));
        assert!(g.allows(b"a.b.lan.example:6878"));
        assert!(!g.allows(b"tail.example"));
        assert!(!g.allows(b"eviltail.example"));
        assert!(guard_with("*").allows(b"anything.example"));
    }

    #[test]
    fn allowlist_rejects_malformed_entries() {
        for raw in [
            "outpace.example:443",
            "http://outpace.example",
            "*.",
            "a..example",
            "a b.example",
        ] {
            assert!(AllowedHosts::parse(raw).is_err(), "{raw}");
        }
        let many = (0..65).map(|i| format!("h{i}.example")).collect::<Vec<_>>();
        assert!(AllowedHosts::parse(&many.join(",")).is_err());
        assert_eq!(
            AllowedHosts::parse(" , ,").unwrap(),
            AllowedHosts::default()
        );
        assert!(AllowedHosts::parse("a.example, *").unwrap().allows_any());
    }

    async fn status(router: axum::Router, host: Option<&str>) -> StatusCode {
        let mut request = axum::http::Request::builder().uri("/healthz");
        if let Some(host) = host {
            request = request.header(header::HOST, host);
        }
        router
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status()
    }

    #[tokio::test]
    async fn layer_refuses_rebound_requests_on_every_route() {
        let router = || {
            layer(
                axum::Router::new().route("/healthz", get(|| async { "ok" })),
                AllowedHosts::parse("outpace.example.com").unwrap(),
            )
        };
        assert_eq!(
            status(router(), Some("127.0.0.1:6878")).await,
            StatusCode::OK
        );
        assert_eq!(status(router(), None).await, StatusCode::OK);
        assert_eq!(
            status(router(), Some("outpace.example.com")).await,
            StatusCode::OK
        );
        assert_eq!(
            status(router(), Some("attacker.example:6878")).await,
            StatusCode::FORBIDDEN
        );
        // Without `Host` (HTTP/2), the URI authority is checked instead.
        let request = axum::http::Request::builder()
            .uri("http://attacker.example:6878/healthz")
            .body(Body::empty())
            .unwrap();
        let response = router().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        // A 404 path is refused too, so a rebinding page cannot probe the route table.
        let request = axum::http::Request::builder()
            .uri("/broadcast/x")
            .method("PUT")
            .header(header::HOST, "attacker.example")
            .body(Body::empty())
            .unwrap();
        let response = router().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert!(std::str::from_utf8(&body)
            .unwrap()
            .contains("OUTPACE_ALLOWED_HOSTS"));
    }
}
