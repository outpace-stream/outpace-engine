//! Optional outbound SOCKS5 proxy for the engine's own peer, tracker and catalog traffic
//! (`OUTPACE_PROXY`, `OUTPACE_PROXY_MODE`).
//!
//! This module owns the process-wide proxy state. A network's crate dials through it with
//! [`active_proxy`], [`connect_host`] or [`connect_untrusted_peer`].
//!
//! Off by default. When off nothing is installed and every dial takes its original direct
//! path. When active:
//! - outbound TCP peer connections and catalog/search HTTP requests use SOCKS5 `CONNECT`
//!   (host names are sent to the proxy and resolved there);
//! - UDP tracker announces use SOCKS5 `UDP ASSOCIATE`; if the proxy refuses that command, UDP
//!   trackers are disabled for the rest of the process rather than sent directly;
//! - DHT lookups and announces are disabled (never sent directly);
//! - the engine advertises no listen port and does not self-announce, since peers cannot reach
//!   it through the proxy.
//!
//! `fallback` starts direct and engages the proxy engine-wide, for the rest of the process,
//! the first time a live start finds no peers.

use crate::socks5::{self, Credentials, Socks5Error, TargetAddr};
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::net::TcpStream;

/// Ceiling for one SOCKS5 negotiation (proxy connect + auth + request) on non-peer paths.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// `OUTPACE_PROXY_MODE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProxyMode {
    #[default]
    Off,
    On,
    Fallback,
}

impl ProxyMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::On => "on",
            Self::Fallback => "fallback",
        }
    }
}

impl std::str::FromStr for ProxyMode {
    type Err = InvalidProxy;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "off" => Ok(Self::Off),
            "on" => Ok(Self::On),
            "fallback" => Ok(Self::Fallback),
            _ => Err(InvalidProxy(
                "invalid OUTPACE_PROXY_MODE: expected off, on or fallback",
            )),
        }
    }
}

/// A configuration error. The message never echoes the URL, which may hold a password.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidProxy(pub &'static str);

impl fmt::Display for InvalidProxy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for InvalidProxy {}

/// A parsed `socks5://[user:pass@]host:port`. `Debug`/`Display` omit the credentials.
#[derive(Clone, PartialEq, Eq)]
pub struct ProxyEndpoint {
    host: String,
    port: u16,
    credentials: Option<Credentials>,
}

impl fmt::Debug for ProxyEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyEndpoint")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("auth", &self.credentials.is_some())
            .finish()
    }
}

impl fmt::Display for ProxyEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.host.contains(':') {
            write!(f, "socks5://[{}]:{}", self.host, self.port)
        } else {
            write!(f, "socks5://{}:{}", self.host, self.port)
        }
    }
}

impl ProxyEndpoint {
    /// Parse `socks5://` or `socks5h://` (both resolve target names at the proxy). Credentials
    /// are optional and percent-decoded; each must be 1..=255 bytes.
    pub fn parse(raw: &str) -> Result<Self, InvalidProxy> {
        const BAD: InvalidProxy =
            InvalidProxy("invalid OUTPACE_PROXY: expected socks5://[user:pass@]host:port");
        let (scheme, rest) = raw.split_once("://").ok_or(BAD)?;
        if !scheme.eq_ignore_ascii_case("socks5") && !scheme.eq_ignore_ascii_case("socks5h") {
            return Err(BAD);
        }
        let rest = rest.strip_suffix('/').unwrap_or(rest);
        if rest.contains(['/', '?', '#']) {
            return Err(BAD);
        }
        let (userinfo, hostport) = match rest.rsplit_once('@') {
            Some((userinfo, hostport)) => (Some(userinfo), hostport),
            None => (None, rest),
        };
        let credentials = match userinfo {
            None => None,
            Some(userinfo) => {
                let (user, pass) = userinfo.split_once(':').ok_or(BAD)?;
                let username = percent_decode(user).ok_or(BAD)?;
                let password = percent_decode(pass).ok_or(BAD)?;
                if username.is_empty()
                    || username.len() > 255
                    || password.is_empty()
                    || password.len() > 255
                {
                    return Err(BAD);
                }
                Some(Credentials { username, password })
            }
        };
        let (host, port) = if let Some(bracketed) = hostport.strip_prefix('[') {
            let (host, port) = bracketed.split_once("]:").ok_or(BAD)?;
            host.parse::<Ipv6Addr>().map_err(|_| BAD)?;
            (host, port)
        } else {
            hostport.rsplit_once(':').ok_or(BAD)?
        };
        if host.is_empty() || host.len() > 255 || host.contains(':') && !hostport.starts_with('[') {
            return Err(BAD);
        }
        let port: u16 = port.parse().map_err(|_| BAD)?;
        if port == 0 {
            return Err(BAD);
        }
        Ok(Self {
            host: host.to_owned(),
            port,
            credentials,
        })
    }

    pub fn has_credentials(&self) -> bool {
        self.credentials.is_some()
    }

    /// This endpoint as a `reqwest` proxy, for HTTPS requests that cannot go through
    /// [`connect_host`] (open resolvers). Target names are resolved by the proxy (`socks5h`).
    ///
    /// `None` when `reqwest` could not honour it, and the caller then fails the request: a
    /// configured proxy never becomes a direct connection. `reqwest` stores the URL normalised
    /// (a non-ASCII host percent-encoded) and its connector re-parses that with `http::Uri`;
    /// a URL the second parse rejects would leave the connector with no proxy at all, so the
    /// same parse is checked here.
    pub(crate) fn reqwest_proxy(&self) -> Option<reqwest::Proxy> {
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        let userinfo = match &self.credentials {
            Some(credentials) => format!(
                "{}:{}@",
                percent_encode(&credentials.username),
                percent_encode(&credentials.password)
            ),
            None => String::new(),
        };
        let url = reqwest::Url::parse(&format!("socks5h://{userinfo}{host}:{}", self.port)).ok()?;
        url.as_str()
            .parse::<hyper::Uri>()
            .ok()
            .filter(|uri| uri.host().is_some_and(|parsed| !parsed.is_empty()))?;
        reqwest::Proxy::all(url).ok()
    }

    /// Whether the proxy is on this host, so RFC 1929 credentials never cross a network.
    fn is_loopback(&self) -> bool {
        self.host.eq_ignore_ascii_case("localhost")
            || self.host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
    }

    /// Negotiate `CONNECT` to `target`, bounded by `timeout`.
    pub async fn connect(
        &self,
        target: TargetAddr<'_>,
        timeout: Duration,
    ) -> Result<TcpStream, Socks5Error> {
        socks5::connect(
            &self.host,
            self.port,
            self.credentials.as_ref(),
            target,
            timeout,
        )
        .await
    }

    /// Negotiate `UDP ASSOCIATE`, bounded by [`HANDSHAKE_TIMEOUT`]. Returns the control
    /// connection, which the association lives as long as, and the relay's address.
    pub async fn udp_associate(&self) -> Result<(TcpStream, SocketAddr), Socks5Error> {
        socks5::udp_associate(
            &self.host,
            self.port,
            self.credentials.as_ref(),
            HANDSHAKE_TIMEOUT,
        )
        .await
    }
}

/// Percent-encode everything but RFC 3986 unreserved characters.
fn percent_encode(raw: &str) -> String {
    use std::fmt::Write;
    raw.bytes()
        .fold(String::with_capacity(raw.len()), |mut out, byte| {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
                out.push(byte as char);
            } else {
                let _ = write!(out, "%{byte:02X}");
            }
            out
        })
}

fn percent_decode(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            // `from_str_radix` alone would accept a sign (`%+1`), so check the digits first.
            let hex = raw.get(i + 1..i + 3)?;
            if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Operator proxy settings. `Debug` reports only whether an endpoint is set.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct ProxySettings {
    pub mode: ProxyMode,
    pub endpoint: Option<ProxyEndpoint>,
}

impl fmt::Debug for ProxySettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxySettings")
            .field("mode", &self.mode)
            .field("endpoint_set", &self.endpoint.is_some())
            .finish()
    }
}

impl ProxySettings {
    /// Build from `OUTPACE_PROXY` and `OUTPACE_PROXY_MODE` values. The mode defaults to `off`.
    pub fn from_values(url: Option<&str>, mode: Option<&str>) -> Result<Self, InvalidProxy> {
        let endpoint = url
            .filter(|url| !url.is_empty())
            .map(ProxyEndpoint::parse)
            .transpose()?;
        let mode = mode
            .filter(|mode| !mode.is_empty())
            .map(str::parse)
            .transpose()?
            .unwrap_or_default();
        let settings = Self { mode, endpoint };
        settings.validate()?;
        Ok(settings)
    }

    pub fn validate(&self) -> Result<(), InvalidProxy> {
        if self.mode != ProxyMode::Off && self.endpoint.is_none() {
            return Err(InvalidProxy(
                "OUTPACE_PROXY_MODE=on or fallback requires OUTPACE_PROXY",
            ));
        }
        Ok(())
    }

    /// `on`: the proxy is used from the start, so inbound serving can never be reached.
    pub fn always_proxied(&self) -> bool {
        self.mode == ProxyMode::On
    }
}

/// The installed proxy and what this process has learnt about it.
pub struct InstalledProxy {
    endpoint: ProxyEndpoint,
    mode: ProxyMode,
    engaged: AtomicBool,
    udp_unsupported: AtomicBool,
    dht_skip_logged: AtomicBool,
    announce_skip_logged: AtomicBool,
    failure_logged: AtomicBool,
    connect_windows: ConnectWindows,
}

impl InstalledProxy {
    fn new(endpoint: ProxyEndpoint, mode: ProxyMode) -> Self {
        Self {
            endpoint,
            mode,
            engaged: AtomicBool::new(false),
            udp_unsupported: AtomicBool::new(false),
            dht_skip_logged: AtomicBool::new(false),
            announce_skip_logged: AtomicBool::new(false),
            failure_logged: AtomicBool::new(false),
            connect_windows: ConnectWindows::default(),
        }
    }

    /// An always-on proxy that is not installed for the process.
    #[cfg(any(test, feature = "test-support"))]
    pub fn detached(endpoint: ProxyEndpoint) -> Self {
        Self::new(endpoint, ProxyMode::On)
    }

    pub fn endpoint(&self) -> &ProxyEndpoint {
        &self.endpoint
    }

    /// Negotiate `CONNECT` to `target`, bounded by `timeout`, and log the first failure of
    /// the proxy itself in each outage.
    pub async fn connect(
        &self,
        target: TargetAddr<'_>,
        timeout: Duration,
    ) -> Result<TcpStream, Socks5Error> {
        let result = self.endpoint.connect(target, timeout).await;
        self.note_result(&result);
        result
    }

    fn note_result(&self, result: &Result<TcpStream, Socks5Error>) {
        match result {
            Ok(_) => {
                self.failure_logged.store(false, Ordering::Release);
            }
            // Proxy-level faults affect every connection; log once per outage. Per-target
            // refusals (reply codes, timeouts to dead peers) are normal swarm churn and stay
            // quiet.
            Err(
                error @ (Socks5Error::ProxyConnect
                | Socks5Error::AuthRejected
                | Socks5Error::NoAcceptableMethod
                | Socks5Error::BadVersion),
            ) => {
                if !self.failure_logged.swap(true, Ordering::AcqRel) {
                    crate::alog!("[proxy] proxy unusable: {error}");
                }
            }
            Err(_) => {}
        }
    }

    /// Whether the proxy refused `UDP ASSOCIATE`, so UDP trackers are off for the rest of the
    /// process.
    pub fn udp_unsupported(&self) -> bool {
        self.udp_unsupported.load(Ordering::Acquire)
    }

    /// Record why a UDP association failed: a proxy that does not support the command turns
    /// UDP trackers off, and any other failure is logged once per outage.
    pub fn note_udp_relay_error(&self, error: &Socks5Error) {
        if *error == Socks5Error::Reply(socks5::REPLY_COMMAND_NOT_SUPPORTED) {
            if !self.udp_unsupported.swap(true, Ordering::AcqRel) {
                crate::alog!("[proxy] proxy does not support UDP ASSOCIATE; UDP trackers disabled");
            }
        } else if !self.failure_logged.swap(true, Ordering::AcqRel) {
            crate::alog!("[proxy] UDP relay unavailable: {error}");
        }
    }
}

/// Armed `fallback` connect windows, one per live start still inside its window. Each start
/// has its own flag, so one start's connection never cancels another start's window. Entries
/// live only while their window runs, so the list is bounded by concurrent live starts.
#[derive(Default)]
struct ConnectWindows {
    armed: std::sync::Mutex<Vec<Arc<ConnectWindow>>>,
}

struct ConnectWindow {
    stream: [u8; 20],
    connected: AtomicBool,
    notify: tokio::sync::Notify,
}

impl ConnectWindows {
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Arc<ConnectWindow>>> {
        self.armed
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// Register a window synchronously, before the start's worker can connect anything.
    fn arm(&'static self, stream: [u8; 20]) -> ArmedWindow {
        let window = Arc::new(ConnectWindow {
            stream,
            connected: AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        });
        self.lock().push(window.clone());
        ArmedWindow {
            windows: self,
            window,
        }
    }

    /// A live session for `stream` connected a peer: mark that start's windows connected.
    fn note(&self, stream: &[u8; 20]) {
        for window in self.lock().iter().filter(|w| &w.stream == stream) {
            window.connected.store(true, Ordering::Release);
            // `notify_one` keeps a permit, so a connection before the first poll is not lost.
            window.notify.notify_one();
        }
    }
}

/// One start's window; unregisters itself when dropped, however the wait ends.
struct ArmedWindow {
    windows: &'static ConnectWindows,
    window: Arc<ConnectWindow>,
}

impl ArmedWindow {
    /// `true` only when no peer for this start connected at any point in `duration`,
    /// counting peers that later dropped. The first connection resolves it to `false` at once.
    async fn none_within(self, duration: Duration) -> bool {
        tokio::select! {
            _ = self.window.notify.notified() => false,
            _ = tokio::time::sleep(duration) => !self.window.connected.load(Ordering::Acquire),
        }
    }
}

impl Drop for ArmedWindow {
    fn drop(&mut self) {
        self.windows
            .lock()
            .retain(|w| !Arc::ptr_eq(w, &self.window));
    }
}

static INSTALLED: OnceLock<InstalledProxy> = OnceLock::new();

/// Install the process-wide proxy once, before any network activity. `off` installs nothing,
/// so the direct path stays exactly as it was.
pub fn install(settings: &ProxySettings) {
    let Some(endpoint) = settings.endpoint.clone() else {
        return;
    };
    if settings.mode == ProxyMode::Off {
        crate::alog!("[proxy] OUTPACE_PROXY is set but OUTPACE_PROXY_MODE=off; not used");
        return;
    }
    let mode = settings.mode;
    let auth = endpoint.has_credentials();
    let cleartext_remote = auth && !endpoint.is_loopback();
    let shown = endpoint.to_string();
    let installed = InstalledProxy::new(endpoint, mode);
    if INSTALLED.set(installed).is_err() {
        crate::alog!("[proxy] already installed; ignoring a second configuration");
        return;
    }
    crate::alog!(
        "[proxy] mode={} endpoint={shown} auth={}",
        mode.as_str(),
        if auth { "yes" } else { "no" }
    );
    if cleartext_remote {
        crate::alog!(
            "[proxy] WARNING: SOCKS5 sends the username and password unencrypted; the proxy is \
             not on loopback, so anyone on the path to it can read them"
        );
    }
    match mode {
        ProxyMode::On => crate::alog!(
            "[proxy] peers and catalog via CONNECT, UDP trackers via UDP ASSOCIATE; DHT, \
             inbound peers, port mapping and self-announce are off"
        ),
        ProxyMode::Fallback => crate::alog!(
            "[proxy] direct until a live start finds no peers, then proxied engine-wide"
        ),
        ProxyMode::Off => {}
    }
}

fn installed() -> Option<&'static InstalledProxy> {
    INSTALLED.get()
}

/// The proxy new outbound connections must use right now, or `None` for direct.
pub fn active_proxy() -> Option<&'static InstalledProxy> {
    installed().filter(|i| i.mode == ProxyMode::On || i.engaged.load(Ordering::Acquire))
}

/// The endpoint of [`active_proxy`].
pub fn active() -> Option<&'static ProxyEndpoint> {
    active_proxy().map(|i| &i.endpoint)
}

/// Configured mode (`off` when nothing is installed).
pub fn mode() -> ProxyMode {
    installed().map_or(ProxyMode::Off, |i| i.mode)
}

/// Path that new outbound connections take: `"direct"` or `"proxy"`.
pub fn path() -> &'static str {
    if active().is_some() {
        "proxy"
    } else {
        "direct"
    }
}

/// Whether UDP trackers still run (directly, or through a relay the proxy granted).
pub fn udp_trackers_enabled() -> bool {
    active_proxy().is_none_or(|i| !i.udp_unsupported())
}

fn fallback_direct() -> Option<&'static InstalledProxy> {
    installed().filter(|i| i.mode == ProxyMode::Fallback && !i.engaged.load(Ordering::Acquire))
}

/// A live session for `stream` completed a peer connection (TCP, handshake and first
/// window). Only recorded while `fallback` is still direct; otherwise a single `OnceLock` read.
pub fn note_live_peer_connected(stream: &[u8; 20]) {
    if let Some(i) = fallback_direct() {
        i.connect_windows.note(stream);
    }
}

/// Arm the `fallback` connect window for one live start, before its worker is spawned. `None`
/// unless `fallback` is configured and still direct. The future resolves to `true` only when
/// no peer of this start connected at any point in `window`, counting peers that later
/// dropped; this start's first connection resolves it to `false` at once, and other starts'
/// connections don't affect it. The caller decides whether to engage.
pub fn fallback_connect_window(
    stream: [u8; 20],
    window: Duration,
) -> Option<impl std::future::Future<Output = bool> + Send + 'static> {
    let armed = fallback_direct()?.connect_windows.arm(stream);
    Some(armed.none_within(window))
}

/// In `fallback` mode, switch every later connection to the proxy (sticky until restart).
/// Returns whether the proxy is engaged afterwards, whichever caller won the switch, so a
/// start that lost the race to a concurrent one still retries through the proxy.
pub fn engage_fallback() -> bool {
    let Some(i) = installed().filter(|i| i.mode == ProxyMode::Fallback) else {
        return false;
    };
    if !i.engaged.swap(true, Ordering::AcqRel) {
        crate::alog!(
            "[proxy] fallback engaged: a live start found no peers directly; new connections \
             now use the proxy, DHT and self-announce are off"
        );
    }
    true
}

/// DHT has no proxied transport; report whether to skip it (logging the first skip).
pub fn skip_dht() -> bool {
    let Some(i) = active_proxy() else {
        return false;
    };
    if !i.dht_skip_logged.swap(true, Ordering::AcqRel) {
        crate::alog!("[proxy] DHT disabled while the proxy is active");
    }
    true
}

/// Peers cannot reach us through the proxy, so do not announce a listen port.
pub fn skip_self_announce() -> bool {
    let Some(i) = active_proxy() else {
        return false;
    };
    if !i.announce_skip_logged.swap(true, Ordering::AcqRel) {
        crate::alog!("[proxy] seeder self-announce disabled while the proxy is active");
    }
    true
}

/// Dial a peer of another network, whose address came from an untrusted broker or peer. The
/// HTTP fetchers' address denylist applies. The caller bounds the time.
pub async fn connect_untrusted_peer(endpoint: SocketAddrV4) -> std::io::Result<TcpStream> {
    if !crate::http_fetch::is_safe_ip(&IpAddr::V4(*endpoint.ip())) {
        return Err(std::io::ErrorKind::PermissionDenied.into());
    }
    let stream = match active_proxy() {
        Some(i) => {
            let target = TargetAddr::Ip(SocketAddr::V4(endpoint));
            Box::pin(i.connect(target, HANDSHAKE_TIMEOUT)).await?
        }
        None => TcpStream::connect(endpoint).await?,
    };
    let _ = stream.set_nodelay(true);
    Ok(stream)
}

/// Whether a UDP datagram may be exchanged with a peer of another network, whose address came
/// from an untrusted broker or peer. The HTTP fetchers' address denylist applies, and nothing
/// may bypass an active proxy.
pub fn untrusted_datagram_allowed(peer: Ipv4Addr) -> bool {
    active_proxy().is_none() && crate::http_fetch::is_safe_ip(&IpAddr::V4(peer))
}

/// Dial `host:port` for an HTTP request. Through the proxy a host name is resolved remotely.
pub async fn connect_host(host: &str, port: u16) -> std::io::Result<TcpStream> {
    let Some(i) = active_proxy() else {
        return TcpStream::connect((host, port)).await;
    };
    let target = match host.parse::<IpAddr>() {
        Ok(ip) => TargetAddr::Ip(SocketAddr::new(ip, port)),
        Err(_) => TargetAddr::Domain(host, port),
    };
    Ok(Box::pin(i.connect(target, HANDSHAKE_TIMEOUT)).await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::socks5::test_support::{serve_one, FakeProxy};

    #[test]
    fn a_proxy_reqwest_cannot_honour_is_refused_not_skipped() {
        for usable in [
            "socks5://127.0.0.1:1080",
            "socks5h://proxy.example.invalid:9050",
            "socks5://us%40er:p%3Ass@proxy.example.invalid:9050",
            "socks5://[::1]:1080",
        ] {
            let endpoint = ProxyEndpoint::parse(usable).unwrap();
            assert!(endpoint.reqwest_proxy().is_some(), "{usable}");
        }
        // Accepted for the engine's own SOCKS paths, but reqwest's connector would find no
        // proxy for it and connect directly.
        let endpoint = ProxyEndpoint::parse("socks5h://\u{e9}.example.invalid:9050").unwrap();
        assert!(endpoint.reqwest_proxy().is_none());
    }
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn untrusted_peers_must_have_public_addresses() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        for ip in ["127.0.0.1", "10.0.0.1", "169.254.169.254", "100.64.0.1"] {
            let peer = SocketAddrV4::new(ip.parse().unwrap(), port);
            let error = connect_untrusted_peer(peer).await.unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied, "{ip}");
        }
    }

    #[test]
    fn parses_proxy_urls() {
        let plain = ProxyEndpoint::parse("socks5://127.0.0.1:1080").unwrap();
        assert_eq!((plain.host.as_str(), plain.port), ("127.0.0.1", 1080));
        assert!(!plain.has_credentials());

        let auth =
            ProxyEndpoint::parse("SOCKS5H://us%40er:p%3Ass@proxy.example.invalid:9050/").unwrap();
        assert_eq!(auth.host, "proxy.example.invalid");
        let creds = auth.credentials.as_ref().unwrap();
        assert_eq!(
            (creds.username.as_str(), creds.password.as_str()),
            ("us@er", "p:ss")
        );

        assert!(plain.is_loopback() && !auth.is_loopback());
        let v6 = ProxyEndpoint::parse("socks5://[::1]:1080").unwrap();
        assert!(v6.is_loopback());
        assert_eq!(v6.host, "::1");
        assert_eq!(v6.to_string(), "socks5://[::1]:1080");

        for bad in [
            "",
            "http://127.0.0.1:1080",
            "socks4://127.0.0.1:1080",
            "socks5://127.0.0.1",
            "socks5://127.0.0.1:0",
            "socks5://127.0.0.1:99999",
            "socks5://:1080",
            "socks5://user@127.0.0.1:1080",
            "socks5://user:@127.0.0.1:1080",
            "socks5://u:p%zz@127.0.0.1:1080",
            "socks5://u:p%+1@127.0.0.1:1080",
            "socks5://127.0.0.1:1080/path",
            "socks5://127.0.0.1:1080?x=1",
            "socks5://::1:1080",
            "socks5://[nothost]:1080",
        ] {
            assert!(ProxyEndpoint::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn errors_and_debug_never_echo_credentials() {
        let error = ProxyEndpoint::parse("socks5://user:hunter2@host").unwrap_err();
        assert!(!error.to_string().contains("hunter2"));
        let endpoint = ProxyEndpoint::parse("socks5://user:hunter2@host:1080").unwrap();
        let settings = ProxySettings {
            mode: ProxyMode::On,
            endpoint: Some(endpoint.clone()),
        };
        for text in [
            format!("{endpoint:?}"),
            endpoint.to_string(),
            format!("{settings:?}"),
        ] {
            assert!(
                !text.contains("hunter2") && !text.contains("user"),
                "{text}"
            );
        }
    }

    #[test]
    fn settings_require_an_endpoint_unless_off() {
        assert_eq!(
            ProxySettings::from_values(None, None).unwrap(),
            ProxySettings::default()
        );
        let set_but_off = ProxySettings::from_values(Some("socks5://h:1"), None).unwrap();
        assert_eq!(set_but_off.mode, ProxyMode::Off);
        assert!(ProxySettings::from_values(None, Some("on")).is_err());
        assert!(ProxySettings::from_values(None, Some("fallback")).is_err());
        assert!(ProxySettings::from_values(Some("socks5://h:1"), Some("maybe")).is_err());
        let on = ProxySettings::from_values(Some("socks5://h:1"), Some("on")).unwrap();
        assert!(on.always_proxied());
        let fallback = ProxySettings::from_values(Some("socks5://h:1"), Some("fallback")).unwrap();
        assert!(!fallback.always_proxied());
    }

    #[test]
    fn nothing_installed_means_direct() {
        // Tests never install a process-wide proxy, so every helper reports the direct path.
        assert!(active().is_none());
        assert!(fallback_connect_window([1; 20], Duration::from_secs(1)).is_none());
        note_live_peer_connected(&[1; 20]);
        assert_eq!(path(), "direct");
        assert!(udp_trackers_enabled());
        assert!(!skip_dht());
        assert!(!skip_self_announce());
        assert!(!engage_fallback());
    }

    #[tokio::test(start_paused = true)]
    async fn fallback_window_is_per_start_uses_history_and_disarms_on_first_connect() {
        const WINDOW: Duration = Duration::from_secs(10);
        let windows: &'static ConnectWindows = Box::leak(Box::default());
        let (a, b) = ([0xa; 20], [0xb; 20]);

        // No connection at all: the window expires unconnected and unregisters itself.
        assert!(windows.arm(a).none_within(WINDOW).await);
        assert!(windows.lock().is_empty());

        // A peer of this start connects (and may drop again: no gauge is read) mid-window:
        // the wait resolves at once. Another start's connection does not cancel it.
        let (armed_a, armed_b) = (windows.arm(a), windows.arm(b));
        let started = tokio::time::Instant::now();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            windows.note(&b);
        });
        let (a_unconnected, b_unconnected) = tokio::join!(armed_a.none_within(WINDOW), async {
            let result = armed_b.none_within(WINDOW).await;
            assert!(started.elapsed() < WINDOW);
            result
        });
        assert!(
            a_unconnected,
            "start a never connected and must still switch"
        );
        assert!(!b_unconnected);

        // A connection after arming but before the first poll (the worker is spawned between
        // the two) is not lost.
        let armed = windows.arm(a);
        windows.note(&a);
        assert!(!armed.none_within(WINDOW).await);
        assert!(windows.lock().is_empty());
    }

    #[tokio::test]
    async fn proxied_peer_stream_is_a_plain_tcp_stream() {
        let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_addr = target.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = target.accept().await.unwrap();
            socket.write_all(b"peer").await.unwrap();
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(serve_one(
            listener,
            FakeProxy {
                require_auth: false,
                reply: 0,
                relay: None,
            },
        ));
        let endpoint = ProxyEndpoint::parse(&format!("socks5://127.0.0.1:{port}")).unwrap();
        let mut stream = endpoint
            .connect(TargetAddr::Ip(target_addr), Duration::from_secs(5))
            .await
            .unwrap();
        let mut buf = [0u8; 4];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"peer");
    }
}
