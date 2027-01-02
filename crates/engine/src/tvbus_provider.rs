//! The `"tvbus"` provider: public TVBus channels, through the `tvbus` crate. Off unless
//! `tvbus.enabled` is set. An id is the text after `tvbus://`.
//!
//! Addresses identify channels and brokers, so neither they nor peer addresses are ever logged.

use crate::config::Config;
use crate::session_policy::SessionPolicy;
use crate::start_failure::ProviderStartFailure;
use crate::store_policy::StorePolicy;
use async_trait::async_trait;
use bytes::Bytes;
use media::mpegts::{is_aligned, TsResync};
use net::http_fetch::{self, FetchPolicy, FetchUrl, PostRequest};
use std::borrow::Cow;
use std::collections::VecDeque;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::{Arc, Mutex};
use std::task::{ready, Context, Poll};
use std::time::{Duration, Instant};
use stream_core::{
    LiveRecoveryStats, PeerChanges, PeerStatsRow, PieceDuration, PieceWindowCell, ProviderError,
    SourceStats, StatsHandle, StatsReader, StreamProvider, TsSource,
};
use tokio::io::ReadBuf;
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::watch;
use tvbus::broker::{HttpReply, HttpRequest, MAX_REPLY};
use tvbus::{
    Address, DatagramSocket, Listener, MediaStream, OpenError, Options, PeerStream, StreamError,
    Transport, Upload,
};

const SCHEME: &str = "tvbus://";
/// How long a start may take to produce usable media once the broker has accepted.
const FIRST_BLOCK_TIMEOUT: Duration = Duration::from_secs(30);
/// Started this much further back than the startup buffer needs, to allow for keyframes.
const START_MARGIN: Duration = Duration::from_secs(5);
const RATE_WINDOW: Duration = Duration::from_secs(1);
/// More callers than this would leave too little room for connections of our own.
const MAX_INBOUND: usize = 64;

/// The engine's rules: its proxy, bundled TLS roots, no redirects, and public addresses only.
/// Without UDP through proxies, an active proxy leaves only TCP.
struct EngineTransport {
    /// The local address for peer sockets, or `None` for one that only IPv6 could use. A
    /// channel keeps the one it started with, so that all its sockets share it.
    bind: Option<Ipv4Addr>,
}

impl EngineTransport {
    fn new(settings: &InboundSettings) -> Self {
        let bind = settings.bind_address();
        Self { bind }
    }

    /// The address for a socket that peers use directly.
    fn direct_address(&self) -> io::Result<Ipv4Addr> {
        let address = self.bind.filter(|_| self.is_direct());
        address.ok_or_else(|| io::ErrorKind::Unsupported.into())
    }
}

struct PeerSocket {
    socket: UdpSocket,
    port: u16,
}

impl DatagramSocket for PeerSocket {
    fn local_port(&self) -> u16 {
        self.port
    }

    fn poll_recv_from(
        &self,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<SocketAddrV4>> {
        loop {
            buffer.clear();
            if let SocketAddr::V4(from) = ready!(self.socket.poll_recv_from(cx, buffer))? {
                if net::proxy::untrusted_datagram_allowed(*from.ip()) {
                    return Poll::Ready(Ok(from));
                }
            }
        }
    }

    fn poll_send_to(
        &self,
        cx: &mut Context<'_>,
        datagram: &[u8],
        to: SocketAddrV4,
    ) -> Poll<io::Result<()>> {
        // Checked for every datagram, because a fallback proxy can take over at any time.
        if net::proxy::untrusted_datagram_allowed(*to.ip()) {
            ready!(self.socket.poll_send_to(cx, datagram, to.into()))?;
        }
        Poll::Ready(Ok(()))
    }
}

struct PeerListener(TcpListener);

#[async_trait]
impl Listener for PeerListener {
    async fn accept(&mut self) -> io::Result<(Box<dyn PeerStream>, SocketAddrV4)> {
        loop {
            let (stream, from) = self.0.accept().await?;
            // A fallback proxy may have taken over since.
            if net::proxy::active().is_some() {
                continue;
            }
            if let SocketAddr::V4(from) = from {
                let _ = stream.set_nodelay(true);
                return Ok((Box::new(stream), from));
            }
        }
    }
}

#[async_trait]
impl Transport for EngineTransport {
    fn is_direct(&self) -> bool {
        net::proxy::active().is_none()
    }

    async fn post(&self, request: HttpRequest) -> io::Result<HttpReply> {
        let policy = FetchPolicy {
            allow_non_global: false,
        };
        let url = FetchUrl::parse_source(&request.url, policy).map_err(io::Error::other)?;
        let (status, body) = http_fetch::post(PostRequest {
            url: &url,
            policy,
            headers: &request.headers,
            body: request.body,
            direct_only: request.direct_only,
            max_body: MAX_REPLY,
            connect_timeout: Duration::from_secs(10),
            deadline: Duration::from_secs(15),
        })
        .await
        .map_err(io::Error::other)?;
        Ok(HttpReply { status, body })
    }

    async fn dial(&self, peer: SocketAddrV4) -> io::Result<Box<dyn PeerStream>> {
        let stream = net::proxy::connect_untrusted_peer(peer).await?;
        Ok(Box::new(stream))
    }

    async fn bind_udp(&self) -> io::Result<Arc<dyn DatagramSocket>> {
        let socket = UdpSocket::bind((self.direct_address()?, 0)).await?;
        let port = socket.local_addr()?.port();
        Ok(Arc::new(PeerSocket { socket, port }))
    }

    async fn listen(&self, port: u16) -> io::Result<Box<dyn Listener>> {
        let listener = TcpListener::bind((self.direct_address()?, port)).await?;
        Ok(Box::new(PeerListener(listener)))
    }
}

/// The settings for connections from peers. The property store and the peer listener's reload
/// change them while the engine runs.
pub struct InboundSettings {
    state: Mutex<InboundState>,
    /// Most connections per channel, with every setting taken into account.
    limit: watch::Sender<usize>,
}

struct InboundState {
    enabled: bool,
    listen: IpAddr,
    total: usize,
    per_stream: usize,
}

impl InboundSettings {
    pub fn from_config(config: &Config) -> Arc<Self> {
        let state = InboundState {
            enabled: config.enable_inbound,
            listen: config.peer_listen.ip(),
            total: config.max_inbound_peers,
            per_stream: config.max_inbound_per_stream,
        };
        Arc::new(Self {
            limit: watch::channel(state.limit()).0,
            state: Mutex::new(state),
        })
    }

    fn change(&self, change: impl FnOnce(&mut InboundState)) {
        let mut state = self.state.lock().unwrap();
        change(&mut state);
        self.limit.send_replace(state.limit());
    }

    /// Use `config`'s connection limits.
    pub fn set_limits(&self, config: &Config) {
        self.change(|state| {
            state.total = config.max_inbound_peers;
            state.per_stream = config.max_inbound_per_stream;
        });
    }

    /// Use `config`'s listener settings. Channels that are already open keep their address.
    pub fn set_listener(&self, config: &Config) {
        self.change(|state| {
            state.enabled = config.enable_inbound;
            state.listen = config.peer_listen.ip();
        });
    }

    /// See [`EngineTransport::bind`].
    fn bind_address(&self) -> Option<Ipv4Addr> {
        match self.state.lock().unwrap().listen {
            IpAddr::V4(ip) => Some(ip),
            IpAddr::V6(ip) if ip.is_unspecified() => Some(Ipv4Addr::UNSPECIFIED),
            IpAddr::V6(_) => None,
        }
    }
}

impl InboundState {
    fn limit(&self) -> usize {
        if !self.enabled {
            return 0;
        }
        // As for Ace Stream: a total of zero acts as one, and a per-stream limit of zero
        // leaves only the total.
        let total = self.total.max(1);
        let most = match self.per_stream {
            0 => total,
            most => most.min(total),
        };
        most.min(MAX_INBOUND)
    }
}

/// How much to upload, following the engine's seeding settings.
#[derive(Clone)]
pub struct Seeding {
    enabled: bool,
    inbound: Arc<InboundSettings>,
    store: Arc<StorePolicy>,
}

impl Seeding {
    pub fn new(config: &Config, store: Arc<StorePolicy>, inbound: Arc<InboundSettings>) -> Self {
        Self {
            enabled: config.enable_seeding,
            inbound,
            store,
        }
    }

    fn upload(&self) -> Option<Upload> {
        self.enabled.then(|| Upload {
            retention: self.store.seed_retention().unwrap_or(Duration::MAX),
            max_bytes: usize::try_from(self.store.seed_bytes()).unwrap_or(usize::MAX),
            max_inbound: self.inbound.limit.subscribe(),
        })
    }
}

/// Makes the transport for one channel.
type NewTransport = Box<dyn Fn() -> Arc<dyn Transport> + Send + Sync>;

pub struct TvbusProvider {
    transport: NewTransport,
    session_policy: watch::Receiver<Arc<SessionPolicy>>,
    seeding: Seeding,
}

impl TvbusProvider {
    pub fn new(
        config: &Config,
        store: Arc<StorePolicy>,
        inbound: Arc<InboundSettings>,
        session_policy: watch::Receiver<Arc<SessionPolicy>>,
    ) -> Self {
        let seeding = Seeding::new(config, store, inbound.clone());
        let transport: NewTransport = Box::new(move || Arc::new(EngineTransport::new(&inbound)));
        Self::with_transport(transport, session_policy, seeding)
    }

    pub(crate) fn with_transport(
        transport: NewTransport,
        session_policy: watch::Receiver<Arc<SessionPolicy>>,
        seeding: Seeding,
    ) -> Self {
        Self {
            transport,
            session_policy,
            seeding,
        }
    }
}

pub fn has_scheme(id: &str) -> bool {
    let start = id.get(..SCHEME.len());
    start.is_some_and(|start| start.eq_ignore_ascii_case(SCHEME))
}

/// Drop the scheme, which players and playlists may include.
fn channel_id(id: &str) -> &str {
    if has_scheme(id) {
        &id[SCHEME.len()..]
    } else {
        id
    }
}

fn address(id: &str) -> Result<Address, ProviderError> {
    // Always read as an envelope: a plain `sop://` address may not name a broker here.
    format!("{SCHEME}{}", channel_id(id))
        .parse()
        .map_err(|error| ProviderError::Unresolvable(format!("invalid TVBus address: {error}")))
}

fn open_error(error: OpenError) -> ProviderError {
    match error {
        OpenError::Offline => ProviderError::NoPeers(error.to_string()),
        OpenError::Transport(_) => ProviderError::Network(error.to_string()),
        _ => ProviderError::Backend(error.to_string()),
    }
}

fn stream_error(error: StreamError) -> ProviderError {
    match error {
        StreamError::NoPeers | StreamError::Stalled | StreamError::Offline => {
            ProviderError::NoPeers(error.to_string())
        }
        StreamError::UnsupportedMedia => ProviderError::Unresolvable(error.to_string()),
        StreamError::Closed => ProviderError::Backend(error.to_string()),
    }
}

#[async_trait]
impl StreamProvider for TvbusProvider {
    fn network(&self) -> &'static str {
        "tvbus"
    }

    async fn open(&self, id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        self.open_with_progress(id, crate::start_status::StartProgress::none())
            .await
            .map_err(|failure| failure.error)
    }

    async fn open_with_progress(
        &self,
        id: &str,
        progress: crate::start_status::StartProgress,
    ) -> Result<Box<dyn TsSource>, ProviderStartFailure> {
        let address = address(id)?;
        let startup = self.session_policy.borrow().startup_buffer;
        let options = Options {
            behind: Duration::from_millis(startup.target_ms) + START_MARGIN,
            upload: self.seeding.upload(),
        };
        let stream = tvbus::open(&address, (self.transport)(), options)
            .await
            .map_err(|error| {
                crate::alog!("[tvbus] start failed: {error}");
                open_error(error)
            })?;
        let registered = Instant::now();
        progress.resolved();
        let stats = Arc::new(Stats {
            stream: stream.stats(),
            rates: Mutex::new(Rates {
                measured: tokio::time::Instant::now(),
                downloaded: 0,
                uploaded: 0,
                download: 0,
                upload: 0,
            }),
        });
        let mut source = TvbusSource {
            registered,
            stream,
            stats,
            ready: VecDeque::new(),
            realigner: Realigner::default(),
            received: false,
            discontinuity: false,
        };
        // Wait for whole packets, so that a channel without usable peers or media fails instead
        // of playing nothing.
        let first = tokio::time::timeout(FIRST_BLOCK_TIMEOUT, source.fill())
            .await
            .unwrap_or(Err(if source.received {
                StreamError::UnsupportedMedia
            } else {
                StreamError::NoPeers
            }));
        if let Err(error) = first {
            crate::alog!("[tvbus] start failed: {error}");
            source.shutdown().await;
            return Err(stream_error(error).into());
        }
        crate::alog!(
            "[tvbus] first media after {} ms",
            registered.elapsed().as_millis()
        );
        Ok(Box::new(source))
    }

    fn canonical_id<'a>(&self, id: &'a str) -> Cow<'a, str> {
        Cow::Borrowed(channel_id(id))
    }

    fn check_openable(&self, id: &str) -> Result<(), ProviderError> {
        address(id).map(|_| ())
    }
}

struct Stats {
    stream: tvbus::client::StatsHandle,
    rates: Mutex<Rates>,
}

/// When the rates were last measured, the byte counts then, and the rates.
struct Rates {
    measured: tokio::time::Instant,
    downloaded: u64,
    uploaded: u64,
    download: u64,
    upload: u64,
}

impl StatsReader for Stats {
    fn snapshot(&self) -> SourceStats {
        let mut rates = self.rates.lock().unwrap();
        // Read under the lock, so that the count is never older than the stored one.
        let stats = self.stream.snapshot();
        let elapsed = rates.measured.elapsed();
        if elapsed >= RATE_WINDOW {
            let per_second = |bytes: u64| (u128::from(bytes) * 1000 / elapsed.as_millis()) as u64;
            *rates = Rates {
                measured: tokio::time::Instant::now(),
                download: per_second(stats.downloaded - rates.downloaded),
                upload: per_second(stats.uploaded - rates.uploaded),
                downloaded: stats.downloaded,
                uploaded: stats.uploaded,
            };
        }
        SourceStats {
            peers: stats.peers,
            bitrate: rates.download.saturating_mul(8),
            buffer_ms: u64::from(stats.buffered_blocks) * u64::from(stats.block_ms),
            download_rate: rates.download,
            upload_rate: rates.upload,
            downloaded: stats.downloaded,
            uploaded: stats.uploaded,
            peers_served: stats.peers_served,
            livepos: self.stream.position(),
            // The channel's own clock, so it holds whether or not anything is buffered.
            recent_piece_duration: (stats.block_ms > 0).then_some(PieceDuration {
                duration_ms: stats.block_ms.into(),
                pieces: 1,
            }),
            recovery: Some(LiveRecoveryStats {
                upstream_reconnects: stats.reconnects,
                skipped_evicted_gaps: stats.skips,
                active_upstreams: stats.peers,
                ..LiveRecoveryStats::default()
            }),
            ..SourceStats::default()
        }
    }

    fn peers(&self) -> Vec<PeerStatsRow> {
        self.stream.peers()
    }

    fn piece_window(&self) -> Option<PieceWindowCell> {
        Some(self.stream.block_window())
    }

    fn log_counters(&self) -> (u32, u64) {
        let stats = self.stream.snapshot();
        (stats.peers, stats.reconnects)
    }

    fn drain_peer_changes(&self, out: &mut PeerChanges) {
        self.stream.drain_peer_changes(out);
    }
}

/// Whole packets, and whether media is missing right before them.
type Chunk = (Bytes, bool);

/// Cuts blocks into whole packets. Every block seen so far held whole packets, so those pass
/// through uncopied until one does not.
#[derive(Default)]
struct Realigner {
    resync: Option<TsResync>,
    /// Packets were output since the last gap, so the next block should start with one.
    continuing: bool,
    /// Whether media is missing before the next packet.
    lost: bool,
}

impl Realigner {
    fn push(&mut self, block: tvbus::Block, ready: &mut VecDeque<Chunk>) {
        if block.discontinuity {
            *self = Self {
                lost: true,
                ..Self::default()
            };
        }
        if self.resync.is_none() && is_aligned(&block.media) {
            self.continuing = true;
            ready.push_back((block.media, std::mem::take(&mut self.lost)));
            return;
        }
        let output = self
            .resync
            .get_or_insert_with(TsResync::new)
            .push_report(&block.media);
        // `TsResync` does not report what it drops before its first packet.
        if self.continuing {
            let dropped = output.selected.first().map_or(output.consumed, |s| s.start);
            self.lost |= dropped > 0;
            self.continuing = output.selected.is_empty();
        }
        let media = Bytes::from(output.bytes);
        let mut start = 0;
        for boundary in output.boundaries {
            if boundary.output_offset > start {
                let chunk = Bytes::copy_from_slice(&media[start..boundary.output_offset]);
                ready.push_back((chunk, std::mem::take(&mut self.lost)));
                start = boundary.output_offset;
            }
            self.lost = true;
        }
        if start < media.len() {
            // After a gap a tiny retained suffix must not pin the entire block.
            let chunk = if start == 0 {
                media
            } else {
                Bytes::copy_from_slice(&media[start..])
            };
            ready.push_back((chunk, std::mem::take(&mut self.lost)));
        }
    }
}

struct TvbusSource {
    registered: Instant,
    stream: MediaStream,
    stats: Arc<Stats>,
    ready: VecDeque<Chunk>,
    realigner: Realigner,
    received: bool,
    discontinuity: bool,
}

impl TvbusSource {
    /// Wait until `ready` holds media.
    async fn fill(&mut self) -> Result<(), StreamError> {
        while self.ready.is_empty() {
            let block = self.stream.next().await?;
            self.received = true;
            self.realigner.push(block, &mut self.ready);
        }
        Ok(())
    }
}

#[async_trait]
impl TsSource for TvbusSource {
    fn resolved_at(&self) -> Option<Instant> {
        Some(self.registered)
    }
    async fn next(&mut self) -> Option<Bytes> {
        if let Err(error) = self.fill().await {
            if error != StreamError::Closed {
                crate::alog!("[tvbus] stream ended: {error}");
            }
            return None;
        }
        let (media, lost) = self.ready.pop_front()?;
        self.discontinuity |= lost;
        Some(media)
    }

    async fn shutdown(&mut self) {
        self.stream.shutdown().await;
    }

    fn take_discontinuity(&mut self) -> bool {
        std::mem::take(&mut self.discontinuity)
    }

    fn stats(&self) -> SourceStats {
        self.stats.snapshot()
    }

    fn stats_handle(&self) -> Option<StatsHandle> {
        Some(self.stats.clone())
    }
}

#[cfg(test)]
mod tests;
