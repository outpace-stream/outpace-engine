//! Network-independent live and finite media provider contracts.
mod metadata;
mod peers;
pub mod playback;
mod rate;
pub mod search;
mod start;
mod window;
pub use metadata::*;
pub use peers::*;
pub use rate::*;
pub use start::*;
pub use window::*;

/// Shared upload counters for a single store lifetime. Clones must share the
/// same allocation, including when a broadcast takes over a playing store.
pub type SeedSlot = std::sync::Arc<dyn SeedAccounting>;
pub trait SeedAccounting: Send + Sync + std::fmt::Debug {
    fn is_finished(&self) -> bool;
    /// Return only bytes not yet claimed by any holder of this store.
    fn take_leech_uploads(&self) -> u64;
    fn take_broadcast_uploads(&self) -> u64;
}

pub use async_trait::async_trait;
pub use bytes::Bytes;

use std::sync::Arc;

/// Stats snapshot for `/status` (clean field names only).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceStats {
    pub peers: u32,
    pub bitrate: u64,       // bits/sec
    pub buffer_ms: u64,     // buffered duration estimate
    pub download_rate: u64, // measured reassembled payload bytes/sec
    pub upload_rate: u64,   // measured uploaded bytes/sec
    pub livepos: Option<LivePositionStats>,
    /// Independent of the reassembler buffer and absent for sources without a startup reservoir.
    pub startup_prebuffer: Option<StartupPrebufferStats>,
    /// Recent timing from the current live continuity epoch.
    pub recent_piece_duration: Option<PieceDuration>,
    /// Source-session recovery observations; None for unsupported providers.
    pub recovery: Option<LiveRecoveryStats>,
    /// Bytes downloaded from the source and emitted as MPEG-TS.
    pub downloaded: u64,
    /// Bytes we have uploaded (served to peers) on this source.
    pub uploaded: u64,
    /// Distinct peers we have served at least one chunk to.
    pub peers_served: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StartupPrebufferPhase {
    Collecting,
    Draining,
    Released,
    Disabled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct StartupPrebufferStats {
    pub phase: StartupPrebufferPhase,
    pub reservoir_ms: u64,
    pub target_ms: u64,
}

/// Preserve the ratio so sub-millisecond precision is kept until lag is scaled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PieceDuration {
    pub duration_ms: u64,
    pub pieces: u64,
}

/// The cumulative counters the engine's traffic totals read from a source (#745).
#[derive(Debug, Clone, Default)]
pub struct SourceTraffic {
    /// As [`SourceStats::downloaded`].
    pub downloaded: u64,
    /// As [`SourceStats::uploaded`]: the live pool's reciprocal uploads only.
    pub uploaded: u64,
    /// The serve slot of the seed store this source leases, which counts what inbound peers
    /// are served from it; `None` until it leases one.
    pub seed_slot: Option<SeedSlot>,
}

/// Where a stream's descriptor came from: the source that answered, the namespace of the name
/// it answered, and, for a saved copy served after the source failed, the copy's age. Labels
/// only: never a name, host or URL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolutionProvenance {
    pub source: &'static str,
    pub namespace: Option<&'static str>,
    pub saved_age_secs: Option<u64>,
}

/// Historical recovery occurrences and the current admitted transport gauge.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct LiveRecoveryStats {
    pub upstream_reconnects: u64,
    pub stale_teardowns: u64,
    pub skipped_evicted_gaps: u64,
    /// Skips forward because playback fell behind the live edge by more than its cushion.
    pub skipped_behind_live: u64,
    pub signature_rejects: u64,
    pub active_upstreams: u32,
}

/// Provider piece observations, not a client's playhead or wall-clock timestamps.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LivePositionStats {
    pub pos: Option<u64>,
    /// Next piece whose media has not been fully handed to the source channel.
    pub delivered: Option<u64>,
    /// Pool request head: the highest piece any request may target.
    pub last: Option<u64>,
    /// Trusted (corroborated) live head.
    pub head: Option<u64>,
    pub live_first: Option<u64>,
    pub live_last: Option<u64>,
    pub buffer_pieces: u64,
    /// Measured duration of `buffer_pieces`, in milliseconds. Unlike `SourceStats::buffer_ms`
    /// it is never replaced by a decorator's own buffer (the startup reservoir), so it stays
    /// in the same units as `buffer_pieces`. Meaningful only when `buffer_complete`.
    pub buffer_pieces_ms: u64,
    pub buffer_complete: bool,
}

/// One connected peer of a live source with its measured rates (#700).
#[derive(Debug, Clone, PartialEq)]
pub struct PeerStatsRow {
    pub peer: PeerSnapshot,
    /// Received piece bytes per second, averaged like `SourceStats::download_rate`.
    pub download_rate: u64,
    /// Reciprocally served bytes per second.
    pub upload_rate: u64,
    /// Share of the piece range being requested, from the next piece to output (`pos`) to the
    /// request head (`last`), that the peer advertises. Pieces already held in that range
    /// still count. `None` before the source has a position, or while `last` is behind `pos`.
    pub has_percent: Option<f64>,
}

/// Independently readable; implementations must never lock the source across an await.
pub trait StatsReader: Send + Sync {
    fn snapshot(&self) -> SourceStats;
    /// The counters the engine's traffic totals read (#745). The default takes a snapshot and
    /// reports no seed store; live sources read their counters directly. Decorators forward
    /// their inner reader.
    fn traffic(&self) -> SourceTraffic {
        let stats = self.snapshot();
        SourceTraffic {
            downloaded: stats.downloaded,
            uploaded: stats.uploaded,
            seed_slot: None,
        }
    }
    /// Connected peers, for `/streams/{network}/{id}/peers`. Sources without peers (and
    /// fallbacks that cache a snapshot) report none; decorators forward their inner reader.
    fn peers(&self) -> Vec<PeerStatsRow> {
        Vec::new()
    }
    /// Where a live swarm source publishes its piece window on demand, for
    /// `/streams/{network}/{id}/pieces` (#705). `None` for sources without one; decorators
    /// forward their inner reader.
    fn piece_window(&self) -> Option<PieceWindowCell> {
        None
    }
    /// The connected peer count and the upstream reconnect total, for the stream log's sampler
    /// (#706), once a second per running session. Live sources read both without a lock; the
    /// default takes a full snapshot. Decorators forward their inner reader.
    fn log_counters(&self) -> (u32, u64) {
        let stats = self.snapshot();
        (
            stats.peers,
            stats
                .recovery
                .map_or(0, |recovery| recovery.upstream_reconnects),
        )
    }
    /// Move the peer joins and drops since the previous call into `out`, for the stream log
    /// (#706). Sources without a peer table report none; decorators forward their inner reader.
    fn drain_peer_changes(&self, out: &mut PeerChanges) {
        out.clear();
    }
    /// The seed-registry key a live swarm source stores its pieces under (its infohash), so a
    /// traffic report can add what the seed listener served from them (#746). `None` for
    /// sources without one; decorators forward their inner reader.
    fn seed_key(&self) -> Option<[u8; 20]> {
        None
    }
}
pub type StatsHandle = Arc<dyn StatsReader>;

/// A live MPEG-TS byte source for one stream. Source decorators may buffer chunks, but must
/// preserve metadata, statistics, and the discontinuity associated with each returned chunk.
#[async_trait]
pub trait TsSource: Send {
    /// Next contiguous MPEG-TS chunk, or None at end-of-stream.
    async fn next(&mut self) -> Option<Bytes>;
    /// Finish owned background work before this source is destroyed. Stateful sources
    /// and owning decorators override this; only stateless sources may use the no-op.
    /// Pending cleanup retains ownership rather than treating a timeout as completion.
    async fn shutdown(&mut self) {}
    /// Report a known gap immediately before the most recently returned chunk. Sources that
    /// recover by skipping unavailable media override this; ordinary sources stay contiguous.
    fn take_discontinuity(&mut self) -> bool {
        false
    }
    fn stats(&self) -> SourceStats;
    fn stats_handle(&self) -> Option<StatsHandle> {
        None
    }
    /// Optional normalization readiness and terminal state, independent of media EOF.
    /// Raw sources allocate no state channel.
    fn playback_state(&self) -> Option<playback::PlaybackStateHandle> {
        None
    }
    /// Generation of the most recently returned chunk, not the latest asynchronous
    /// playback snapshot. Owning decorators preserve this ordered media metadata.
    fn chunk_generation(&self) -> Option<u64> {
        None
    }
    /// Descriptor metadata resolved alongside this exact source, if any.
    fn metadata(&self) -> StreamMetadata {
        StreamMetadata::default()
    }
    /// Monotonic time at which the live descriptor was resolved, for startup tracing.
    fn resolved_at(&self) -> Option<std::time::Instant> {
        None
    }
    /// Record where this source's descriptor came from. Sources that report it override
    /// this and [`Self::resolution`]; owning decorators forward both.
    fn set_resolution(&mut self, _resolution: ResolutionProvenance) {}
    /// Where this source's descriptor came from, if recorded.
    fn resolution(&self) -> Option<ResolutionProvenance> {
        None
    }
}

/// A finite, ordered VOD byte stream with a known total length. Unlike [`TsSource`] (an
/// unbounded live stream), a VOD source ends after exactly `content_length()` bytes.
///
/// A source may cover the whole file or an arbitrary byte range (see [`VodContent::open_range`]);
/// in both cases `content_length()` is the number of bytes this source will emit.
#[async_trait]
pub trait VodByteSource: Send {
    /// Number of bytes this source will emit (the whole file, or a requested range's length).
    fn content_length(&self) -> u64;
    /// Next verified, ordered chunk, or None at end-of-content.
    async fn next(&mut self) -> Option<Bytes>;
}

/// A resolved VOD torrent: its total length is known, and verified byte ranges can be
/// opened on demand. Splitting resolution from range-opening lets the HTTP layer read the total
/// length once (to validate a `Range` header) before deciding which pieces to download, so seek
/// requests fetch only the covering pieces rather than the whole file.
///
/// Lengths and ranges here are torrent-wide. A multi-file torrent ([`Self::files`] is `Some`)
/// is never served whole: callers select one file through the application, which views
/// that file's span on this same handle.
#[async_trait]
pub trait VodContent: Send + Sync {
    /// Torrent-wide content length in bytes (the single file, or every multi-file entry).
    fn content_length(&self) -> u64;
    /// Open a verified byte source for the inclusive byte range `[start, end]`. The returned
    /// source emits exactly those bytes, each SHA-1-verified (per covering piece) before
    /// emission. `start`/`end` must satisfy `start <= end < content_length()`.
    async fn open_range(
        &self,
        start: u64,
        end: u64,
    ) -> Result<Box<dyn VodByteSource>, ProviderError>;
    /// Raw metainfo `info.files` table, or `None` for single-file content. Deliberately not
    /// defaulted: a wrapper that forgot to forward it would expose a multi-file torrent as
    /// one aggregate file.
    fn files(&self) -> Option<&[VodFile]>;
    /// Prepare to serve the selected multi-file entry `index` (the disk-space preflight for
    /// its covering pieces). Single-file content is checked once at resolution instead.
    async fn prepare_file(&self, index: usize) -> Result<(), ProviderError>;
}

/// Adapter for one network (e.g. "ace").
#[async_trait]
pub trait StreamProvider: Send + Sync {
    fn network(&self) -> &'static str;
    /// Open a live TS source for `id` (the provider resolves/discovers internally).
    async fn open(&self, id: &str) -> Result<Box<dyn TsSource>, ProviderError>;

    /// Preserve a structured cause for supervised starts; legacy providers default to unknown.
    async fn open_classified(&self, id: &str) -> Result<Box<dyn TsSource>, ProviderStartFailure> {
        self.open(id).await.map_err(ProviderStartFailure::from)
    }

    /// [`open_classified`](Self::open_classified) that also reports start progress (the
    /// descriptor is resolved) for the native status route. Providers without intermediate
    /// progress keep the default.
    async fn open_with_progress(
        &self,
        id: &str,
        progress: StartProgress,
    ) -> Result<Box<dyn TsSource>, ProviderStartFailure> {
        let _ = progress;
        self.open_classified(id).await
    }

    /// Resolve `id` to a single-file VOD, returning its geometry (total length) and a handle for
    /// opening verified byte ranges. Defaults to unsupported; networks with a VOD path override
    /// this. Kept separate from [`open`](Self::open) because VOD is finite, length-known content
    /// (seekable), not an unbounded live stream.
    async fn resolve_vod(&self, _id: &str) -> Result<Box<dyn VodContent>, ProviderError> {
        Err(ProviderError::Backend(
            "this network does not support VOD".into(),
        ))
    }

    /// The spelling of `id` that the manager keys sessions, VOD handles and stops on. Ids that
    /// differ only in a case-insensitive part must map to one canonical form, or two spellings of
    /// one stream would start two swarms and miss each other's caches. Defaults to `id` unchanged.
    fn canonical_id<'a>(&self, id: &'a str) -> std::borrow::Cow<'a, str> {
        std::borrow::Cow::Borrowed(id)
    }

    /// Offline check that [`open`](Self::open) would get past id resolution, for routes that
    /// hand out playback URLs before opening (compat `/ace/getstream?format=json`). Must not
    /// touch the network or start anything. Defaults to accepting every id.
    fn check_openable(&self, _id: &str) -> Result<(), ProviderError> {
        Ok(())
    }
}

#[derive(Debug)]
pub enum ProviderError {
    ProtectedContent,
    InvalidProtection,
    CapacityExhausted,
    NotFound,
    Backend(String),
    /// No peer could be found or reached for the stream: no metadata peer answered content-id
    /// resolution, or initial swarm discovery found nobody. The message is a diagnostic for the
    /// log; HTTP clients get the stable `no_peers` code instead.
    NoPeers(String),
    /// A network step (catalog hosts) was unreachable, as distinct from [`Self::NoPeers`]. The
    /// message is a diagnostic for the log; HTTP clients get the stable `network` code.
    Network(String),
    /// A shared resolver (the catalog-resolution cache) was at capacity. HTTP statuses are those
    /// of [`Self::Backend`]; native clients get the stable `capacity` code. The message is a
    /// diagnostic for the log.
    ResolverBusy(String),
    /// The id is well-formed, but the provider holds no verified metadata to open it with and
    /// will not guess (#164: a bare infohash without a verified transport descriptor). The
    /// message is user-facing: it explains the refusal and how to open the stream instead, and
    /// is safe to return to HTTP clients and to print in the CLI.
    Unresolvable(String),
    /// [`Self::Unresolvable`] because the catalog lookup that would have verified the id could
    /// not reach the catalog. HTTP statuses and the user-facing message are those of
    /// `Unresolvable`; native clients get the stable `network` code.
    UnresolvableNetwork(String),
    /// The id resolved to an origin HLS source, which cannot be opened as raw TS. HTTP callers
    /// hand this URL to the player (or the opt-in managed relay); no local session or piece
    /// geometry is created. `Debug` and `Display` never include the (possibly signed) URL.
    DirectHls(Box<HlsOrigin>),
    /// A VOD download does not fit on the disk cache, or the disk filled while it ran. The
    /// message is user-facing (required and available sizes only) and safe to return to HTTP
    /// clients; native clients get the stable `no_space` code.
    NoSpace(String),
}

impl std::fmt::Display for ProviderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProviderError::ProtectedContent => f.write_str("encrypted content is not supported"),
            ProviderError::InvalidProtection => f.write_str("invalid content protection metadata"),
            ProviderError::CapacityExhausted => f.write_str("session capacity reached"),
            ProviderError::NotFound => f.write_str("not found"),
            ProviderError::Backend(msg)
            | ProviderError::NoPeers(msg)
            | ProviderError::Network(msg)
            | ProviderError::ResolverBusy(msg)
            | ProviderError::Unresolvable(msg)
            | ProviderError::UnresolvableNetwork(msg)
            | ProviderError::NoSpace(msg) => f.write_str(msg),
            ProviderError::DirectHls(_) => {
                f.write_str("source is origin HLS; open it through an HTTP playback route")
            }
        }
    }
}
