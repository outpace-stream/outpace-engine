use std::sync::atomic::{AtomicU32, AtomicU64};
use std::sync::Arc;

/// Position and active coverage published by the follower.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LivePosition {
    /// Reassembler cursor: the next piece not yet taken for output.
    pub pos: Option<u64>,
    /// Delivery cursor: every piece before it has had all of its output sent to the
    /// consumer channel (the MPEG-TS resync may still hold one trailing packet). Never
    /// ahead of `pos`; lags it while a taken piece's segments wait for channel capacity,
    /// and after an evicted-gap skip until the next piece is sent.
    pub delivered: Option<u64>,
    /// Request head: the highest piece any request may target (`max` of the trusted head
    /// and the highest advertised claim).
    pub last: Option<u64>,
    /// Trusted live head: the corroborated live edge (one vote per host), never behind the
    /// piece before `pos`.
    pub head: Option<u64>,
    pub live_first: Option<u64>,
    pub live_last: Option<u64>,
    pub buffer_pieces: u64,
    pub buffer_complete: bool,
}

/// Source-session recovery occurrences, independent of presentation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryEvent {
    UpstreamReconnect,
    StaleTeardown,
    SkippedEvictedGap,
    SignatureReject,
}

/// Observation sink independent of engine statistics presentation.
pub trait LiveObserver: Send + Sync {
    fn recovery_event(&self, _event: RecoveryEvent) {}
    fn active_upstreams(&self, _count: u32) {}
    /// The session leased its seed store; inbound peers served from it count in `slot` (#859).
    fn seed_leased(&self, _slot: crate::listen::ServeSlot) {}
    fn received_bytes(&self, count: u64);
    fn publish_position(&self, position: Option<LivePosition>, buffer_ms: u64);
    /// Invalidate timing estimates across a piece gap or transport resynchronization.
    fn discontinuity(&self) {}
    /// Clear active coverage while preserving historical position fields.
    fn clear_active_coverage(&self);
    /// Table the pool lists its connected upstream peers in, read by the observer (#700).
    fn peer_table(&self) -> Option<super::PeerTable> {
        None
    }
    /// Cell the pool publishes its piece window in when a reader asks for it (#705).
    fn piece_window(&self) -> Option<super::PieceWindowCell> {
        None
    }
}

/// Shared counters; received wire bytes are reported separately through the observer.
#[derive(Clone)]
pub struct LiveCounters {
    pub peers: Arc<AtomicU32>,
    pub downloaded: Arc<AtomicU64>,
    pub uploaded: Arc<AtomicU64>,
    pub peers_served: Arc<AtomicU32>,
}
