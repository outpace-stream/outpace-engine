use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

/// Most pieces one snapshot describes.
pub const PIECE_WINDOW_MAX: u64 = 512;
/// Pieces behind the playback cursor included for context, when the window has room.
pub const PIECE_WINDOW_TRAIL: u64 = 16;

/// State of one piece in [`PieceWindow::states`], one ASCII character per piece.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PieceState {
    /// `p`: behind the playback cursor, already taken for output (or skipped past).
    Played,
    /// `h`: complete and held, waiting for output.
    Have,
    /// `r`: requested from at least one peer and not yet complete.
    Requested,
    /// `e`: not held, not requested, and below every unchoked peer's advertised window,
    /// so no connected upstream can serve it any more.
    Evicted,
    /// `m`: not held and not requested; a peer may still serve it, or the source has not
    /// produced it yet.
    Missing,
}

impl PieceState {
    pub const fn code(self) -> u8 {
        match self {
            Self::Played => b'p',
            Self::Have => b'h',
            Self::Requested => b'r',
            Self::Evicted => b'e',
            Self::Missing => b'm',
        }
    }
}

/// Number of pieces in each state within one window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PieceCounts {
    pub played: u64,
    pub have: u64,
    pub requested: u64,
    pub evicted: u64,
    pub missing: u64,
}

/// One bounded snapshot of the live piece window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PieceWindow {
    /// First piece described by `states`.
    pub from: u64,
    /// Last piece described by `states` (inclusive): the request head, or the cursor when
    /// that is further ahead, capped at `pos + 511`.
    pub to: u64,
    /// Reassembler cursor: the next piece not yet taken for output.
    pub pos: u64,
    /// Delivery cursor, never ahead of `pos`.
    pub delivered: Option<u64>,
    /// Trusted (corroborated) live head.
    pub head: u64,
    /// Request head: the highest piece any request may target.
    pub last: u64,
    /// Union of the unchoked peers' advertised windows.
    pub live_first: Option<u64>,
    pub live_last: Option<u64>,
    /// The span from the cursor to the request head did not fit: `to` stops 511 pieces
    /// past `pos`, so pieces between `to` and the request head are not described.
    pub truncated: bool,
    /// One [`PieceState::code`] per piece from `from` to `to`, at most [`PIECE_WINDOW_MAX`].
    pub states: String,
    pub counts: PieceCounts,
    /// `(piece, peers)` for each requested piece: how many connected peers hold an
    /// in-flight slot for it. `0` means selected but held by no connected peer (transient).
    /// After a request times out the stalled peer keeps its slot, so the piece shows `1`
    /// until it is re-requested from another peer, then `2`.
    pub in_flight: Vec<(u64, u32)>,
}

type Published = Option<(Instant, Arc<PieceWindow>)>;

struct Inner {
    wanted: AtomicBool,
    latest: watch::Sender<Published>,
}

/// Hand-off between the pool actor, which builds a [`PieceWindow`] on demand, and readers.
#[derive(Clone)]
pub struct PieceWindowCell(Arc<Inner>);

impl Default for PieceWindowCell {
    fn default() -> Self {
        Self::new()
    }
}

impl PieceWindowCell {
    pub fn new() -> Self {
        Self(Arc::new(Inner {
            wanted: AtomicBool::new(false),
            latest: watch::Sender::new(None),
        }))
    }

    /// Actor side: build and publish a snapshot only when a reader asked for one.
    #[inline]
    pub fn publish_if_wanted(&self, build: impl FnOnce() -> PieceWindow) {
        if self.0.wanted.load(Ordering::Relaxed) && self.0.wanted.swap(false, Ordering::AcqRel) {
            self.publish(build());
        }
    }

    /// Publish `window` unconditionally (also used by tests and fallbacks).
    pub fn publish(&self, window: PieceWindow) {
        self.0
            .latest
            .send_replace(Some((Instant::now(), Arc::new(window))));
    }

    /// Reader side: the latest snapshot and its age. A snapshot younger than `fresh` is
    /// returned as is; otherwise ask the actor for a new one and wait up to `wait`. When the
    /// actor does not answer in time (it is idle, stalled or reconnecting), the previous
    /// snapshot is returned with its age, or `None` when there never was one.
    pub async fn read(
        &self,
        fresh: Duration,
        wait: Duration,
    ) -> Option<(Duration, Arc<PieceWindow>)> {
        let mut rx = self.0.latest.subscribe();
        let current = rx.borrow_and_update().clone();
        if let Some((at, window)) = &current {
            if at.elapsed() < fresh {
                return Some((at.elapsed(), window.clone()));
            }
        }
        // Subscribed before raising the flag, so a publish in between is not missed.
        self.0.wanted.store(true, Ordering::Release);
        let _ = tokio::time::timeout(wait, rx.changed()).await;
        let latest = rx.borrow().clone();
        latest.map(|(at, window)| (at.elapsed(), window))
    }
}
