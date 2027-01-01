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

/// Cursor and edge positions a window is built around.
#[derive(Clone, Copy, Debug)]
pub struct WindowInputs {
    pub pos: u64,
    pub delivered: Option<u64>,
    pub head: u64,
    pub last: u64,
    pub coverage: Option<(u64, u64)>,
}

/// Build a window from the given positions and per-piece lookups. Precedence per piece:
/// played (behind `pos`), have, requested, evicted, missing.
pub fn build_piece_window(
    inputs: WindowInputs,
    have: impl Fn(u64) -> bool,
    requested: impl Fn(u64) -> bool,
    in_flight_peers: impl Fn(u64) -> u32,
) -> PieceWindow {
    // Anchored on the cursor: held and requested pieces all lie at or after `pos`, and the
    // reassembler holds at most `max_reasm_pieces_ahead` (512 by default) pieces past it, so
    // with the default limit a window of 512 pieces from `pos` hides none of them. The trail
    // behind the cursor only uses room the span ahead leaves free.
    let ahead = inputs.last.max(inputs.pos);
    let to = ahead.min(inputs.pos.saturating_add(PIECE_WINDOW_MAX - 1));
    let from = inputs
        .pos
        .saturating_sub(PIECE_WINDOW_TRAIL)
        .max(to.saturating_sub(PIECE_WINDOW_MAX - 1));
    let truncated = ahead > to;
    let live_first = inputs.coverage.map(|(first, _)| first);
    let len = (to - from + 1) as usize;
    let mut states = String::with_capacity(len);
    let mut counts = PieceCounts::default();
    // Sized once for the worst case (every piece requested): two allocations per snapshot.
    let mut in_flight = Vec::with_capacity(len);
    for piece in from..=to {
        let state = if piece < inputs.pos {
            counts.played += 1;
            PieceState::Played
        } else if have(piece) {
            counts.have += 1;
            PieceState::Have
        } else {
            let peers = in_flight_peers(piece);
            if peers > 0 || requested(piece) {
                counts.requested += 1;
                in_flight.push((piece, peers));
                PieceState::Requested
            } else if live_first.is_some_and(|first| piece < first) {
                counts.evicted += 1;
                PieceState::Evicted
            } else {
                counts.missing += 1;
                PieceState::Missing
            }
        };
        states.push(char::from(state.code()));
    }
    PieceWindow {
        from,
        to,
        pos: inputs.pos,
        delivered: inputs.delivered,
        head: inputs.head,
        last: inputs.last,
        live_first,
        live_last: inputs.coverage.map(|(_, last)| last),
        truncated,
        states,
        counts,
        in_flight,
    }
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

    /// Actor side: whether a reader is waiting for a snapshot.
    #[inline]
    pub fn is_wanted(&self) -> bool {
        self.0.wanted.load(Ordering::Relaxed)
    }

    /// Actor side: build and publish a snapshot only when a reader asked for one.
    #[inline]
    pub fn publish_if_wanted(&self, build: impl FnOnce() -> PieceWindow) {
        if self.is_wanted() && self.0.wanted.swap(false, Ordering::AcqRel) {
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
