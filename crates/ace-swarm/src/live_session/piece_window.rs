//! The live piece window near the edge (#705): which pieces the session holds, has in flight
//! or still misses, read by the HTTP layer.
//!
//! The piece state (reassembler, scheduler, active peers) is owned by the pool actor and guarded
//! by no lock, so a reader cannot copy it directly. Instead the reader raises a demand flag and
//! waits briefly; the actor checks that flag where it already publishes live statistics and,
//! only when a reader asked, builds one bounded snapshot. When nobody reads, the actor's cost is
//! one relaxed atomic load per statistics publication: no per-piece work, no allocation, no task.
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
pub(crate) struct WindowInputs {
    pub pos: u64,
    pub delivered: Option<u64>,
    pub head: u64,
    pub last: u64,
    pub coverage: Option<(u64, u64)>,
}

/// Build a window from the given positions and per-piece lookups. Precedence per piece:
/// played (behind `pos`), have, requested, evicted, missing.
pub(crate) fn build(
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

    /// Actor side: build and publish a snapshot only when a reader asked for one.
    #[inline]
    pub(crate) fn publish_if_wanted(&self, build: impl FnOnce() -> PieceWindow) {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn inputs(pos: u64, last: u64, coverage: Option<(u64, u64)>) -> WindowInputs {
        WindowInputs {
            pos,
            delivered: Some(pos),
            head: last,
            last,
            coverage,
        }
    }

    #[test]
    fn states_follow_precedence_and_counts_match() {
        // Pieces 100..=104 played, cursor 105, coverage starts at 108, request head 115.
        let window = build(
            inputs(105, 115, Some((108, 115))),
            |p| p == 107 || p == 110,
            |p| p == 109,
            |p| match p {
                111 => 2,
                110 => 1, // held wins over a stale in-flight slot
                _ => 0,
            },
        );
        assert_eq!(window.from, 89, "16 pieces of trail behind the cursor");
        assert_eq!(window.to, 115);
        assert!(!window.truncated);
        // 105,106 evicted (below coverage); 107 have; 108 missing; 109 requested and held
        // by no connected peer; 110 have; 111 requested at two peers; 112..=115 missing.
        assert_eq!(&window.states[(105 - 89) as usize..], "eehmrhrmmmm");
        assert!(window.states[..16].bytes().all(|b| b == b'p'));
        assert_eq!(
            window.counts,
            PieceCounts {
                played: 16,
                have: 2,
                requested: 2,
                evicted: 2,
                missing: 5,
            }
        );
        assert_eq!(window.in_flight, vec![(109, 0), (111, 2)]);
        assert_eq!(window.states.len() as u64, window.to - window.from + 1);
        assert_eq!(
            (window.live_first, window.live_last),
            (Some(108), Some(115))
        );
    }

    #[test]
    fn window_is_bounded_and_anchored_on_the_cursor_when_the_edge_is_far() {
        // Held and requested pieces sit just past the cursor; the far edge is cut instead.
        let window = build(
            inputs(1_000, 5_000, None),
            |p| p == 1_000 || p == 1_511,
            |p| p == 1_001,
            |_| 0,
        );
        assert_eq!(window.from, 1_000, "no room left for the trail");
        assert_eq!(window.to, 1_000 + PIECE_WINDOW_MAX - 1);
        assert_eq!(window.states.len() as u64, PIECE_WINDOW_MAX);
        assert!(window.truncated);
        assert!(window.states.starts_with("hr"));
        assert!(window.states.ends_with('h'));
        assert_eq!(window.counts.played, 0);
        assert_eq!(
            window.counts.missing,
            PIECE_WINDOW_MAX - 3,
            "no coverage: nothing evicted"
        );
    }

    #[test]
    fn trail_shrinks_before_the_span_ahead_is_cut() {
        // 500 pieces ahead leave room for 12 of the 16 trailing pieces.
        let window = build(inputs(1_000, 1_499, None), |_| false, |_| false, |_| 0);
        assert_eq!((window.from, window.to), (988, 1_499));
        assert!(!window.truncated);
        assert_eq!(window.counts.played, 12);
        // Exactly 512 pieces from the cursor still fit; one more is truncated.
        let window = build(inputs(1_000, 1_511, None), |_| false, |_| false, |_| 0);
        assert_eq!(
            (window.from, window.to, window.truncated),
            (1_000, 1_511, false)
        );
        let window = build(inputs(1_000, 1_512, None), |_| false, |_| false, |_| 0);
        assert_eq!(
            (window.from, window.to, window.truncated),
            (1_000, 1_511, true)
        );
    }

    #[test]
    fn window_near_zero_and_with_cursor_past_the_head() {
        let window = build(inputs(3, 1, None), |_| false, |_| false, |_| 0);
        assert_eq!((window.from, window.to), (0, 3));
        assert_eq!(window.states, "pppm");
        assert!(!window.truncated);
    }

    #[test]
    fn pieces_move_from_missing_to_requested_to_have_to_played() {
        let cov = Some((10, 20));
        let at = |pos, have: bool, req: bool| {
            let window = build(
                inputs(pos, 20, cov),
                |p| have && p == 12,
                |p| req && p == 12,
                |_| 0,
            );
            window.states.as_bytes()[(12 - window.from) as usize]
        };
        assert_eq!(at(10, false, false), b'm');
        assert_eq!(at(10, false, true), b'r');
        assert_eq!(at(10, true, false), b'h');
        assert_eq!(at(13, true, false), b'p');
    }

    #[test]
    fn a_timed_out_piece_counts_the_stalled_peer_and_its_replacement() {
        use crate::scheduler::{ActivePeers, Scheduler};
        use ace_wire::extended::LivePosition;
        use std::net::{Ipv4Addr, SocketAddrV4};

        let window_of = |active: &ActivePeers, scheduler: &Scheduler| {
            build(
                inputs(5, 5, active.coverage_bounds()),
                |_| false,
                |p| scheduler.is_requested(p),
                |p| active.in_flight_peers(p),
            )
        };
        let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0);
        let covering = LivePosition {
            min_piece: 0,
            max_piece: 100,
            position: -1,
            distance_from_source: 1,
        };
        let mut active = ActivePeers::new();
        let mut scheduler = Scheduler::new(4);
        active.insert(1, addr, covering);
        active.set_unchoked(1, true);
        assert_eq!(active.assign(&mut scheduler, 5, 5).len(), 1);
        assert_eq!(window_of(&active, &scheduler).in_flight, vec![(5, 1)]);

        // A second peer joins; piece 5 times out at peer 1, which keeps its slot.
        active.insert(2, addr, covering);
        active.set_unchoked(2, true);
        active.reissue(&mut scheduler, 5);
        let window = window_of(&active, &scheduler);
        assert_eq!(window.in_flight, vec![(5, 1)]);
        assert_eq!(window.states.as_bytes()[(5 - window.from) as usize], b'r');

        // Re-requested from peer 2: both peers now count.
        assert_eq!(active.assign(&mut scheduler, 5, 5).len(), 1);
        assert_eq!(window_of(&active, &scheduler).in_flight, vec![(5, 2)]);

        // Complete: no longer requested anywhere.
        active.complete_everywhere(5);
        scheduler.on_complete(5);
        let window = window_of(&active, &scheduler);
        assert!(window.in_flight.is_empty());
        assert_eq!(window.counts.requested, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn read_waits_for_the_actor_and_reuses_a_fresh_snapshot() {
        let cell = PieceWindowCell::new();
        let built = std::sync::atomic::AtomicU32::new(0);
        let make = || {
            built.fetch_add(1, Ordering::Relaxed);
            build(inputs(5, 6, None), |_| false, |_| false, |_| 0)
        };
        // Nobody asked: the actor builds nothing.
        cell.publish_if_wanted(make);
        assert_eq!(built.load(Ordering::Relaxed), 0);

        // The actor publishes while the reader waits.
        let reader = cell.clone();
        let read = tokio::spawn(async move {
            reader
                .read(Duration::from_millis(250), Duration::from_secs(1))
                .await
        });
        tokio::task::yield_now().await;
        cell.publish_if_wanted(make);
        cell.publish_if_wanted(make);
        assert_eq!(built.load(Ordering::Relaxed), 1, "one build per request");
        let (age, window) = read.await.unwrap().expect("published");
        assert_eq!(age, Duration::ZERO);
        assert_eq!(window.pos, 5);

        // A fresh snapshot is served without asking again.
        let again = cell
            .read(Duration::from_millis(250), Duration::from_secs(1))
            .await;
        assert!(again.is_some());
        cell.publish_if_wanted(make);
        assert_eq!(built.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn read_times_out_to_the_previous_snapshot_or_none() {
        let cell = PieceWindowCell::new();
        let wait = Duration::from_millis(250);
        assert!(cell.read(wait, wait).await.is_none(), "never built");
        cell.publish(build(inputs(5, 6, None), |_| false, |_| false, |_| 0));
        tokio::time::advance(Duration::from_secs(3)).await;
        let (age, window) = cell.read(wait, wait).await.expect("stale snapshot");
        assert!(age >= Duration::from_secs(3), "{age:?}");
        assert_eq!(window.pos, 5);
    }
}
