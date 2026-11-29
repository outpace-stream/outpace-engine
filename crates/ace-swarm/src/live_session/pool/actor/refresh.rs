//! Replace lagging upstreams with fresher ones (#601).
//!
//! Before this, background refill admitted any peer whose window could serve the next
//! needed piece, and an active upstream was only replaced when the whole pool stopped
//! making progress. On busy live channels the pool filled with peers whose windows ended
//! just past our cursor. Those peers are themselves behind the source, so the cursor
//! advanced at their pace, slower than the live edge, and the startup reservoir drained.
//!
//! The policy is relative to two values the pool already trusts:
//!
//! - our own cursor (`next_needed`), and
//! - the corroborated live head ([`Continuity::trusted_head`]). It is a ratchet: once
//!   output exists it only advances, either when two or more active hosts corroborate a
//!   higher edge (the second-highest advertised edge, so one peer's claim can never make
//!   the others look behind, #560) or to the last piece our cursor has passed. It never
//!   falls back when an edge drops or a peer leaves, so neither lowers the eviction floor.
//!   The highest single claim (`request_head`) is deliberately **not** used.
//!
//! With `lag` pieces (a quarter of the live cushion, see [`lag_pieces`]):
//!
//! - An active upstream is **lagging** when it can serve fewer than `lag` pieces past our
//!   cursor while the corroborated head is at least `lag` pieces past its window end.
//!   [`Freshness::eviction_floor`] is the lowest window end that is not lagging.
//! - A full pool replaces at most one lagging upstream per eviction interval (starting at
//!   [`EVICTION_INTERVAL`]), only after the upstream has been active for
//!   [`MIN_UPSTREAM_TENURE`], only while another upstream that is not lagging, has
//!   unchoked us and has produced output covers the cursor, and only while an untried
//!   candidate exists. Among lagging upstreams, one that chokes us goes first, then one
//!   with nothing in flight. The evicted peer is not dialled again for
//!   [`LAGGING_PEER_COOLDOWN`].
//! - The freed slot is held for a fresh peer for [`SLOT_RESERVATION`]: while the pool is
//!   one slot short, refill admits only candidates at or above
//!   [`Freshness::admission_floor`], which is stricter than the eviction floor, so a peer
//!   admitted there is not lagging on the next turn (hysteresis). A declined candidate is
//!   only held back until the reservation ends. The [`MAX_DECLINES_PER_RESERVATION`]th
//!   candidate behind the floor ends the reservation early and takes the slot.
//! - If the reservation ends without a fresh peer, the declined candidates become
//!   dialable again, refill runs at once, the slot is open to any peer that can resume,
//!   as before, and the eviction interval doubles (up to [`MAX_EVICTION_INTERVAL`]): a
//!   swarm without fresher peers sees a handful of replacements, not a steady churn. A
//!   fresh peer filling the slot resets the interval once it unchokes us; one that keeps
//!   us choked does not. A fresh peer filling some other vacancy leaves the slot held. A
//!   pool that ends with the slot still held logs the same summary line. The interval and the last replacement survive a pool rebuild
//!   ([`RefreshBackoff`], kept in [`Continuity`]).
//!
//! Refill never holds out for more than that one slot. A pool that lost peers for any other
//! reason refills exactly as before, so a sparse swarm keeps every peer that can serve us.
//!
//! All state is a handful of scalars, one `(peer id, admitted at)` list bounded by the
//! active set and one declined-candidate list bounded by
//! [`MAX_DECLINES_PER_RESERVATION`]. The decision is one pass over the active peers at
//! most once per request check interval, only while the pool is full.

use super::*;

/// How long an upstream stays before it may be replaced for lagging. Long enough for a
/// new connection to be unchoked and deliver its first pieces.
pub(super) const MIN_UPSTREAM_TENURE: Duration = Duration::from_secs(20);
/// The shortest time between two replacements in one pool.
pub(super) const EVICTION_INTERVAL: Duration = Duration::from_secs(10);
/// The longest: reached after five reservations in a row found no fresher peer.
pub(super) const MAX_EVICTION_INTERVAL: Duration = Duration::from_secs(320);
/// How long a freed slot waits for a fresh peer before any peer may take it.
pub(super) const SLOT_RESERVATION: Duration = Duration::from_secs(15);
/// An evicted lagging peer is not dialled again for this long. Peers move along the live
/// edge, so it may well be fresh by then.
pub(super) const LAGGING_PEER_COOLDOWN: Duration = Duration::from_secs(30);
/// Candidates behind the admission floor after which a reservation gives up early and
/// the last of them takes the slot: bounds the dials one replacement can cost in a swarm
/// without fresher peers.
pub(super) const MAX_DECLINES_PER_RESERVATION: usize = 16;

/// The lag threshold in pieces: a quarter of the live cushion (`prefetch`, derived from
/// the startup buffer, about 30 s by default), at least 2 and at most 64 pieces.
pub(super) fn lag_pieces(prefetch: u64) -> u64 {
    (prefetch / 4).clamp(2, 64)
}

/// The cursor and corroborated head one decision is made against.
#[derive(Debug, Clone, Copy)]
pub(super) struct Freshness {
    pub(super) next_needed: u64,
    /// [`Continuity::trusted_head`], never the single highest claim.
    pub(super) head: u64,
    pub(super) lag: u64,
}

impl Freshness {
    pub(super) fn of(continuity: &Continuity) -> Self {
        Self {
            next_needed: continuity.reasm.next_needed(),
            head: continuity.trusted_head(),
            lag: lag_pieces(continuity.prefetch),
        }
    }

    /// The lowest window end of an upstream that is not lagging: at least `lag` pieces
    /// past our cursor, or less than `lag` pieces behind the corroborated head.
    pub(super) fn eviction_floor(&self) -> u64 {
        self.next_needed
            .saturating_add(self.lag)
            .min(self.head.saturating_add(1).saturating_sub(self.lag))
    }

    /// The lowest window end a reserved slot admits: twice the cursor lead, or half the
    /// head gap, of [`Self::eviction_floor`], so never below it. Never above the trusted
    /// head either, so a peer at the corroborated edge is always admitted.
    pub(super) fn admission_floor(&self) -> u64 {
        self.next_needed
            .saturating_add(self.lag.saturating_mul(2))
            .min(
                self.head
                    .saturating_add(1)
                    .saturating_sub((self.lag / 2).max(1)),
            )
    }
}

/// What the eviction decision needs from one active upstream.
#[derive(Debug, Clone, Copy)]
pub(super) struct UpstreamView {
    pub(super) id: u64,
    pub(super) min_piece: u64,
    pub(super) max_piece: u64,
    pub(super) in_flight: usize,
    /// The peer has unchoked us.
    pub(super) unchoked: bool,
    /// The peer has contributed to our contiguous output.
    pub(super) produced_output: bool,
}

/// Replacement pacing that outlives one pool: a rebuilt pool keeps the interval and the
/// time of the last replacement, so a stale-pool rebuild does not restart the backoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RefreshBackoff {
    last_eviction: Option<Instant>,
    interval: Duration,
}

impl Default for RefreshBackoff {
    fn default() -> Self {
        Self {
            last_eviction: None,
            interval: EVICTION_INTERVAL,
        }
    }
}

impl RefreshBackoff {
    fn back_off(&mut self) {
        self.interval = self.interval.saturating_mul(2).min(MAX_EVICTION_INTERVAL);
    }
}

/// Why a reservation ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReservationOutcome {
    /// A fresh peer took the slot.
    Filled,
    /// It expired, or used up its decline budget: the slot is open to any peer.
    Unfilled,
    /// The pool ended (rebuild or session end) while the slot was still held.
    PoolEnded,
}

/// How a reservation ended, for one summary log line.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct ReservationEnd {
    /// Candidates declined for being behind the admission floor; dialable again now.
    pub(super) declined: Vec<SocketAddrV4>,
    /// The highest window end among them.
    pub(super) best_declined: Option<u64>,
    pub(super) outcome: ReservationOutcome,
}

#[derive(Debug)]
pub(in crate::live_session) struct UpstreamRefresh {
    /// Upstreams admitted after the pool started, with their admission time. Peers from
    /// the initial selection count from `started`. Pruned against the active set on each
    /// decision and when a peer is admitted.
    admitted: Vec<(u64, Instant)>,
    started: Instant,
    backoff: RefreshBackoff,
    reserved_until: Option<Instant>,
    /// Candidates the current reservation declined, at most
    /// [`MAX_DECLINES_PER_RESERVATION`].
    declined: Vec<SocketAddrV4>,
    best_declined: Option<u64>,
    /// A fresh peer that took a reserved slot but has not unchoked us yet: the interval
    /// resets only once it does.
    probation: Option<u64>,
    next_check: Instant,
    #[cfg(test)]
    pub(super) evictions: usize,
}

impl Default for UpstreamRefresh {
    fn default() -> Self {
        Self::starting(Instant::now())
    }
}

impl UpstreamRefresh {
    pub(super) fn starting(now: Instant) -> Self {
        Self::resuming(now, RefreshBackoff::default())
    }

    /// A new pool's state, keeping the pacing of the pool it replaces.
    pub(in crate::live_session) fn resuming(now: Instant, backoff: RefreshBackoff) -> Self {
        Self {
            admitted: Vec::new(),
            started: now,
            backoff,
            reserved_until: None,
            declined: Vec::new(),
            best_declined: None,
            probation: None,
            next_check: now,
            #[cfg(test)]
            evictions: 0,
        }
    }

    /// The pacing to hand to the next pool. A reservation still open counts as one that
    /// found no fresh peer.
    pub(super) fn backoff(&self) -> RefreshBackoff {
        let mut backoff = self.backoff;
        if self.reserved_until.is_some() {
            backoff.back_off();
        }
        backoff
    }

    #[cfg(test)]
    pub(super) fn interval(&self) -> Duration {
        self.backoff.interval
    }

    fn end_reservation(&mut self, outcome: ReservationOutcome) -> ReservationEnd {
        self.reserved_until = None;
        ReservationEnd {
            declined: std::mem::take(&mut self.declined),
            best_declined: self.best_declined.take(),
            outcome,
        }
    }

    /// End a reservation still open when the pool ends. Call after [`Self::backoff`],
    /// which counts it as one that found no fresh peer.
    pub(super) fn end_with_pool(&mut self) -> Option<ReservationEnd> {
        self.holding()
            .then(|| self.end_reservation(ReservationOutcome::PoolEnded))
    }

    /// Record an admission. `fresh` says whether it filled the reserved last slot with a
    /// window at the admission floor: such a peer ends the reservation, and the interval resets
    /// once it has unchoked us (`unchoked` now, or later through [`Self::note_unchoked`]).
    pub(super) fn note_admitted(
        &mut self,
        id: u64,
        now: Instant,
        fresh: bool,
        unchoked: bool,
        active: impl Fn(u64) -> bool,
    ) -> Option<ReservationEnd> {
        self.admitted.retain(|&(id, _)| active(id));
        self.admitted.push((id, now));
        if !(fresh && self.reserved(now)) {
            return None;
        }
        self.probation = Some(id);
        if unchoked {
            self.note_unchoked(id);
        }
        Some(self.end_reservation(ReservationOutcome::Filled))
    }

    /// A peer unchoked us. If it is the fresh peer that took a reserved slot, the
    /// replacement worked: reset the interval.
    pub(super) fn note_unchoked(&mut self, id: u64) {
        if self.probation == Some(id) {
            self.probation = None;
            self.backoff.interval = EVICTION_INTERVAL;
        }
    }

    /// Whether a reservation is pending, expired or not: a check without reading the clock.
    pub(super) fn holding(&self) -> bool {
        self.reserved_until.is_some()
    }

    /// Whether a freed slot is still held for a fresh peer.
    pub(super) fn reserved(&self, now: Instant) -> bool {
        self.reserved_until.is_some_and(|until| now < until)
    }

    /// When the current reservation ends: a declined candidate is held back until then.
    pub(super) fn reserved_until(&self) -> Option<Instant> {
        self.reserved_until
    }

    /// End a reservation that found no fresh peer, and wait longer before the next one.
    pub(super) fn expire(&mut self, now: Instant) -> Option<ReservationEnd> {
        if !self.reserved_until.is_some_and(|until| now >= until) {
            return None;
        }
        self.backoff.back_off();
        Some(self.end_reservation(ReservationOutcome::Unfilled))
    }

    /// A candidate behind the admission floor was declined for the reserved slot. The
    /// [`MAX_DECLINES_PER_RESERVATION`]th ends the reservation early, as if it expired,
    /// and the caller admits that candidate as usual.
    pub(super) fn note_declined(
        &mut self,
        addr: SocketAddrV4,
        max_piece: u64,
    ) -> Option<ReservationEnd> {
        if !self.holding() {
            return None;
        }
        if !self.declined.contains(&addr) {
            self.declined.push(addr);
        }
        self.best_declined = self.best_declined.max(Some(max_piece));
        if self.declined.len() < MAX_DECLINES_PER_RESERVATION {
            return None;
        }
        self.backoff.back_off();
        Some(self.end_reservation(ReservationOutcome::Unfilled))
    }

    /// Whether this turn may evaluate a replacement: the scan runs at most once per
    /// `check`, and not before the eviction interval has passed since the last one.
    pub(super) fn due(&mut self, now: Instant, check: Duration) -> bool {
        if now < self.next_check {
            return false;
        }
        self.next_check = now + check;
        self.backoff
            .last_eviction
            .is_none_or(|last| now.saturating_duration_since(last) >= self.backoff.interval)
    }

    fn tenure_start(&self, id: u64) -> Instant {
        self.admitted
            .iter()
            .find(|&&(admitted, _)| admitted == id)
            .map_or(self.started, |&(_, at)| at)
    }

    /// The lagging upstream to replace, if any, among those past their minimum tenure:
    /// one that chokes us first, then one with nothing in flight, then the oldest window
    /// end, the fewest requests in flight and the lowest id. Only while another upstream
    /// that is not lagging, has unchoked us and has produced output covers the cursor, so
    /// replacement never removes our only working source of the next needed piece, and a
    /// window nobody has delivered from cannot make the others look behind.
    pub(super) fn lagging_victim(
        &mut self,
        now: Instant,
        freshness: Freshness,
        peers: &[UpstreamView],
    ) -> Option<u64> {
        self.admitted
            .retain(|&(id, _)| peers.iter().any(|peer| peer.id == id));
        let floor = freshness.eviction_floor();
        let victim = peers
            .iter()
            .filter(|peer| peer.max_piece < floor)
            .filter(|peer| {
                now.saturating_duration_since(self.tenure_start(peer.id)) >= MIN_UPSTREAM_TENURE
            })
            .min_by_key(|peer| {
                (
                    peer.unchoked,
                    peer.in_flight > 0,
                    peer.max_piece,
                    peer.in_flight,
                    peer.id,
                )
            })?;
        peers
            .iter()
            .any(|peer| {
                peer.id != victim.id
                    && peer.unchoked
                    && peer.produced_output
                    && peer.max_piece >= floor
                    && peer.max_piece >= freshness.next_needed
                    && peer.min_piece <= freshness.next_needed
            })
            .then_some(victim.id)
    }

    pub(super) fn record_eviction(&mut self, now: Instant) {
        self.backoff.last_eviction = Some(now);
        self.reserved_until = Some(now + SLOT_RESERVATION);
        self.declined.clear();
        self.best_declined = None;
        self.probation = None;
        #[cfg(test)]
        {
            self.evictions += 1;
        }
    }

    /// Whether refill holds out for a fresh peer now: only for the last slot of the pool,
    /// and only while the slot an eviction freed is reserved.
    pub(super) fn gate_applies(&self, now: Instant, active: usize, max_active: usize) -> bool {
        self.reserved(now) && active.saturating_add(1) >= max_active
    }
}
