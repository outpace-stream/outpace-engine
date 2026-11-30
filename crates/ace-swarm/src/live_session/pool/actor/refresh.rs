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
//! - the corroborated live head ([`Continuity::trusted_head`]), believed no further than
//!   the highest piece we actually received ([`within_received`], the bound a single
//!   host's claim gets, with no horizon, #606). Two colluding hosts that deliver real
//!   pieces but advertise inflated edges can corroborate a far head, but pieces past the
//!   real edge do not exist, so they cannot make an upstream at the real edge look
//!   lagging. The corroborated head is a ratchet: once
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
//!   candidate behind the floor, or any later one, whose window ends at least where the
//!   evicted upstream's did ends the reservation early and takes the slot; one further
//!   behind than the evicted upstream is still declined (#606).
//! - If the reservation ends without a fresh peer, the declined candidates become
//!   dialable again, refill runs at once, the slot is open to any peer that can resume,
//!   as before, and the eviction interval doubles (up to [`MAX_EVICTION_INTERVAL`]): a
//!   swarm without fresher peers sees a handful of replacements, not a steady churn.
//!   When [`NOTHING_FRESHER_STREAK`] reservations in a row end unfilled and every
//!   candidate either declined was itself lagging when declined, the interval is stretched past the cap
//!   to [`STRETCHED_EVICTION_INTERVALS`] (640 s, then 960 s): the swarm has shown it has
//!   nothing fresher to offer (#606). A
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
//!
//! The reserved-slot decisions refill makes ([`UpstreamRefresh::gate_applies`],
//! [`UpstreamRefresh::screen`], [`UpstreamRefresh::note_admitted`],
//! [`UpstreamRefresh::expire`]) are the ones the synthetic swarm in `refresh_tests.rs`
//! drives, so the simulation and the actor cannot drift apart.

use super::*;
use crate::live_session::continuity::within_received;

/// How long an upstream stays before it may be replaced for lagging. Long enough for a
/// new connection to be unchoked and deliver its first pieces.
pub(super) const MIN_UPSTREAM_TENURE: Duration = Duration::from_secs(20);
/// The shortest time between two replacements in one pool.
pub(super) const EVICTION_INTERVAL: Duration = Duration::from_secs(10);
/// The longest doubling reaches: after five reservations in a row found no fresher peer.
/// Only [`STRETCHED_EVICTION_INTERVALS`] go further.
pub(super) const MAX_EVICTION_INTERVAL: Duration = Duration::from_secs(320);
/// The replacement interval once [`NOTHING_FRESHER_STREAK`] reservations in a row found
/// only lagging candidates: the first value, then the second for every further one, until
/// a fresh peer that takes a reserved slot unchokes us (#606).
pub(super) const STRETCHED_EVICTION_INTERVALS: [Duration; 2] =
    [Duration::from_secs(640), Duration::from_secs(960)];
/// Unfilled reservations in a row, each of which declined only candidates that were
/// themselves lagging when declined, after which the interval is stretched.
pub(super) const NOTHING_FRESHER_STREAK: u8 = 2;
/// How long a freed slot waits for a fresh peer before any peer may take it.
pub(super) const SLOT_RESERVATION: Duration = Duration::from_secs(15);
/// An evicted lagging peer is not dialled again for this long. Peers move along the live
/// edge, so it may well be fresh by then.
pub(super) const LAGGING_PEER_COOLDOWN: Duration = Duration::from_secs(30);
/// Candidates behind the admission floor after which a reservation gives up early: the
/// next one at least as fresh as the evicted upstream takes the slot. Bounds the dials
/// one replacement can cost in a swarm without fresher peers.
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
        Self::new(
            continuity.reasm.next_needed(),
            continuity.trusted_head(),
            continuity.received_edge(),
            continuity.prefetch,
        )
    }

    /// The trusted head is believed no further than the highest received piece: a window
    /// ending within `lag` pieces of that piece is never lagging and a peer at it is
    /// always admitted, so hosts that corroborate an inflated head cannot get honest
    /// upstreams at the real edge evicted (#606). Requests already run up to each window's
    /// end, so in a working pool the highest received piece is close to the real edge.
    /// Never behind the piece before our cursor, as the trusted head itself.
    pub(super) fn new(
        next_needed: u64,
        trusted_head: u64,
        received_edge: u64,
        prefetch: u64,
    ) -> Self {
        let lag = lag_pieces(prefetch);
        Self {
            next_needed,
            head: within_received(trusted_head, received_edge, 0)
                .max(next_needed.saturating_sub(1)),
            lag,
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
    /// Unfilled reservations in a row that declined only candidates that were themselves
    /// lagging when declined.
    nothing_fresher: u8,
}

impl Default for RefreshBackoff {
    fn default() -> Self {
        Self {
            last_eviction: None,
            interval: EVICTION_INTERVAL,
            nothing_fresher: 0,
        }
    }
}

impl RefreshBackoff {
    /// A reservation found no fresh peer: double the interval up to the cap. `lagging`
    /// says whether every candidate it declined was itself lagging (`None`: it
    /// declined nobody, or the pool ended). After [`NOTHING_FRESHER_STREAK`] such
    /// reservations in a row the interval is stretched past the cap. It never shrinks
    /// here; only a fresh peer that unchokes us resets it.
    fn back_off(&mut self, lagging: Option<bool>) {
        match lagging {
            Some(true) => self.nothing_fresher = self.nothing_fresher.saturating_add(1),
            Some(false) => self.nothing_fresher = 0,
            None => (),
        }
        let doubled = self.interval.saturating_mul(2).min(MAX_EVICTION_INTERVAL);
        let stretched = match self.nothing_fresher.checked_sub(NOTHING_FRESHER_STREAK) {
            None => Duration::ZERO,
            Some(0) => STRETCHED_EVICTION_INTERVALS[0],
            Some(_) => STRETCHED_EVICTION_INTERVALS[1],
        };
        self.interval = self.interval.max(doubled).max(stretched);
    }

    fn reset(&mut self) {
        self.interval = EVICTION_INTERVAL;
        self.nothing_fresher = 0;
    }
}

/// What refill does with a dialled candidate while a reserved slot is held for a fresh
/// peer ([`UpstreamRefresh::screen`]).
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Screening {
    /// Admit it as usual.
    Admit,
    /// Behind the admission floor: hold it back until the reservation ends.
    Decline { until: Instant },
    /// The decline budget is used up and this candidate is at least as fresh as the
    /// evicted upstream: the reservation ended without a fresh peer, and the candidate
    /// is admitted as usual.
    Opened(ReservationEnd),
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
    /// Some candidate this reservation declined was not lagging when it was declined: at
    /// or past the eviction floor of that moment. Judged then, not when the reservation
    /// ends, because the floor moves with the cursor while a stale window end does not.
    declined_fresher: bool,
    /// The window end of the upstream the current reservation replaced. Once the decline
    /// budget is used up, a candidate behind it is still declined.
    victim_max: u64,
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
            declined_fresher: false,
            victim_max: 0,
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
            backoff.back_off(None);
        }
        backoff
    }

    #[cfg(test)]
    pub(super) fn interval(&self) -> Duration {
        self.backoff.interval
    }

    fn end_reservation(&mut self, outcome: ReservationOutcome) -> ReservationEnd {
        self.reserved_until = None;
        self.declined_fresher = false;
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

    /// Record an admission. `gate` is the freshness the reserved last slot was held to
    /// when this peer took it (`None` when it filled an ordinary vacancy): a window at its
    /// admission floor ends the reservation, and the interval resets once it has unchoked
    /// us (`unchoked` now, or later through [`Self::note_unchoked`]).
    pub(super) fn note_admitted(
        &mut self,
        id: u64,
        now: Instant,
        gate: Option<Freshness>,
        max_piece: u64,
        unchoked: bool,
        active: impl Fn(u64) -> bool,
    ) -> Option<ReservationEnd> {
        self.admitted.retain(|&(id, _)| active(id));
        self.admitted.push((id, now));
        let fresh = gate.is_some_and(|freshness| max_piece >= freshness.admission_floor());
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
            self.backoff.reset();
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
        Some(self.give_up())
    }

    /// Whether every candidate it declined was itself lagging when declined (`None`: it
    /// declined nobody) decides whether this reservation extends the stretch streak.
    fn give_up(&mut self) -> ReservationEnd {
        let lagging = self.best_declined.map(|_| !self.declined_fresher);
        self.backoff.back_off(lagging);
        self.end_reservation(ReservationOutcome::Unfilled)
    }

    /// Whether the reserved slot takes a dialled outbound candidate at `max_piece`, while
    /// the gate applies ([`Self::gate_applies`]). The one decision refill makes for a
    /// reserved slot at dial receipt.
    ///
    /// A candidate behind the admission floor is declined until the reservation ends.
    /// From the [`MAX_DECLINES_PER_RESERVATION`]th such candidate on, one whose window ends
    /// at least where the evicted upstream's did ends the reservation, as if it expired,
    /// and is admitted. One further behind is still declined, so the slot never goes to a peer
    /// worse than the one it replaced; the reservation's expiry still opens it.
    pub(super) fn screen(
        &mut self,
        freshness: Freshness,
        addr: SocketAddrV4,
        max_piece: u64,
    ) -> Screening {
        let Some(until) = self.reserved_until else {
            return Screening::Admit;
        };
        if max_piece >= freshness.admission_floor() {
            return Screening::Admit;
        }
        if self.declined.len() < MAX_DECLINES_PER_RESERVATION && !self.declined.contains(&addr) {
            self.declined.push(addr);
        }
        self.best_declined = self.best_declined.max(Some(max_piece));
        self.declined_fresher |= max_piece >= freshness.eviction_floor();
        if self.declined.len() < MAX_DECLINES_PER_RESERVATION || max_piece < self.victim_max {
            return Screening::Decline { until };
        }
        Screening::Opened(self.give_up())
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

    /// A lagging upstream whose window ended at `victim_max` was evicted: hold its slot.
    pub(super) fn record_eviction(&mut self, now: Instant, victim_max: u64) {
        self.backoff.last_eviction = Some(now);
        self.reserved_until = Some(now + SLOT_RESERVATION);
        self.declined.clear();
        self.best_declined = None;
        self.declined_fresher = false;
        self.victim_max = victim_max;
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
