//! Corrects where a cold start begins when the advertised bitrate is wrong (#959).
//!
//! The first start comes from the advertised bitrate. Before any media is sent on, the signed
//! pieces that have arrived show the real bitrate, and the start moves to where the wanted media
//! time begins. Output waits for that, up to [`MEASURE_WAIT`], which costs a viewer nothing while
//! the startup buffer would still be collecting. After the first byte the start is final.
//!
//! Only pieces that carry a valid signature of the broadcaster are measured, and the result only
//! chooses among pieces that connected peers offer, so a peer cannot move the start elsewhere.
use super::*;
use media::pace::{total, BlockPace, Pace};

/// Longest wait for more evidence, from when the first piece could have been sent on.
const MEASURE_WAIT: Duration = Duration::from_millis(500);
/// Longest wait for the first of the earlier pieces after moving back. Past it, playback starts
/// with what had arrived before.
const REWIND_WAIT: Duration = Duration::from_secs(2);
/// Longest time the first requests stay limited while nothing has been measured.
const PROBE_WAIT: Duration = Duration::from_secs(2);
/// Requested ahead of the cursor from each peer while the start may still move. It keeps a peer
/// busy until the next decision. A request cannot be taken back, so on a slow link anything
/// asked for in vain delays the pieces the new start needs.
const PROBE_BYTES: u64 = 512 << 10;
/// Media that must roughly agree with the advertised bitrate to request without that limit. It
/// decides nothing else, and the limit keeps a new connection from getting up to speed.
const PROBE_EVIDENCE: Duration = Duration::from_millis(500);
/// Media that must agree with the advertised bitrate to accept its start without waiting. Less
/// says too little: one large picture can fill a short piece.
const ACCEPT_EVIDENCE: Duration = Duration::from_secs(1);
/// Media that must disagree with it to move the start by an estimate.
const MOVE_EVIDENCE: Duration = Duration::from_secs(2);
/// MPEG-TS has a PCR at least every 100 ms, so this much media without one has no usable clock.
const CLOCKLESS_BYTES: u64 = 1 << 20;
/// Moves of one start: one by the estimated rate, and one by what the pieces then hold.
const MAX_MOVES: u8 = 2;
/// Pieces beyond the wanted media time: the newest one may be incomplete, and the live edge
/// moves while the pool starts.
const MARGIN_PIECES: u64 = 2;

/// The media a cold start should have behind the live edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartTarget {
    pub duration: Duration,
    /// The most pieces the start may lie behind the live edge, whatever the bitrate.
    pub max_pieces: u64,
}

pub(super) struct StartPlacement {
    target: StartTarget,
    payload: u64,
    advertised: Option<u64>,
    /// The distance the advertised bitrate gave, and the piece it led to.
    advertised_depth: u64,
    first_start: u64,
    /// The clock of each piece held since the session began, at most the reassembly window.
    blocks: BTreeMap<u64, BlockPace>,
    clock_pid: Option<u16>,
    pace: Pace,
    measured_bytes: u64,
    /// Cursor, live edge and evidence of the last decision, which only these can change.
    judged: Option<(u64, u64, usize, bool)>,
    moves: u8,
    /// Nothing is left to measure or to move.
    settled: bool,
    probing_since: Option<Instant>,
    /// When the piece at the cursor was first held back.
    held_since: Option<Instant>,
    /// The start before the last move back, and when to return to it.
    rewound: Option<(u64, Instant)>,
}

#[derive(Debug, PartialEq, Eq)]
enum Correction {
    Back,
    Forward,
}

/// How a start `depth` pieces behind live must move to be `want` pieces behind, by the rate of
/// the first pieces alone. The bitrate of a stream varies, so only a large error counts; a
/// smaller shortage shows once the pieces up to the live edge are held. Moving closer gives up
/// cushion, so it takes a larger error, or `long` evidence.
fn correction(depth: u64, want: u64, long: bool) -> Option<Correction> {
    if want
        >= depth
            .saturating_mul(2)
            .max(depth.saturating_add(MARGIN_PIECES + 1))
    {
        Some(Correction::Back)
    } else if depth >= want.saturating_mul(3) || (long && depth > want.saturating_add(want / 2 + 1))
    {
        Some(Correction::Forward)
    } else {
        None
    }
}

impl StartPlacement {
    fn new(target: StartTarget, info: &StreamInfo, depth: u64, start: u64) -> Self {
        Self {
            target,
            payload: info.piece_length.saturating_sub(info.sig_len as u64).max(1),
            advertised: info.metadata.bitrate,
            advertised_depth: depth,
            first_start: start,
            blocks: BTreeMap::new(),
            clock_pid: None,
            pace: Pace::default(),
            measured_bytes: 0,
            judged: None,
            moves: 0,
            settled: false,
            probing_since: None,
            held_since: None,
            rewound: None,
        }
    }

    /// Pieces that hold `media` at `bytes_per_second`.
    fn pieces_for(&self, media: Duration, bytes_per_second: u64) -> u64 {
        let bytes = media
            .as_millis()
            .saturating_mul(u128::from(bytes_per_second));
        let pieces = bytes.div_ceil(u128::from(self.payload) * 1_000);
        u64::try_from(pieces).unwrap_or(u64::MAX)
    }

    /// Media held without a gap from `next`, and the first piece missing after it.
    fn held_from(&self, next: u64) -> (Pace, u64) {
        let mut front = next;
        let run = self.blocks.range(next..).take_while(|(&piece, _)| {
            let follows = piece == front;
            front += u64::from(follows);
            follows
        });
        (total(run.map(|(&piece, block)| (piece, block))), front)
    }

    /// Pieces the start should lie behind live by the rate measured so far.
    fn wanted(&self) -> Option<u64> {
        let rate = self.pace.bytes_per_second()?;
        Some(
            self.pieces_for(self.target.duration, rate)
                .saturating_add(MARGIN_PIECES)
                .min(self.target.max_pieces),
        )
    }

    /// Whether the first media says that a start `depth` pieces behind live will not move by an
    /// estimate. It may still move by a few pieces once all of them are held.
    fn looks_right(&self, depth: u64) -> bool {
        self.covers(PROBE_EVIDENCE)
            && self
                .wanted()
                .is_some_and(|want| correction(depth, want, false).is_none())
    }

    /// Whether the evidence covers `media`, or half the target if that is shorter.
    fn covers(&self, media: Duration) -> bool {
        self.pace.duration() >= media.min(self.target.duration / 2)
    }
}

impl Continuity {
    /// Let signed pieces correct the start. Without a signature to check, or after the first
    /// byte, the start stays where the advertised bitrate put it.
    pub(super) fn measure_start_position(&mut self, target: StartTarget, info: &StreamInfo) {
        if self.emitted == 0 && !target.duration.is_zero() && self.reasm.verifies_source() {
            self.start_position = Some(Box::new(StartPlacement::new(
                target,
                info,
                self.prefetch,
                self.reasm.next_needed(),
            )));
        }
    }

    /// A piece completed and its signature is valid: read its media clock.
    pub(super) fn measure_start_piece(&mut self, piece: u64) {
        let Some(start) = &mut self.start_position else {
            return;
        };
        if start.settled {
            return;
        }
        if let Some(media) = self.reasm.ready_piece(piece) {
            let block = BlockPace::measure(media, start.clock_pid);
            start.clock_pid = start.clock_pid.or(block.pid());
            start.measured_bytes += media.len() as u64;
            start.blocks.insert(piece, block);
            start.pace = total(start.blocks.iter().map(|(&piece, block)| (piece, block)));
        }
    }

    /// Whether output waits for the start position.
    pub(super) fn start_position_pending(&self) -> bool {
        self.start_position.is_some()
    }

    /// When [`Self::place_start`] has to run even if nothing else happens.
    pub(super) fn start_position_deadline(&self) -> Option<Instant> {
        let start = self.start_position.as_ref()?;
        if self.playback_hold() {
            return None;
        }
        let own = match start.rewound {
            Some((_, until)) => until,
            None if start.settled => return None,
            None => start.held_since? + MEASURE_WAIT,
        };
        Some(
            self.startup_deadline
                .map_or(own, |startup| startup.max(own)),
        )
    }

    /// The highest piece to request now. Until the first pieces are measured, and until the
    /// first earlier piece arrives after moving back, only as many as keep every peer busy.
    pub(super) fn start_request_head(&mut self, now: Instant) -> u64 {
        let head = self.request_head();
        let next = self.reasm.next_needed();
        let Some(start) = &mut self.start_position else {
            return head;
        };
        let peers = self.active_peers.unchoked_count() as u64;
        if peers == 0 {
            return head;
        }
        let since = *start.probing_since.get_or_insert(now);
        let probing = !start.settled
            && start.moves == 0
            && now.saturating_duration_since(since) < PROBE_WAIT
            && !start.covers(MOVE_EVIDENCE)
            && !start.looks_right(self.head.saturating_sub(next));
        if !probing && start.rewound.is_none() {
            return head;
        }
        let pieces = (PROBE_BYTES / start.payload).max(1);
        let (_, front) = start.held_from(next);
        head.min(front.saturating_add(pieces.saturating_mul(peers)))
    }

    /// Move the start if the pieces measured so far show that it is wrong, and let output begin
    /// once the start is final. Returns whether the start moved, so pieces must be requested.
    pub(super) fn place_start(&mut self, now: Instant) -> bool {
        // A piece being stored pins the cursor; this runs again when it is done.
        if self.start_position.is_none() || self.playback_hold() {
            return false;
        }
        let mut start = self.start_position.take().expect("checked above");
        let next = self.reasm.next_needed();
        let held = self.reasm.ready_piece(next).is_some();
        if let Some((before, until)) = start.rewound {
            if !held && now < until {
                self.start_position = Some(start);
                return false;
            }
            start.rewound = None;
            if !held {
                self.return_to_start(&mut start, before, now);
                self.finish_start(*start);
                return true;
            }
        }
        if held {
            start.held_since.get_or_insert(now);
        }
        let moved = !start.settled && self.correct_start(&mut start, now);
        // While a lone window waits for other evidence of the live edge, output waits anyway.
        // Keep the distance to an edge that may still jump.
        if !start.settled || self.startup_deadline.is_some() || start.rewound.is_some() {
            self.start_position = Some(start);
        } else {
            self.finish_start(*start);
        }
        moved
    }

    fn correct_start(&mut self, start: &mut StartPlacement, now: Instant) -> bool {
        let next = self.reasm.next_needed();
        let expired = start
            .held_since
            .is_some_and(|held| now.saturating_duration_since(held) >= MEASURE_WAIT)
            && self.startup_deadline.is_none();
        let judged = Some((next, self.head, start.blocks.len(), expired));
        if start.judged == judged {
            return false;
        }
        start.judged = judged;
        start.settled = expired;
        let Some(rate) = start.pace.bytes_per_second() else {
            start.settled |= start.measured_bytes >= CLOCKLESS_BYTES;
            return false;
        };
        let depth = self.head.saturating_sub(next);
        let (held, front) = start.held_from(next);
        let media = held.duration();
        if media >= start.target.duration {
            start.settled = true;
            return false;
        }
        // The newest piece may not have reached the peers yet.
        let want = if front >= self.head {
            // All there is from here to live is held, and it is this much short.
            start.settled = true;
            let rate = held.bytes_per_second().unwrap_or(rate);
            depth
                .saturating_add(start.pieces_for(start.target.duration - media, rate))
                .saturating_add(1)
        } else if start.covers(ACCEPT_EVIDENCE) {
            start.wanted().unwrap_or(depth)
        } else {
            return false;
        }
        .min(start.target.max_pieces);
        let correction = if start.settled && front >= self.head {
            (want > depth).then_some(Correction::Back)
        } else if start.moves == 0 {
            start.settled |= depth.abs_diff(want) <= (depth / 10).max(1);
            correction(depth, want, start.covers(start.target.duration))
                .filter(|_| start.covers(MOVE_EVIDENCE))
        } else {
            None
        };
        let Some(correction) = correction.filter(|_| start.moves < MAX_MOVES) else {
            return false;
        };
        match correction {
            Correction::Forward => {
                // Also keeps this distance if the live edge jumps before the first byte.
                self.prefetch = want;
                self.skip_far_behind_live(self.output_clock.now(now));
            }
            Correction::Back => {
                let oldest = self.active_peers.lowest_covered_piece().unwrap_or(next);
                let target = self.head.saturating_sub(want).max(oldest);
                if target >= next {
                    // The peers hold no earlier piece.
                    start.settled = true;
                    return false;
                }
                self.prefetch = self.prefetch.max(want);
                self.reasm.rewind_to(target);
                self.request_floor.store(target, Ordering::Relaxed);
                self.next_needed_since = self.output_clock.now(now);
                self.invalidate_stats();
                start.rewound = Some((next, now + REWIND_WAIT));
            }
        }
        start.moves += 1;
        start.held_since = None;
        true
    }

    /// The earlier pieces did not come: start with the oldest ones that lead up to `before`.
    fn return_to_start(&mut self, start: &mut StartPlacement, before: u64, now: Instant) {
        let mut piece = before;
        while piece > self.reasm.next_needed() && self.reasm.ready_piece(piece - 1).is_some() {
            piece -= 1;
        }
        self.prefetch = self.head.saturating_sub(piece);
        self.skip_far_behind_live(self.output_clock.now(now));
        self.prefetch = start.advertised_depth;
    }

    /// Stop measuring and let output begin. A pool that ends calls this for a start whose media
    /// is ready, so that it is not held any longer.
    pub(super) fn settle_start(&mut self) {
        if let Some(start) = self.start_position.take() {
            self.finish_start(*start);
        }
    }

    fn finish_start(&mut self, start: StartPlacement) {
        let pace = start.pace;
        crate::alog!(
            "[ace] live start position: advertised={:?} B/s measured={:?} B/s over {} ms; start {} -> {} ({} pieces behind head, {} move(s))",
            start.advertised,
            pace.bytes_per_second(),
            pace.duration().as_millis(),
            start.first_start,
            self.reasm.next_needed(),
            self.head.saturating_sub(self.reasm.next_needed()),
            start.moves,
        );
        // Later, falling this far behind live skips forward. A start closer to live must not
        // make that happen sooner than the advertised bitrate would.
        self.prefetch = self.prefetch.max(start.advertised_depth);
    }
}

#[cfg(test)]
mod tests;
