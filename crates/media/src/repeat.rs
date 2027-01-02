//! Leaves out stretches of a live stream that its emitter sent before (#826).
//!
//! Some emitters, after their own source stalls, send the last seconds of the stream again
//! as a byte copy and then go on from the byte where they had stopped. The copy travels in
//! new, correctly signed pieces, so only the media shows that it is old.
//!
//! [`RepeatFilter`] reads aligned packets between [`TsResync`](crate::mpegts::TsResync) and
//! the keyframe gate. A repeat starts where the video decode clock goes back to a frame
//! already sent *and* that whole frame is identical: an encoder that restarts its clock
//! also reaches old timestamps, with new pictures. The copy is dropped one verified frame at
//! a time until the packets that preceded the cut come by again, and the stream goes on
//! where the copy gets past them. Whatever cannot be shown to be a copy passes through.
//!
//! An emitter may also restart its clock and send the same media with new timestamps (#853),
//! so frames are compared without theirs. When the clock jumps to a frame whose media was sent
//! exactly once lately, what is remembered moves to the new clock and the copy is followed as
//! above. The first program clock reference after it is marked as a discontinuity.
//!
//! A copy may also be packetized again (#967), so what identifies a frame is its video, not how
//! that is split into packets or continued in PES packets without a timestamp of their own.
//! Without the same packets, one frame is not proof enough: an encoder that starts again with a
//! blank or still picture sends the same frames too. So several in a row must be the ones that
//! were sent in a row, with the same time between them, and hold enough media without padding, of
//! which no frame counts for much. The first must have been sent once lately, and not in the
//! first ten seconds after its clock started, because an encoder may open with the same slate
//! every time. The copy is then followed by its frames, and the one that was cut by the bytes
//! sent of it. Where the stream goes on within a packet, the bytes before that place become
//! stuffing, and the continuity counters of the video go on from there.
//!
//! What cannot be told from a copy is a source that plays files and starts the clock with each
//! one: an ident shown again after an advert can be left out, whatever its packets. So can a
//! still picture that takes many bytes in every frame. With other packets, both are kept if the
//! filter saw the clock start and the second showing begins with something from the ten seconds
//! after that.
//!
//! Not found are copies that are encoded again, whose elementary stream was changed (parameter
//! sets or delimiters added or removed), that group several frames with different times in one
//! PES packet differently, or whose time steps were rounded differently. With other packets,
//! neither are copies of fewer than eight frames, copies that begin in the ten seconds after a
//! clock start that was seen, copies of which the original was damaged within the frames that
//! would prove them (about the first eight), and often video at about 300 kbit/s or less. Audio
//! is not compared by its content: around the end of a copy that was packetized again, as much of
//! it may repeat or be missing as the two differ in how they interleave it with the video, and
//! its continuity counters jump.
//!
//! Nothing is held back while the clock advances. One frame is held while a copy is being
//! checked, or up to twelve if its packets differ, and the packets around a loss until the next
//! video frame starts, because emitters cut inside a packet and that is how a repeat usually
//! begins.

use crate::mpegts::{ts_payload_offset, ts_pid, TsResyncBoundary, TsResyncOutput, TS_PACKET_LEN};
use std::collections::VecDeque;
use std::num::NonZeroU32;
use std::ops::Range;
use std::time::{Duration, Instant};

#[cfg(test)]
mod repacketized_tests;
#[cfg(test)]
pub(crate) mod tests;

/// Frames remembered: 68 s at 60 fps, about 64 KiB.
const MAX_FRAMES: usize = 4096;
/// A clock that goes back further has restarted. Recorded repeats went back up to 54 s.
const MAX_BACK: i64 = 60 * 90_000;
/// After a copy that never reached the cut, a first new frame within this distance follows
/// on from what was shown.
const MAX_STEP: i64 = 90_000;
/// Repeats arrive in a burst. A stream still repeating after this long is a loop, and
/// showing it is better than showing nothing.
const MAX_SKIPPING: Duration = Duration::from_secs(30);
/// Most data held back while one frame is checked.
const MAX_HELD: usize = 8 << 20;
/// Longest wait for the next video frame, so audio without video still gets out. Shorter when
/// the upstreams count as stale sooner.
const MAX_HOLD: Duration = Duration::from_secs(5);
/// Elementary-stream packets remembered to find the cut in the copy, 8 KiB of hashes. More
/// than most frames have: what slips out before a repeat is noticed is the rest of one frame.
const SENT: usize = 1024;
/// Packets in a row that identify a place among them.
const MATCH: usize = 8;
/// What proves a copy with other packets: this much media in frames that match one after the
/// other, of which each counts up to [`PROOF_FRAME`]. So it takes at least eight frames, and
/// neither the keyframe of a still picture nor a few blank frames are enough. Most encoders
/// that start with a still picture make up to 11 KB in [`PROOF_FRAMES`] by this count; two
/// recordings have at least 19 KB from any frame on.
const PROOF: usize = 16 << 10;
const PROOF_FRAME: usize = 2 << 10;
/// Most frames held for it, half a second of most streams.
const PROOF_FRAMES: usize = 12;
/// An encoder that starts again can send the same pictures as at its last start for as long as
/// an opening slate or ident lasts, usually a few seconds. No proof begins in that time.
const LEAD_IN: i64 = 10 * 90_000;
/// Media that repeats after this many bytes is padding: filler is one byte over and over, and
/// other padding has a period of three.
const PADDING_PERIOD: usize = 24;
const CLOCK_BITS: u32 = 33;
const CLOCK_MASK: u64 = (1 << CLOCK_BITS) - 1;

/// A repeat that was left out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SkippedRepeat {
    /// Video frames verified and dropped.
    pub frames: u32,
    /// How far back the repeat started.
    pub duration: Duration,
}

/// Result of one [`RepeatFilter::push`].
#[derive(Debug, Default)]
pub struct RepeatOutput {
    pub bytes: Vec<u8>,
    /// The ranges `bytes` was taken from, in the previously held tail followed by this input.
    pub selected: Vec<Range<usize>>,
    /// Prefix decided in that combined input; the rest stays held.
    pub consumed: usize,
    /// Points in `bytes` that do not follow on from the data before them. Zero discarded
    /// bytes marks a join made here rather than a loss reported by the caller.
    pub boundaries: Vec<TsResyncBoundary>,
    /// Repeats that ended in this push.
    pub skipped: Vec<SkippedRepeat>,
    /// Where `bytes` goes on exactly from what was forwarded before the last
    /// [`reset`](RepeatFilter::reset), because the copy led back there.
    pub rejoined: Option<usize>,
    /// Offsets in `bytes` of packets that got the discontinuity indicator, because their clock
    /// reference is the first one after a copy on a restarted clock.
    pub marked: Vec<usize>,
    /// Packets in `bytes` whose first part had been sent before and is now stuffing, by offset
    /// and the length of that part with the packet header.
    pub trimmed: Vec<(usize, usize)>,
    /// From each offset in `bytes` on, what was added to the continuity counters of the video.
    pub renumbered: Vec<(usize, u8)>,
}

impl RepeatOutput {
    /// Accept undecided input up to `end`, with the losses recorded inside it.
    fn keep_to(&mut self, end: usize, losses: &mut Vec<(usize, usize)>) {
        for (at, discarded) in losses.drain(..) {
            self.take(at);
            self.mark(discarded);
        }
        self.take(end);
    }

    fn take(&mut self, end: usize) {
        if end <= self.consumed {
            return;
        }
        match self.selected.last_mut() {
            Some(last) if last.end == self.consumed => last.end = end,
            _ => self.selected.push(self.consumed..end),
        }
        self.consumed = end;
    }

    fn drop_to(&mut self, end: usize, losses: &mut Vec<(usize, usize)>) {
        losses.clear();
        self.consumed = self.consumed.max(end);
    }

    fn len(&self) -> usize {
        self.selected.iter().map(Range::len).sum()
    }

    fn mark(&mut self, discarded_bytes: usize) {
        let output_offset = self.len();
        match self.boundaries.last_mut() {
            Some(last) if last.output_offset == output_offset => {
                last.discarded_bytes += discarded_bytes;
            }
            _ => self.boundaries.push(TsResyncBoundary {
                output_offset,
                discarded_bytes,
            }),
        }
    }
}

struct Frame {
    dts: u64,
    /// `None` when a loss damaged it, so nothing can be compared with it.
    print: Option<Print>,
}

/// What identifies a frame.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Print {
    media: u64,
    /// How `media` was split into packets.
    shape: NonZeroU32,
}

/// Frames in a row that were sent before in other packets.
struct Candidate {
    frames: Vec<Frame>,
    /// Index of the frame that the first one is a copy of.
    sent: usize,
    proof: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Expect {
    /// Forwarded as it arrives.
    New,
    /// Held: a copy if the whole frame has this print.
    Copy(Print),
    /// Held with the [`Candidate`] before it: a copy if it is the frame that followed.
    Confirm,
    /// Held: the clock jumped here, and only the media can tell whether it was sent before.
    Restart,
    /// Held: part of a copy, but what was sent before is damaged and cannot be compared.
    Damaged,
    /// Held: the frame that was cut. Only the copy has all of it.
    Cut,
}

struct Current {
    dts: u64,
    media: Media,
    shape: u32,
    /// Continuity counter of the last packet.
    counter: u8,
    damaged: bool,
    expect: Expect,
}

impl Current {
    fn shown(&self) -> Option<Shown> {
        (!self.damaged).then(|| Shown {
            len: self.media.len,
            hash: self.media.hash(),
            counter: self.counter,
        })
    }
}

/// How much was sent of the frame that was cut.
#[derive(Clone, Copy)]
struct Shown {
    len: usize,
    hash: u64,
    /// Continuity counter of its last packet.
    counter: u8,
}

/// Where a copy with other packets gets past what was sent of the frame that was cut.
struct Resume {
    /// Offset of the packet with the last byte that was sent.
    packet: usize,
    /// How much of that packet was sent, with its header.
    sent: usize,
    /// Offset of the next packet to forward.
    next: usize,
    /// Continuity counter that the packet at `next` follows.
    counter: u8,
    /// Continuity counter of the last packet sent.
    shown: u8,
}

enum Reached {
    /// The last packet sent before the cut.
    End,
    /// A packet that was not sent, in the frame that was cut.
    Other,
}

/// Where the stream was when it went back.
struct Cut {
    dts: u64,
    /// The packets sent before it, oldest first. The last ones may already belong to the
    /// copy, or be spliced, when no loss was reported at the cut.
    sent: Vec<u64>,
    /// `None` if unknown because of a loss within the frame.
    shown: Option<Shown>,
}

/// The stream is at or before frames already sent.
struct Behind {
    cut: Cut,
    /// Set while a verified copy is being dropped.
    skipping: Option<SkippedRepeat>,
    /// Frames were forwarded after the cut, so going on from it is a discontinuity.
    forwarded: bool,
    /// The copy itself lost data, so only the packets before the cut prove a clean join.
    damaged: bool,
    /// Index in `cut.sent` that the copy has reached.
    reached: Option<usize>,
    /// Part of the frame that was cut has come by again.
    in_cut: bool,
    looping: bool,
    /// The copy has a new clock, and `cut` was moved to it.
    restarted: bool,
    /// The copy has other packets, so only whole frames can be followed.
    repacketized: bool,
    /// Media in the frames left out, counted as for [`PROOF`] and until it is reached.
    proof: usize,
}

/// Hashes of the latest elementary-stream packets.
#[derive(Default)]
struct Sent {
    hashes: Vec<u64>,
    /// Where the next one goes once `hashes` is full.
    next: usize,
}

impl Sent {
    fn push(&mut self, hash: u64) {
        if self.hashes.len() < SENT {
            self.hashes.push(hash);
        } else {
            self.hashes[self.next] = hash;
            self.next = (self.next + 1) % SENT;
        }
    }

    /// Oldest first.
    fn to_vec(&self) -> Vec<u64> {
        let (newer, older) = self.hashes.split_at(self.next);
        [older, newer].concat()
    }

    /// Where the last [`MATCH`] packets are in `sent`.
    fn find_in(&self, sent: &[u64]) -> Option<usize> {
        let len = self.hashes.len();
        let back = |n: usize| self.hashes[(self.next + len - 1 - n) % len];
        if len < MATCH {
            return None;
        }
        (MATCH - 1..sent.len())
            .rev()
            .find(|&at| (0..MATCH).all(|n| sent[at - n] == back(n)))
    }
}

/// See the [module documentation](self).
#[derive(Default)]
pub struct RepeatFilter {
    held: Vec<u8>,
    holding: bool,
    held_since: Option<Instant>,
    stale_after: Option<Duration>,
    /// Losses inside the undecided data: position and discarded bytes.
    losses: Vec<(usize, usize)>,
    /// State at a loss, until the next video frame tells whether a repeat follows.
    loss_cut: Option<Cut>,
    frames: VecDeque<Frame>,
    current: Option<Current>,
    candidate: Option<Candidate>,
    /// Added to the continuity counters of the video, so they go on after a copy with other
    /// packets.
    renumber: u8,
    weak_proof: bool,
    /// What was sent of the last frame that ended.
    ended: Option<Shown>,
    last_dts: Option<u64>,
    behind: Option<Behind>,
    /// When the first repeat since the last new frame was found.
    repeating_since: Option<Instant>,
    sent: Sent,
    /// No frame was forwarded since the last [`reset`](Self::reset).
    interrupted: bool,
    /// The next clock reference forwarded is the first one of a restarted clock.
    mark_clock: bool,
    /// End of the last elementary-stream packet, in the undecided data.
    stream_end: usize,
    video_pid: Option<u16>,
    stream_pids: [u16; 8],
    stream_pid_count: usize,
}

impl RepeatFilter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Forward held media in time for a session that gives up after `timeout` without output.
    pub fn with_stale_timeout(timeout: Duration) -> Self {
        Self {
            stale_after: Some(timeout),
            ..Self::default()
        }
    }

    /// Take less media as proof, so that inputs of a few KB reach all of the filter.
    #[doc(hidden)]
    pub fn with_weak_proof(mut self) -> Self {
        self.weak_proof = true;
        self
    }

    fn least_proof(&self) -> usize {
        if self.weak_proof {
            PROOF / 8
        } else {
            PROOF
        }
    }

    fn max_hold(&self) -> Duration {
        self.stale_after
            .map_or(MAX_HOLD, |timeout| MAX_HOLD.min(timeout / 2))
    }

    /// Forget held data after a jump in the input. What was sent stays known, also where it
    /// stopped: the jump may land in a copy that leads back there.
    pub fn reset(&mut self) {
        let held = std::mem::take(&mut self.holding);
        // Release the buffer: a held tail keeps the capacity of the input it came from.
        self.held = Vec::new();
        self.losses.clear();
        self.stream_end = 0;
        let loss_cut = self.loss_cut.take();
        self.candidate = None;
        let current = self.current.take();
        if let Some(frame) = current.filter(|frame| frame.expect == Expect::New) {
            self.ended = frame.shown();
            self.remember(Frame {
                dts: frame.dts,
                print: None,
            });
        }
        self.interrupted = true;
        if let Some(behind) = &mut self.behind {
            if behind.skipping.is_some() || !behind.forwarded {
                behind.damaged = true;
                behind.reached = None;
                behind.in_cut = false;
                return;
            }
            self.behind = None;
        }
        self.repeating_since = None;
        if held {
            // The held packets were never forwarded.
            self.ended = loss_cut.as_ref().and_then(|cut| cut.shown);
            self.sent = loss_cut.map_or_else(Sent::default, |cut| Sent {
                hashes: cut.sent,
                next: 0,
            });
        }
    }

    /// Whether no frame was forwarded since the last [`reset`](Self::reset).
    pub fn interrupted(&self) -> bool {
        self.interrupted
    }

    /// Filter what [`TsResync`](crate::mpegts::TsResync) aligned.
    pub fn push(&mut self, input: TsResyncOutput, now: Instant) -> RepeatOutput {
        let TsResyncOutput {
            bytes: input,
            boundaries: losses,
            lost_sync,
            ..
        } = input;
        let base = self.held.len();
        let mut data = if base == 0 {
            input
        } else {
            let mut data = std::mem::take(&mut self.held);
            data.extend_from_slice(&input);
            data
        };
        let mut out = RepeatOutput {
            marked: Vec::from_iter(self.mark_clock.then_some(0)),
            renumbered: Vec::from_iter((self.renumber != 0).then_some((0, self.renumber))),
            ..RepeatOutput::default()
        };
        let mut losses = losses.into_iter().peekable();
        let mut at = base;
        loop {
            while let Some(loss) = losses.next_if(|loss| base + loss.output_offset <= at) {
                self.cut(now, &mut out);
                match &mut self.behind {
                    Some(behind) if behind.skipping.is_some() => behind.damaged = true,
                    _ => self.losses.push((at, loss.discarded_bytes)),
                }
            }
            let next = at + TS_PACKET_LEN;
            if next > data.len() {
                break;
            }
            let followed_by_loss = match losses.peek() {
                Some(loss) => base + loss.output_offset == next,
                None => lost_sync && next == data.len(),
            };
            if followed_by_loss {
                // Cut short and completed with foreign bytes: not worth reading.
                self.cut(now, &mut out);
            } else {
                self.packet(&data, at, now, &mut out);
            }
            at = next;
            if self.holding && at - out.consumed > MAX_HELD {
                self.give_up(at, &mut out);
            }
        }
        // Checked after reading: what arrives after a stall usually has the next frame.
        let waited = |since| now.saturating_duration_since(since) >= self.max_hold();
        if self.holding && self.held_since.is_some_and(waited) {
            self.give_up(data.len(), &mut out);
        }
        if !self.holding {
            out.keep_to(data.len(), &mut self.losses);
        }
        for loss in &mut self.losses {
            loss.0 -= out.consumed;
        }
        self.stream_end = self.stream_end.saturating_sub(out.consumed);
        out.bytes = match out.selected.as_slice() {
            [all] if *all == (0..data.len()) => {
                debug_assert_eq!(out.consumed, data.len());
                data
            }
            ranges => {
                let mut bytes = Vec::with_capacity(ranges.iter().map(Range::len).sum());
                for range in ranges {
                    bytes.extend_from_slice(&data[range.clone()]);
                }
                if out.consumed < data.len() {
                    // Keep the tail in place: the buffer's capacity takes the next input
                    // without growing again. `reset` releases it. Growth can leave more
                    // capacity than the tail and an input need; past `MAX_HELD` it is given
                    // back, so a held tail never keeps more than that bound allocated.
                    data.drain(..out.consumed);
                    if data.capacity() > MAX_HELD {
                        data.shrink_to_fit();
                    }
                    self.held = data;
                }
                bytes
            }
        };
        for &(at, sent) in &out.trimmed {
            trim(&mut out.bytes[at..at + TS_PACKET_LEN], sent);
        }
        let mut to = out.bytes.len();
        for &(from, add) in out.renumbered.iter().rev() {
            for packet in out.bytes[from..to].as_chunks_mut::<TS_PACKET_LEN>().0 {
                if self.video_pid == Some(ts_pid(packet)) {
                    packet[3] = packet[3] & 0xf0 | packet[3].wrapping_add(add) & 0x0f;
                }
            }
            to = from;
        }
        for from in std::mem::take(&mut out.marked) {
            let packets = out.bytes[from..].as_chunks::<TS_PACKET_LEN>().0;
            let clock = packets.iter().position(|packet| has_pcr(packet));
            self.mark_clock = clock.is_none();
            if let Some(at) = clock.map(|i| from + i * TS_PACKET_LEN) {
                out.bytes[at + 5] |= 0x80;
                if out.marked.last() != Some(&at) {
                    out.marked.push(at);
                }
            }
        }
        out
    }

    /// The held frame cannot be checked: forward it and the rest of it.
    fn give_up(&mut self, at: usize, out: &mut RepeatOutput) {
        self.forward_held(at, out);
        if let Some(current) = &mut self.current {
            current.expect = Expect::New;
        }
    }

    /// The stream was cut after the last packet read. Hold what follows until the next video
    /// frame shows whether the emitter went back.
    fn cut(&mut self, now: Instant, out: &mut RepeatOutput) {
        let shown = self.current.as_ref().and_then(Current::shown);
        if let Some(current) = &mut self.current {
            current.damaged = true;
        }
        if self.holding || self.video_pid.is_none() {
            return;
        }
        if let Some(dts) = self.last_dts {
            self.loss_cut = Some(Cut {
                dts,
                sent: self.sent.to_vec(),
                shown,
            });
            // Tables after the last stream packet come again with the copy.
            out.keep_to(self.stream_end, &mut self.losses);
            self.holding = true;
            self.held_since = Some(now);
        }
    }

    /// Read the packet at `at` in the undecided data.
    fn packet(&mut self, data: &[u8], at: usize, now: Instant, out: &mut RepeatOutput) {
        let packet = &data[at..at + TS_PACKET_LEN];
        // Scrambled and payload-free packets carry nothing to compare.
        let Some(payload) = ts_payload_offset(packet).filter(|_| packet[3] & 0xc0 == 0) else {
            return;
        };
        let pid = ts_pid(packet);
        let mut media = payload;
        if packet[1] & 0x40 != 0 {
            if let [0, 0, 1, id @ 0xbd..=0xfd, rest @ ..] = &packet[payload..] {
                self.learn(pid, *id);
                media = media_offset(packet, payload);
                // Video without a timestamp is checked together with the frame before it.
                // So is a second field with the same decode time.
                let dts = decode_time(rest).filter(|_| self.video_pid == Some(pid));
                let same = |dts: &u64| self.current.as_ref().is_some_and(|c| c.dts == *dts);
                if let Some(dts) = dts.filter(|dts| !same(dts)) {
                    self.frame(dts, data, at, now, out);
                }
            }
        }
        if !self.stream_pids[..self.stream_pid_count].contains(&pid) {
            return;
        }
        let hash = match &mut self.current {
            Some(current) if self.video_pid == Some(pid) => {
                let head = packet_head(packet, media);
                current.shape = (current.shape.rotate_left(5) ^ head).wrapping_mul(0x9e37_79b1);
                current.counter = packet[3] & 0x0f;
                current.media.add(&packet[media..], head)
            }
            _ => packet_hash(packet, media),
        };
        self.sent.push(hash);
        let before = std::mem::replace(&mut self.stream_end, at + TS_PACKET_LEN);
        if let Some(reached) = self.follow(hash) {
            let end = match reached {
                Reached::End => at + TS_PACKET_LEN,
                Reached::Other => before,
            };
            out.drop_to(end, &mut self.losses);
            self.end_skip(true, false, out);
            if let Some(current) = &mut self.current {
                current.expect = Expect::New;
            }
        }
    }

    fn learn(&mut self, pid: u16, stream_id: u8) {
        if self.video_pid.is_none() && (0xe0..=0xef).contains(&stream_id) {
            self.video_pid = Some(pid);
        }
        let count = self.stream_pid_count;
        // The last place is kept for the video.
        let free = self.stream_pids.len() - usize::from(self.video_pid.is_none());
        if count < free && !self.stream_pids[..count].contains(&pid) {
            self.stream_pids[count] = pid;
            self.stream_pid_count += 1;
        }
    }

    /// Whether a verified copy is being dropped.
    pub fn skipping(&self) -> bool {
        self.behind.as_ref().is_some_and(|b| b.skipping.is_some())
    }

    /// Follow the copy along what was sent before the cut, and tell when it gets past that.
    fn follow(&mut self, hash: u64) -> Option<Reached> {
        let behind = self.behind.as_mut().filter(|b| b.skipping.is_some())?;
        if behind.repacketized || self.candidate.is_some() {
            return None;
        }
        let current = self.current.as_ref()?;
        if !(0..=MAX_STEP).contains(&clock_delta(current.dts, behind.cut.dts)) {
            return None;
        }
        let sent = &behind.cut.sent;
        let next = behind.reached.map(|at| at + 1);
        if next.is_some_and(|at| sent[at] == hash) {
            behind.reached = next;
        } else if behind.in_cut && next.is_some() && !current.damaged {
            return Some(Reached::Other);
        } else {
            behind.reached = self.sent.find_in(sent);
        }
        behind.in_cut =
            current.expect == Expect::Cut && (behind.in_cut || behind.reached.is_some());
        (behind.reached? + 1 == sent.len()).then_some(Reached::End)
    }

    /// Stop dropping: the data from here on is forwarded. `exact` if it was seen to follow
    /// what was sent before the cut.
    fn end_skip(&mut self, exact: bool, gap: bool, out: &mut RepeatOutput) {
        self.holding = false;
        let interrupted = std::mem::take(&mut self.interrupted);
        let Some(behind) = self.behind.take() else {
            return;
        };
        if gap || behind.forwarded {
            out.mark(0);
        } else {
            if behind.restarted {
                out.marked.push(out.len());
            }
            if exact && interrupted {
                out.rejoined = Some(out.len());
            }
        }
        out.skipped.extend(behind.skipping);
    }

    /// Forward what is held because it is not a copy.
    fn forward_held(&mut self, at: usize, out: &mut RepeatOutput) {
        self.interrupted = false;
        if let Some(behind) = &mut self.behind {
            if let Some(skipped) = behind.skipping.take() {
                out.mark(0);
                out.skipped.push(skipped);
            }
            behind.forwarded = true;
        }
        if let Some(candidate) = self.candidate.take() {
            // The clock restarted, and what follows is new. Another frame that looks the same,
            // maybe with the same packets, would prove no more than these did.
            self.behind = None;
            for frame in candidate.frames {
                self.remember(frame);
            }
        }
        out.keep_to(at, &mut self.losses);
        self.holding = false;
        self.loss_cut = None;
    }

    /// A video frame starts at `at`.
    fn frame(&mut self, dts: u64, data: &[u8], at: usize, now: Instant, out: &mut RepeatOutput) {
        self.finish_frame(data, at, now, out);
        let previous = self.last_dts.replace(dts);
        let went_back = previous.is_some_and(|previous| {
            let step = clock_delta(previous, dts);
            step < 0 || is_restart(step)
        });
        let loss_cut = self.loss_cut.take();
        let undecided = self.behind.as_ref().is_some_and(|b| !b.forwarded);
        if went_back && !self.skipping() && !undecided {
            // Everything up to here was shown, so this is where a repeat would go back from.
            let looping = self.behind.as_ref().is_some_and(|b| b.looping);
            self.behind = previous.map(|previous| Behind {
                cut: loss_cut.unwrap_or_else(|| Cut {
                    dts: previous,
                    sent: self.sent.to_vec(),
                    shown: self.ended,
                }),
                skipping: None,
                forwarded: false,
                damaged: false,
                reached: None,
                in_cut: false,
                looping,
                restarted: false,
                repacketized: false,
                proof: 0,
            });
        }
        if self.behind.is_some() && !self.holding {
            // Program tables sent ahead of the frame belong with it.
            out.keep_to(self.stream_end, &mut self.losses);
        }
        let expect = self.classify(dts, at, now, out);
        self.holding = expect != Expect::New;
        if expect != Expect::Confirm {
            self.held_since = self.holding.then_some(now);
        }
        self.interrupted &= self.holding;
        self.current = Some(Current {
            dts,
            media: Media::default(),
            shape: 0,
            counter: 0,
            damaged: false,
            expect,
        });
    }

    /// Decide about the frame that ends at `at`.
    fn finish_frame(&mut self, data: &[u8], at: usize, now: Instant, out: &mut RepeatOutput) {
        let Some(current) = self.current.take() else {
            return;
        };
        let (dts, shown) = (current.dts, current.shown());
        let print = shown.map(|shown| Print {
            media: shown.hash,
            shape: NonZeroU32::MIN | current.shape,
        });
        let same_media = |sent: Print| print.is_some_and(|print| print.media == sent.media);
        match current.expect {
            Expect::New => {}
            Expect::Damaged => {
                out.drop_to(self.stream_end, &mut self.losses);
                return;
            }
            Expect::Cut if shown.is_none() || self.behind.as_ref().is_some_and(|b| b.in_cut) => {
                out.drop_to(self.stream_end, &mut self.losses);
                if let Some(behind) = self.behind.as_mut().filter(|_| shown.is_none()) {
                    behind.damaged = true;
                    behind.in_cut = false;
                }
                return;
            }
            Expect::Cut => match self.resume_at(&data[out.consumed..at]) {
                // Other packets, but they begin with what was sent of the frame.
                Some(resume) => {
                    let start = out.consumed;
                    out.drop_to(start + resume.packet, &mut self.losses);
                    self.end_skip(true, false, out);
                    let mut last = resume.shown.wrapping_add(self.renumber);
                    if resume.sent < TS_PACKET_LEN {
                        last = last.wrapping_add(1);
                    }
                    self.renumber = last.wrapping_sub(resume.counter) & 0x0f;
                    out.renumbered.push((out.len(), self.renumber));
                    if resume.sent < TS_PACKET_LEN {
                        out.trimmed.push((out.len(), resume.sent));
                        out.take(start + resume.next);
                    } else {
                        out.drop_to(start + resume.next, &mut self.losses);
                    }
                }
                // Nothing in it was sent before the cut: another frame with the same timestamp.
                None => self.forward_held(at, out),
            },
            // A loss inside a copy already under way is the emitter stopping short.
            Expect::Copy(sent)
                if print == Some(sent)
                    || (self.skipping()
                        && (print.is_none() || (same_media(sent) && self.proven()))) =>
            {
                if print.is_some() && !self.proven() {
                    let proof = self.proof_in(&data[out.consumed..at]);
                    if let Some(behind) = &mut self.behind {
                        behind.proof += proof;
                    }
                }
                if let Some(behind) = self.behind.as_mut().filter(|_| print.is_some()) {
                    behind.repacketized |= print != Some(sent);
                }
                // Program tables after it may belong to new video.
                self.leave_out(dts, now, out);
                return;
            }
            Expect::Copy(_) | Expect::Restart => {
                let looping = self.behind.as_ref().is_some_and(|b| b.looping);
                let exact = print.and_then(|print| self.find_sent(|sent| sent == print));
                if let Some(sent) = exact {
                    self.move_clock(dts, sent);
                    if !looping {
                        self.leave_out(dts, now, out);
                        return;
                    }
                }
                let other = match current.expect {
                    _ if exact.is_some() => None,
                    // Within a copy, its time tells which frame it is.
                    Expect::Copy(sent) if self.skipping() && same_media(sent) => {
                        self.frames.iter().rposition(|frame| frame.dts == dts)
                    }
                    _ => self.find_sent(same_media),
                };
                if let Some(sent) = other.filter(|_| looping) {
                    self.move_clock(dts, sent);
                } else if let Some(sent) = other.filter(|&sent| self.past_lead_in(sent)) {
                    // Other packets: the next frames have to match as well.
                    let before = self.behind.as_ref().map_or(0, |b| b.proof);
                    self.candidate = Some(Candidate {
                        frames: vec![Frame { dts, print }],
                        sent,
                        proof: before + self.proof_in(&data[out.consumed..at]),
                    });
                    return;
                }
                self.forward_held(at, out);
                let old_clock = matches!(current.expect, Expect::Copy(_)) && print.is_some();
                if old_clock || (other.is_some() && !looping) {
                    // Old timestamps with new pictures, or the same start: the clock restarted.
                    self.behind = None;
                }
            }
            Expect::Confirm => {
                if self.confirm(Frame { dts, print }, &data[out.consumed..at]) {
                    let least = self.least_proof();
                    if let Some(copy) = self.candidate.take_if(|copy| copy.proof >= least) {
                        self.move_clock(copy.frames[0].dts, copy.sent);
                        if let Some(behind) = &mut self.behind {
                            behind.repacketized = true;
                            behind.proof = copy.proof;
                        }
                        for frame in copy.frames {
                            self.leave_out(frame.dts, now, out);
                        }
                    }
                    return;
                }
                self.forward_held(at, out);
            }
        }
        self.ended = shown;
        self.remember(Frame { dts, print });
    }

    /// Whether the copy being dropped has as much media as one with other packets needs.
    fn proven(&self) -> bool {
        let proof = self.behind.as_ref().map_or(0, |b| b.proof);
        proof >= self.least_proof()
    }

    /// Whether the frame at index `sent` came at least [`LEAD_IN`] after its clock started, or
    /// that start was not seen.
    fn past_lead_in(&self, sent: usize) -> bool {
        let dts = self.frames[sent].dts;
        let mut next = dts;
        for before in self.frames.range(..sent).rev().map(|frame| frame.dts) {
            if !(0..=MAX_STEP).contains(&clock_delta(before, next)) {
                return false;
            }
            if clock_delta(before, dts) >= LEAD_IN {
                return true;
            }
            next = before;
        }
        true
    }

    /// Add the frame after the [`Candidate`] to it, if it is a copy of the next one sent and
    /// enough proof can still come.
    fn confirm(&mut self, frame: Frame, held: &[u8]) -> bool {
        let proof = self.proof_in(held);
        let Some(copy) = &self.candidate else {
            return false;
        };
        let sent = copy.sent + copy.frames.len();
        let media = |print: Option<Print>| print.map(|print| print.media);
        let next = self.frames.get(sent).and_then(|frame| media(frame.print));
        if next.is_none() || next != media(frame.print) {
            return false;
        }
        // What was sent more than once says nothing.
        let unique = self.find_sent(|print| Some(print.media) == next) == Some(sent);
        let least = self.least_proof();
        self.candidate.as_mut().is_some_and(|copy| {
            copy.proof += if unique { proof } else { 0 };
            copy.frames.push(frame);
            copy.proof >= least || copy.frames.len() < PROOF_FRAMES
        })
    }

    /// Media without padding in the last frame of `held`, up to [`PROOF_FRAME`].
    fn proof_in(&self, held: &[u8]) -> usize {
        let mut proof = 0;
        for packet in held.as_chunks::<TS_PACKET_LEN>().0.iter().rev() {
            let Some(start) = self.video_pid.and_then(|pid| self.media_of(packet, pid)) else {
                continue;
            };
            let media = &packet[start..];
            let later = media.get(PADDING_PERIOD..).unwrap_or_default();
            proof += media.iter().zip(later).filter(|(a, b)| a != b).count();
            let first = packet[1] & 0x40 != 0 && {
                let payload = ts_payload_offset(packet).unwrap_or(start);
                matches!(&packet[payload..], [0, 0, 1, _, rest @ ..] if decode_time(rest).is_some())
            };
            if first || proof >= PROOF_FRAME {
                break;
            }
        }
        proof.min(PROOF_FRAME)
    }

    /// Where the held frame that was cut gets past what was sent of it, if it has other packets
    /// now.
    fn resume_at(&self, held: &[u8]) -> Option<Resume> {
        let cut = &self.behind.as_ref()?.cut;
        let shown = cut.shown?;
        let mut media = Media::default();
        let mut packets = held.as_chunks::<TS_PACKET_LEN>().0.iter().enumerate();
        let (at, sent, counter) = packets.by_ref().find_map(|(i, packet)| {
            let start = self.media_of(packet, self.video_pid?)?;
            let end = TS_PACKET_LEN.min(start + shown.len - media.len);
            media.add(&packet[start..end], 0);
            (media.len == shown.len).then_some((i, end, packet[3] & 0x0f))
        })?;
        if media.hash() != shown.hash {
            return None;
        }
        let mut next = at + 1;
        if sent == TS_PACKET_LEN {
            // Sound that was sent after the last of the video comes again too. Program tables
            // after it may belong to new video, and all video from here on is new, even if it
            // begins like something sent before: a second field can.
            for (i, packet) in packets {
                if self.video_pid == Some(ts_pid(packet)) {
                    break;
                }
                if let Some(media) = self.media_of(packet, ts_pid(packet)) {
                    if !cut.sent.contains(&packet_hash(packet, media)) {
                        break;
                    }
                    next = i + 1;
                }
            }
        }
        Some(Resume {
            packet: at * TS_PACKET_LEN,
            sent,
            next: next * TS_PACKET_LEN,
            counter,
            shown: shown.counter,
        })
    }

    /// Where the media starts in a packet of `pid` that can be compared.
    fn media_of(&self, packet: &[u8], pid: u16) -> Option<usize> {
        let payload = ts_payload_offset(packet).filter(|_| packet[3] & 0xc0 == 0)?;
        let known = self.stream_pids[..self.stream_pid_count].contains(&pid);
        (known && ts_pid(packet) == pid).then(|| media_offset(packet, payload))
    }

    /// Drop the held frame, which is a copy.
    fn leave_out(&mut self, dts: u64, now: Instant, out: &mut RepeatOutput) {
        out.drop_to(self.stream_end, &mut self.losses);
        if let Some(behind) = &mut self.behind {
            let back = clock_delta(dts, behind.cut.dts).max(0) as u64;
            let skipped = behind.skipping.get_or_insert(SkippedRepeat {
                frames: 0,
                duration: Duration::from_millis(back / 90),
            });
            self.repeating_since.get_or_insert(now);
            skipped.frames += 1;
        }
    }

    /// The only frame that `is` true for among those sent in the minute before the cut.
    fn find_sent(&self, is: impl Fn(Print) -> bool) -> Option<usize> {
        let behind = self.behind.as_ref()?;
        let mut same = (0..self.frames.len()).rev().filter(|&i| {
            let frame = &self.frames[i];
            frame.print.is_some_and(&is)
                && (0..=MAX_BACK).contains(&clock_delta(frame.dts, behind.cut.dts))
        });
        let sent = same.next()?;
        // A still picture is encoded the same way every time, which proves nothing. A loop that
        // is shown again was sent more than once, and is followed to know that it still loops.
        (behind.looping || same.next().is_none()).then_some(sent)
    }

    /// A copy of the frame at index `sent` came at `dts`. If its clock is another one, move what
    /// is remembered to that, so the rest of the copy is found by its time again.
    fn move_clock(&mut self, dts: u64, sent: usize) {
        let shift = dts.wrapping_sub(self.frames[sent].dts) & CLOCK_MASK;
        let Some(behind) = self.behind.as_mut().filter(|_| shift != 0) else {
            return;
        };
        let to_new_clock = |dts: &mut u64| *dts = dts.wrapping_add(shift) & CLOCK_MASK;
        to_new_clock(&mut behind.cut.dts);
        behind.restarted = true;
        behind.reached = None;
        behind.in_cut = false;
        for frame in &mut self.frames {
            to_new_clock(&mut frame.dts);
        }
    }

    fn remember(&mut self, frame: Frame) {
        if self.frames.back().is_some_and(|last| last.dts == frame.dts) {
            // The frame that was cut, now with the rest of it from the copy.
            self.frames.pop_back();
        } else if self.frames.len() == MAX_FRAMES {
            self.frames.pop_front();
        }
        self.frames.push_back(frame);
    }

    /// Place the frame starting at `at` relative to what was sent.
    fn classify(&mut self, dts: u64, at: usize, now: Instant, out: &mut RepeatOutput) -> Expect {
        if let Some(copy) = &self.candidate {
            let step = |from: u64, to: u64| to.wrapping_sub(from) & CLOCK_MASK;
            let next = copy.sent + copy.frames.len();
            let sent = self.frames.get(next).filter(|frame| frame.print.is_some());
            let sent = sent.map(|frame| step(self.frames[next - 1].dts, frame.dts));
            let came = copy.frames.last().map(|last| step(last.dts, dts));
            if sent.is_some() && sent == came {
                return Expect::Confirm;
            }
            self.forward_held(at, out);
        }
        let Some(behind) = &mut self.behind else {
            if self.holding {
                self.forward_held(at, out);
            }
            self.repeating_since = None;
            return Expect::New;
        };
        let ahead = clock_delta(behind.cut.dts, dts);
        let skipping = behind.skipping.is_some();
        let (damaged, in_cut) = (behind.damaged, behind.in_cut);
        if self
            .repeating_since
            .is_some_and(|since| now.saturating_duration_since(since) > MAX_SKIPPING)
        {
            behind.looping = true;
        }
        let unknown = if is_restart(ahead) && !behind.forwarded {
            Expect::Restart
        } else {
            Expect::New
        };
        if !(-MAX_BACK..=0).contains(&ahead) {
            if unknown == Expect::Restart {
                return unknown;
            }
            if skipping {
                out.drop_to(self.stream_end, &mut self.losses);
                let near = (0..=MAX_STEP).contains(&ahead);
                self.end_skip(near && in_cut, !near || (damaged && !in_cut), out);
            } else {
                self.forward_held(at, out);
                self.behind = None;
            }
            return Expect::New;
        }
        let sent = if ahead == 0 && skipping {
            return Expect::Cut;
        } else if ahead == 0 || behind.looping {
            None
        } else {
            // Latest first: after a clock restart the newer frame is the one on screen.
            let frames = self.frames.iter().rev();
            frames.clone().find(|f| f.dts == dts).map(|f| f.print)
        };
        match sent {
            Some(Some(print)) => Expect::Copy(print),
            Some(None) if skipping => Expect::Damaged,
            _ if unknown == Expect::Restart => unknown,
            _ => {
                self.forward_held(at, out);
                Expect::New
            }
        }
    }
}

/// Whether a clock step is too large for frames out of order or a gap in the stream. A clock
/// restarted after more than half of its range looks like one that went ahead.
fn is_restart(step: i64) -> bool {
    !(-MAX_STEP..=MAX_BACK).contains(&step)
}

/// Whether an adaptation field carries a program clock reference.
fn has_pcr(packet: &[u8]) -> bool {
    packet[3] & 0x20 != 0
        && (7..TS_PACKET_LEN as u8 - 4).contains(&packet[4])
        && packet[5] & 0x10 != 0
}

/// Signed distance between two 33-bit clock values.
fn clock_delta(from: u64, to: u64) -> i64 {
    let shift = 64 - CLOCK_BITS;
    ((to.wrapping_sub(from) << shift) as i64) >> shift
}

/// Decode time of a PES packet, from the bytes after its stream id. A frame without one is
/// decoded at its presentation time.
fn decode_time(header: &[u8]) -> Option<u64> {
    let [_, _, marker, flags, length, rest @ ..] = header else {
        return None;
    };
    let at = match flags >> 6 {
        0b10 => 0,
        0b11 => 5,
        _ => return None,
    };
    if marker & 0xc0 != 0x80 || usize::from(*length) < at + 5 {
        return None;
    }
    let t: &[u8; 5] = rest.get(at..at + 5)?.try_into().ok()?;
    Some(
        (u64::from(t[0] >> 1) & 7) << 30
            | u64::from(t[1]) << 22
            | u64::from(t[2] >> 1) << 15
            | u64::from(t[3]) << 7
            | u64::from(t[4] >> 1),
    )
}

const fn mix(a: u64, b: u64) -> u64 {
    let wide = (a ^ 0x9e37_79b9_7f4a_7c15) as u128 * (b ^ 0xe703_7ed1_a0b4_28db) as u128;
    (wide as u64) ^ (wide >> 64) as u64
}

/// Hash of a frame's media that does not depend on how it is split: a sum over its words of 8
/// bytes, each mixed with a key for its place. The words that end in a packet identify that
/// packet too, so the media is read once. Products of 32 bits let compilers use vector code.
/// The input is signed by the emitter, so this only has to separate different media, not resist
/// crafted collisions.
#[derive(Clone, Copy, Default)]
struct Media {
    len: usize,
    sum: u64,
    /// The bytes after the last whole word.
    rest: u64,
}

const WORD: usize = 8;
const FULL: usize = TS_PACKET_LEN - 4;
/// Places with a key of their own. They start again after 4 KiB.
const PLACES: usize = 512;
/// The places again from the first on, so the words of a packet find their keys in a row.
static KEYS: [u64; PLACES + FULL / WORD] = {
    let mut keys = [0; PLACES + FULL / WORD];
    let mut i = 0;
    while i < keys.len() {
        keys[i] = mix((i % PLACES) as u64, 0x9fb2_1c65_1e98_df25);
        i += 1;
    }
    keys
};

#[inline(always)]
fn mix_word(word: [u8; WORD], key: u64) -> u64 {
    let word = u64::from_le_bytes(word) ^ key;
    (word & 0xffff_ffff) * (word >> 32)
}

impl Media {
    /// Add the media of one packet and return the hash of that packet, including `head`.
    fn add(&mut self, media: &[u8], head: u32) -> u64 {
        let filled = self.len % WORD;
        let keys = &KEYS[self.len / WORD % PLACES..];
        self.len += media.len();
        let mut sum = 0u64;
        if let Some((first, last)) = media.first_chunk().zip(media.last_chunk()) {
            let first = self.rest | u64::from_le_bytes(*first) << (8 * filled);
            let words = &media[WORD - filled..];
            // Most packets are all media, and a known length saves much time on them.
            sum = match (words.first_chunk(), keys.first_chunk()) {
                (Some(words), Some(keys)) if media.len() == FULL => sum_full(words, keys),
                _ => {
                    let words = words.as_chunks().0.iter().zip(&keys[1..]);
                    words.fold(0, |sum, (word, key)| {
                        sum.wrapping_add(mix_word(*word, *key))
                    })
                }
            };
            sum = sum.wrapping_add(mix_word(first.to_le_bytes(), keys[0]));
            let left = (self.len % WORD) as u32;
            let last = u64::from_le_bytes(*last);
            self.rest = last.checked_shr(64 - 8 * left).unwrap_or(0);
        } else {
            for (i, byte) in media.iter().enumerate() {
                let at = (filled + i) % WORD;
                self.rest |= u64::from(*byte) << (8 * at);
                if at == WORD - 1 {
                    sum = mix_word(std::mem::take(&mut self.rest).to_le_bytes(), keys[0]);
                }
            }
        }
        self.sum = self.sum.wrapping_add(sum);
        mix(sum ^ self.rest, u64::from(head))
    }

    fn hash(&self) -> u64 {
        mix(self.sum ^ self.rest, self.len as u64)
    }
}

/// The words after the first one of a packet that is all media.
#[inline(always)]
fn sum_full(words: &[u8; FULL - WORD], keys: &[u64; FULL / WORD]) -> u64 {
    let (words, keys) = (words.as_chunks::<WORD>().0, &keys[1..]);
    // Two sums, as wide as the vectors every 64-bit target has.
    let mut sums = [0u64; 2];
    for (words, keys) in words.as_chunks::<2>().0.iter().zip(keys.as_chunks::<2>().0) {
        for i in 0..2 {
            sums[i] = sums[i].wrapping_add(mix_word(words[i], keys[i]));
        }
    }
    sums[0].wrapping_add(sums[1])
}

/// Where the elementary stream starts in a packet, after the header of a PES packet.
fn media_offset(packet: &[u8], payload: usize) -> usize {
    match &packet[payload..] {
        [0, 0, 1, 0xbd..=0xfd, _, _, 0x80..=0xbf, _, length, ..] if packet[1] & 0x40 != 0 => {
            TS_PACKET_LEN.min(payload + 9 + usize::from(*length))
        }
        _ => payload,
    }
}

/// Turn the first `sent` bytes of a packet, after its header, into stuffing. Clock references
/// stay.
fn trim(packet: &mut [u8], sent: usize) {
    let field = match packet[3] & 0x20 {
        0 => 0,
        _ => 1 + usize::from(packet[4]),
    };
    if sent <= 4 + field {
        return;
    }
    // What is cut off includes the PES header, if there is one.
    packet[1] &= !0x40;
    packet[3] |= 0x20;
    packet[4] = (sent - 5) as u8;
    if field < 2 && sent > 5 {
        packet[5] = 0;
    }
    let stuffing = (4 + field).max(6);
    if stuffing < sent {
        packet[stuffing..sent].fill(0xff);
    }
}

fn packet_head(packet: &[u8], media: usize) -> u32 {
    u32::from_le_bytes([packet[1], packet[2], packet[3] & 0xc0, media as u8])
}

/// Hash of what a packet carries from `media` on. Its continuity counter, adaptation field and
/// PES header are left out: a copy on a restarted clock differs in those.
fn packet_hash(packet: &[u8], media: usize) -> u64 {
    Media::default().add(&packet[media..], packet_head(packet, media))
}
