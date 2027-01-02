//! Cold-start collection. A session transfers its filled deque to readers atomically.
//! Standalone CLI playback uses the same collector with a single pull-based reader.
use crate::ring::{AccessIndex, Entry, Ring, RingConfig};
use async_trait::async_trait;
use bytes::Bytes;
use futures::FutureExt;
use media::mpegts::{ts_timing, ClockObservation, SelectedPcrClock, TsTiming, TS_PACKET_LEN};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use stream_core::StreamMetadata;
use stream_core::{
    SourceStats, StartupPrebufferPhase, StartupPrebufferStats, StatsHandle, StatsReader, TsSource,
};
use tokio::time::Instant;

use serde::{Deserialize, Serialize};
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct StartupBufferConfig {
    pub target_ms: u64,
    pub max_bytes: usize,
    pub timeout_ms: u64,
}

impl Default for StartupBufferConfig {
    fn default() -> Self {
        Self {
            // Enough for `HlsConfig::startup_segments`, or HLS collects the rest in real time.
            target_ms: 20_000,
            max_bytes: 134_217_728,
            timeout_ms: 5_000,
        }
    }
}

impl StartupBufferConfig {
    pub fn target(&self) -> Duration {
        Duration::from_millis(self.target_ms)
    }

    pub fn timeout(&self) -> Duration {
        Duration::from_millis(self.timeout_ms)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.target_ms > 0 && self.timeout_ms == 0 {
            return Err(
                "OUTPACE_PREBUFFER_TIMEOUT_MS must be >= 1 when OUTPACE_PREBUFFER_MS > 0".into(),
            );
        }
        if self.max_bytes < 188 {
            return Err("OUTPACE_PREBUFFER_BYTES must be >= 188".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReleaseReason {
    TargetDuration,
    ByteLimit,
    Deadline,
    /// The live source has reassembled every piece up to its known head, so waiting longer
    /// only accumulates media at real-time speed, or not at all when the head is stalled.
    BacklogExhausted,
    EndOfStream,
    Disabled,
}

/// How often a collecting reservoir rereads live position stats between chunks, to catch a
/// position update published after the last backlog chunk was delivered.
const BACKLOG_RECHECK: Duration = Duration::from_millis(250);

/// Upper bound on chunks taken without waiting when the backlog is exhausted. The
/// delivery cursor counts media handed to the source channel, which may not have been
/// read yet; this matches that channel's capacity.
const READY_DRAIN_LIMIT: usize = 256;

/// Longest step between two PCRs that still counts as queued media; a longer one is a clock that
/// jumped without the discontinuity indicator. MPEG-TS asks for a PCR every 100 ms, but a live
/// TVBus channel was seen to send one every 2 s, and its media has to count.
const MAX_PCR_STEP: Duration = Duration::from_secs(5);

/// Whether a live source reports that everything but its head piece, at most, has been
/// delivered to the source channel. This reads the delivery cursor, not the reassembler
/// cursor: media can still be held inside the session after it is reassembled. Sources
/// without a delivery cursor never report an exhausted backlog.
fn live_backlog_exhausted(stats: &SourceStats) -> bool {
    stats
        .livepos
        .as_ref()
        .and_then(|position| Some(position.delivered? >= position.last?))
        .unwrap_or(false)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Collecting,
    Draining(ReleaseReason),
    Released,
}

fn release_event(reason: ReleaseReason, duration: Duration, queued_bytes: usize) -> String {
    format!(
        "[prebuffer] startup buffer released: reason={reason:?} duration_ms={} queued_bytes={queued_bytes}",
        duration.as_millis()
    )
}

static NEXT_STARTUP_ID: AtomicU64 = AtomicU64::new(1);

struct StartupTrace {
    id: u64,
    resolved_at: Instant,
}

struct StartupReservoir {
    config: StartupBufferConfig,
    /// Raw transport descriptor rate in bytes/s; measured source stats remain bits/s.
    bitrate: Option<u64>,
    queue: VecDeque<Entry>,
    index: Option<AccessIndex>,
    generation: Option<u64>,
    elapsed: Duration,
    origin: Duration,
    offset: u64,
    queued_bytes: usize,
    clock: SelectedPcrClock,
    /// The clock's last reading. The clock starts again at a forward jump, and what it had
    /// measured until then is carried.
    clock_elapsed: Duration,
    clock_carried: Duration,
    partial: Vec<u8>,
    /// Absolute startup origin: the first real media byte. Gaps discard queued media, not
    /// the elapsed waiting time, so repeated gaps cannot re-arm the deadline.
    first_byte_at: Option<Instant>,
    trace: Option<StartupTrace>,
    release_clock_duration: Option<Duration>,
    release_bytes: usize,
    phase: Phase,
}

impl StartupReservoir {
    fn new(config: StartupBufferConfig, bitrate: Option<u64>) -> Self {
        Self {
            config,
            bitrate: bitrate.filter(|rate| *rate > 0),
            queue: VecDeque::new(),
            index: None,
            generation: None,
            elapsed: Duration::ZERO,
            origin: Duration::ZERO,
            offset: 0,
            queued_bytes: 0,
            clock: SelectedPcrClock::new(),
            clock_elapsed: Duration::ZERO,
            clock_carried: Duration::ZERO,
            partial: Vec::with_capacity(TS_PACKET_LEN),
            first_byte_at: None,
            trace: None,
            release_clock_duration: None,
            release_bytes: 0,
            phase: if config.target_ms == 0 {
                Phase::Draining(ReleaseReason::Disabled)
            } else {
                Phase::Collecting
            },
        }
    }

    fn push(&mut self, chunk: Bytes) -> Option<ReleaseReason> {
        self.push_read(chunk, None)
    }

    fn push_read(
        &mut self,
        mut chunk: Bytes,
        deferred: Option<&mut Option<Bytes>>,
    ) -> Option<ReleaseReason> {
        if self.phase != Phase::Collecting {
            return match self.phase {
                Phase::Draining(reason) => Some(reason),
                _ => None,
            };
        }
        // An empty read is not media: it neither starts the deadline nor takes a queue
        // entry. A deadline that is already running still applies.
        if chunk.is_empty() {
            let reason = self.ready_reason(Instant::now());
            if let Some(reason) = reason {
                self.release(reason);
            }
            return reason;
        }
        self.note_first_media();

        let reset = if let Some(deferred) = deferred {
            // A single low-rate audio piece can cover many seconds. Stop at
            // the target PCR, or the estimated packet boundary for a long
            // piece without a clock, before the time cap trims cold media.
            let mut limit = chunk.len();
            if let Some(rate) = self.bitrate.filter(|_| self.clock_duration().is_zero()) {
                let bytes = (u128::from(self.config.target_ms) * u128::from(rate)).div_ceil(1000);
                let remaining =
                    (bytes.min(usize::MAX as u128) as usize).saturating_sub(self.queued_bytes);
                if (chunk.len().saturating_sub(remaining) as u64) > rate.saturating_mul(5) {
                    limit = remaining.max(1).next_multiple_of(TS_PACKET_LEN).min(limit);
                }
            }
            let (reset, consumed) = self.scan::<true>(&chunk[..limit]);
            if consumed < chunk.len() {
                // Both parts may become resident at different times. Neither
                // should retain the other's allocation after eviction.
                *deferred = Some(Bytes::copy_from_slice(&chunk[consumed..]));
                chunk = Bytes::copy_from_slice(&chunk[..consumed]);
            }
            reset
        } else {
            self.observe_bytes(&chunk)
        };
        if let Some(retain_from) = reset {
            self.discard_prefix(retain_from, &mut chunk);
        }
        let crosses_cap = self.queued_bytes.saturating_add(chunk.len()) > self.config.max_bytes;
        self.queued_bytes += chunk.len();
        let mut entry = Entry::from(chunk);
        entry.end_ms = self.duration().as_millis() as u64;
        entry.generation = self.generation;
        if let Some(index) = &mut self.index {
            index.index(&mut entry, 0);
        }
        self.queue.push_back(entry);

        let reason = if crosses_cap {
            Some(ReleaseReason::ByteLimit)
        } else {
            self.ready_reason(Instant::now())
        };
        if let Some(reason) = reason {
            self.release(reason);
        }
        reason
    }

    fn note_first_media(&mut self) {
        if self.first_byte_at.is_some() {
            return;
        }
        let now = Instant::now();
        self.first_byte_at = Some(now);
        if let Some(trace) = &self.trace {
            logging::alog!(
                "[prebuffer] first live TS startup_id={} since_resolved_ms={}",
                trace.id,
                now.saturating_duration_since(trace.resolved_at).as_millis()
            );
        }
    }

    /// Observe complete packets and return the combined queued/current byte offset of the last
    /// reset packet. The caller uses that boundary to retain the reset packet and its suffix.
    fn observe_bytes(&mut self, bytes: &[u8]) -> Option<usize> {
        self.scan::<false>(bytes).0
    }

    fn scan<const STOP_AT_TARGET: bool>(&mut self, bytes: &[u8]) -> (Option<usize>, usize) {
        let prior_bytes = self.queued_bytes;
        let mut retain_from = None;
        let mut consumed = 0;
        if !self.partial.is_empty() {
            let fill = (TS_PACKET_LEN - self.partial.len()).min(bytes.len());
            self.partial.extend_from_slice(&bytes[..fill]);
            consumed = fill;
            if self.partial.len() < TS_PACKET_LEN {
                return (None, consumed);
            }
            let timing = ts_timing(
                self.partial
                    .as_slice()
                    .try_into()
                    .expect("completed partial packet has exactly 188 bytes"),
            );
            self.partial.clear();
            if self.observe_timing(timing) {
                retain_from = Some(prior_bytes + consumed - TS_PACKET_LEN);
            }
            if STOP_AT_TARGET
                && timing.pcr.is_some()
                && self.clock_duration() >= self.config.target()
            {
                return (retain_from, consumed);
            }
        }
        let (packets, remainder) = bytes[consumed..].as_chunks::<TS_PACKET_LEN>();
        for packet in packets {
            consumed += TS_PACKET_LEN;
            let timing = ts_timing(packet);
            if self.observe_timing(timing) {
                retain_from = Some(prior_bytes + consumed - TS_PACKET_LEN);
            }
            if STOP_AT_TARGET
                && timing.pcr.is_some()
                && self.clock_duration() >= self.config.target()
            {
                return (retain_from, consumed);
            }
        }
        self.partial.extend_from_slice(remainder);
        (retain_from, bytes.len())
    }

    /// Return whether this packet starts a new retained startup epoch.
    fn observe_timing(&mut self, timing: TsTiming) -> bool {
        match self.clock.observe(timing) {
            ClockObservation::Ignored => return false,
            ClockObservation::Advanced(elapsed) => {
                // A reading that went back is a jump too: it left the range the clock can measure.
                let step = elapsed.checked_sub(self.clock_elapsed);
                if step.is_some_and(|step| step <= MAX_PCR_STEP) {
                    self.clock_elapsed = elapsed;
                } else {
                    self.clock_carried += self.clock_elapsed;
                    self.clock_elapsed = Duration::ZERO;
                    self.clock.reset();
                    let _ = self.clock.observe(timing);
                }
                return false;
            }
            ClockObservation::Reset => {}
        }
        self.clock_elapsed = Duration::ZERO;
        self.clock_carried = Duration::ZERO;
        self.release_clock_duration = None;
        self.release_bytes = 0;
        if !timing.discontinuity {
            let _ = self.clock.observe(timing);
        }
        true
    }

    fn discard_prefix(&mut self, retain_from: usize, chunk: &mut Bytes) {
        if let Some(index) = &mut self.index {
            index.reset();
        }
        let prior_bytes = self.queued_bytes;
        if retain_from >= prior_bytes {
            self.queue.clear();
            self.queued_bytes = 0;
            if retain_from > prior_bytes {
                *chunk = Bytes::copy_from_slice(&chunk[retain_from - prior_bytes..]);
            }
            return;
        }

        let mut discard = retain_from;
        while discard > 0 {
            let front_len = self.queue.front().map_or(0, |e| e.bytes.len());
            if discard < front_len {
                let retained = self
                    .queue
                    .pop_front()
                    .expect("front length came from queue");
                self.queue
                    .push_front(Bytes::copy_from_slice(&retained.bytes[discard..]).into());
                self.queued_bytes -= discard;
                break;
            }
            self.queue.pop_front();
            self.queued_bytes -= front_len;
            discard -= front_len;
        }
    }

    fn discontinuity(&mut self) {
        if let Some(index) = &mut self.index {
            index.reset();
        }
        self.queue.clear();
        self.queued_bytes = 0;
        self.partial.clear();
        self.clock.reset();
        self.clock_elapsed = Duration::ZERO;
        self.clock_carried = Duration::ZERO;
    }

    /// Media time from the first PCR to the last, without the clock's forward jumps.
    fn clock_duration(&self) -> Duration {
        self.clock_carried + self.clock_elapsed
    }

    fn duration(&self) -> Duration {
        let clock_duration = match (self.release_clock_duration, self.release_bytes) {
            (Some(duration), bytes) if bytes > 0 => {
                duration.mul_f64(self.queued_bytes as f64 / bytes as f64)
            }
            _ => self.clock_duration(),
        };
        (clock_duration > Duration::ZERO)
            .then_some(clock_duration)
            .or_else(|| {
                self.bitrate
                    .map(|rate| Duration::from_secs_f64(self.queued_bytes as f64 / rate as f64))
            })
            .unwrap_or_default()
    }

    fn ready_reason(&self, now: Instant) -> Option<ReleaseReason> {
        match self.phase {
            Phase::Draining(reason) => Some(reason),
            Phase::Collecting if self.duration() >= self.config.target() => {
                Some(ReleaseReason::TargetDuration)
            }
            Phase::Collecting
                if self
                    .first_byte_at
                    .is_some_and(|start| now.duration_since(start) >= self.config.timeout()) =>
            {
                Some(ReleaseReason::Deadline)
            }
            _ => None,
        }
    }

    /// Release reason for an exhausted live backlog, once media is queued. An empty
    /// reservoir has nothing to start playback with, so it keeps collecting.
    fn backlog_exhausted(&self) -> Option<ReleaseReason> {
        (self.phase == Phase::Collecting && self.queued_bytes > 0)
            .then_some(ReleaseReason::BacklogExhausted)
    }

    fn deadline(&self) -> Option<Instant> {
        (self.phase == Phase::Collecting)
            .then(|| {
                self.first_byte_at
                    .map(|start| start + self.config.timeout())
            })
            .flatten()
    }

    fn release(&mut self, reason: ReleaseReason) {
        if self.phase != Phase::Collecting {
            return;
        }
        if matches!(
            reason,
            ReleaseReason::ByteLimit | ReleaseReason::Deadline | ReleaseReason::EndOfStream
        ) {
            logging::alog!("[prebuffer] startup buffer released early: {:?}", reason);
        }
        let event = release_event(reason, self.duration(), self.queued_bytes);
        if let Some(trace) = &self.trace {
            let now = Instant::now();
            let collect_ms = self
                .first_byte_at
                .map_or(0, |first| now.saturating_duration_since(first).as_millis());
            logging::alog!(
                "{event} startup_id={} since_resolved_ms={} collect_ms={collect_ms}",
                trace.id,
                now.saturating_duration_since(trace.resolved_at).as_millis()
            );
        } else {
            logging::alog!("{event}");
        }
        self.release_clock_duration = Some(self.clock_duration());
        self.release_bytes = self.queued_bytes;
        self.phase = Phase::Draining(reason);
    }

    fn pop_front(&mut self) -> Option<Bytes> {
        let chunk = self.queue.pop_front()?.bytes;
        self.queued_bytes -= chunk.len();
        Some(chunk)
    }

    fn finish_drain(&mut self) {
        if matches!(self.phase, Phase::Draining(_)) && self.queue.is_empty() {
            self.phase = Phase::Released;
        }
    }

    #[cfg(test)]
    fn queued_bytes(&self) -> usize {
        self.queued_bytes
    }
}

struct StartupObservation {
    cached: SourceStats,
    reservoir_ms: Option<u64>,
    phase: Phase,
}
struct StartupStatsReader {
    inner: Option<StatsHandle>,
    observed: Mutex<StartupObservation>,
    target_ms: u64,
}
impl StatsReader for StartupStatsReader {
    fn snapshot(&self) -> SourceStats {
        let (cached, reservoir_ms, phase) = {
            let observed = self.observed.lock().unwrap();
            (
                observed.cached.clone(),
                observed.reservoir_ms,
                observed.phase,
            )
        };
        let mut stats = self.inner.as_ref().map_or(cached, |inner| inner.snapshot());
        if let Some(duration) = reservoir_ms {
            stats.buffer_ms = duration;
        }
        stats.startup_prebuffer = Some(StartupPrebufferStats {
            phase: match phase {
                _ if self.target_ms == 0 => StartupPrebufferPhase::Disabled,
                Phase::Collecting => StartupPrebufferPhase::Collecting,
                Phase::Draining(_) => StartupPrebufferPhase::Draining,
                Phase::Released => StartupPrebufferPhase::Released,
            },
            reservoir_ms: reservoir_ms.unwrap_or_default(),
            target_ms: self.target_ms,
        });
        stats
    }
    fn peers(&self) -> Vec<stream_core::PeerStatsRow> {
        self.inner
            .as_ref()
            .map_or_else(Vec::new, |inner| inner.peers())
    }
    fn traffic(&self) -> stream_core::SourceTraffic {
        match &self.inner {
            Some(inner) => inner.traffic(),
            None => {
                let stats = self.snapshot();
                stream_core::SourceTraffic {
                    downloaded: stats.downloaded,
                    uploaded: stats.uploaded,
                    seed_slot: None,
                }
            }
        }
    }
    fn piece_window(&self) -> Option<stream_core::PieceWindowCell> {
        self.inner.as_ref().and_then(|inner| inner.piece_window())
    }
    fn seed_key(&self) -> Option<[u8; 20]> {
        self.inner.as_ref().and_then(|inner| inner.seed_key())
    }
    fn log_counters(&self) -> (u32, u64) {
        match &self.inner {
            Some(inner) => inner.log_counters(),
            None => {
                let stats = self.snapshot();
                let reconnects = stats.recovery.map_or(0, |r| r.upstream_reconnects);
                (stats.peers, reconnects)
            }
        }
    }
    fn drain_peer_changes(&self, out: &mut stream_core::PeerChanges) {
        match &self.inner {
            Some(inner) => inner.drain_peer_changes(out),
            None => out.clear(),
        }
    }
}

pub struct StartupBufferedSource {
    pub(crate) deferred: Option<Bytes>,
    pub(crate) ended: bool,
    limits: Option<RingConfig>,
    pub(crate) inner: Box<dyn TsSource>,
    stats: Arc<StartupStatsReader>,
    reservoir: StartupReservoir,
    pending_discontinuity: bool,
    released_chunk_discontinuity: bool,
    /// Where the live descriptor came from, recorded by the provider after the open.
    resolution: Option<stream_core::ResolutionProvenance>,
}

impl StartupBufferedSource {
    #[allow(clippy::new_ret_no_self)] // The public decorator interface intentionally returns a trait object.
    pub fn new(
        inner: Box<dyn TsSource>,
        config: StartupBufferConfig,
        bitrate: Option<u64>,
    ) -> Box<dyn TsSource> {
        Box::new(Self::wrap(inner, config, bitrate))
    }

    pub fn for_live(
        inner: Box<dyn TsSource>,
        config: StartupBufferConfig,
        bitrate: Option<u64>,
        resolved_at: std::time::Instant,
    ) -> Box<dyn TsSource> {
        let mut source = Self::wrap(inner, config, bitrate);
        if config.target_ms > 0 {
            source.reservoir.trace = Some(StartupTrace {
                id: NEXT_STARTUP_ID.fetch_add(1, Ordering::Relaxed),
                resolved_at: resolved_at.into(),
            });
        }
        Box::new(source)
    }

    pub(crate) fn wrap(
        inner: Box<dyn TsSource>,
        config: StartupBufferConfig,
        bitrate: Option<u64>,
    ) -> Self {
        let cached = inner.stats();
        Self::build(inner, config, bitrate, cached)
    }
    fn build(
        inner: Box<dyn TsSource>,
        config: StartupBufferConfig,
        bitrate: Option<u64>,
        cached: SourceStats,
    ) -> Self {
        let reservoir = StartupReservoir::new(config, bitrate);
        let stats = Arc::new(StartupStatsReader {
            inner: inner.stats_handle(),
            observed: Mutex::new(StartupObservation {
                cached,
                reservoir_ms: Some(0),
                phase: reservoir.phase,
            }),
            target_ms: config.target_ms,
        });
        Self {
            inner,
            deferred: None,
            ended: false,
            limits: None,
            stats,
            reservoir,
            pending_discontinuity: false,
            released_chunk_discontinuity: false,
            resolution: None,
        }
    }

    pub(crate) fn for_session(
        inner: Box<dyn TsSource>,
        limits: RingConfig,
        bitrate: Option<u64>,
        resolved_at: std::time::Instant,
    ) -> Self {
        let mut this = Self::build(inner, limits.startup, bitrate, SourceStats::default());
        this.limits = Some(limits);
        if limits.startup.target_ms > 0 {
            this.reservoir.index = Some(AccessIndex::default());
            this.reservoir.trace = Some(StartupTrace {
                id: NEXT_STARTUP_ID.fetch_add(1, Ordering::Relaxed),
                resolved_at: resolved_at.into(),
            });
        }
        this
    }

    /// The startup deque becomes the live ring. No replay send loop or second payload store.
    pub(crate) async fn prefill(
        &mut self,
        ring: &Ring,
        stats: &tokio::sync::Mutex<SourceStats>,
    ) -> bool {
        while self.reservoir.phase == Phase::Collecting {
            self.collect_next().await;
            let r = &self.reservoir;
            ring.collecting(r.queued_bytes, r.duration().as_millis() as u64);
            if self.stats.inner.is_none() {
                *stats.lock().await = self.inner.stats();
            }
        }
        let r = &mut self.reservoir;
        if let Some(first) = r.queue.front_mut() {
            first.gap = std::mem::take(&mut self.pending_discontinuity);
        }
        let has_media = !r.queue.is_empty();
        r.elapsed = r.duration();
        r.offset = r.queued_bytes as u64;
        ring.release(std::mem::take(&mut r.queue), r.queued_bytes);
        r.phase = Phase::Released;
        r.release_clock_duration = None;
        r.queued_bytes = 0;
        has_media
    }

    /// Scan before acquiring the shared window lock. Carry elapsed media across resets.
    pub(crate) fn live_entry(&mut self, bytes: Bytes, gap: bool, generation: Option<u64>) -> Entry {
        let r = &mut self.reservoir;
        let mut entry = Entry::from(bytes);
        entry.generation = generation;
        entry.gap = std::mem::take(&mut self.pending_discontinuity) || gap;
        if entry.gap || generation != r.generation {
            r.discontinuity();
            r.generation = generation;
            r.origin = r.elapsed;
            r.offset = 0;
        }
        // Only a split packet can start before this chunk. Keep the scanner's offset
        // small even on 32-bit machines and after many hours of playback.
        r.queued_bytes = TS_PACKET_LEN;
        let reset = r.observe_bytes(&entry.bytes);
        let from = reset.map_or(0, |p| p.saturating_sub(TS_PACKET_LEN));
        if reset.is_some() {
            entry.reset = Some(from);
            r.origin = r.elapsed;
            r.offset = 0;
            if let Some(index) = &mut r.index {
                index.reset();
            }
        }
        r.offset = r.offset.saturating_add((entry.bytes.len() - from) as u64);
        let clock = r.clock_duration();
        let delta = if clock.is_zero() {
            r.bitrate.map_or(Duration::ZERO, |rate| {
                Duration::from_secs_f64(r.offset as f64 / rate as f64)
            })
        } else {
            clock
        };
        r.elapsed = r.elapsed.max(r.origin.saturating_add(delta));
        entry.end_ms = r.elapsed.as_millis() as u64;
        if let Some(index) = &mut r.index {
            // The gate repeats fresh tables before marking each resumed PID.
            // Keep the clock and reader boundary at the last marker.
            let start = if from != 0 && media::mpegts::has_gate_resume_prefix(&entry.bytes, from) {
                0
            } else {
                from
            };
            index.index(&mut entry, start);
        }
        entry
    }

    fn publish_stats(&self) {
        self.publish_cached_stats(self.inner.stats());
    }

    fn publish_cached_stats(&self, cached: SourceStats) {
        let reservoir_ms = (self.reservoir.phase != Phase::Released)
            .then(|| self.reservoir.duration().as_millis().min(u64::MAX as u128) as u64);
        *self.stats.observed.lock().unwrap() = StartupObservation {
            cached,
            reservoir_ms,
            phase: self.reservoir.phase,
        };
    }

    /// Queue one source read. Returns whether the reservoir is still collecting.
    fn accept(&mut self, next: Option<Bytes>) -> bool {
        match next {
            Some(chunk) => {
                let generation = self.inner.chunk_generation();
                if self.inner.take_discontinuity()
                    || self.reservoir.generation.is_some()
                        && self.reservoir.generation != generation
                {
                    self.reservoir.discontinuity();
                    self.pending_discontinuity = true;
                }
                let r = &mut self.reservoir;
                r.generation = generation;
                if let Some(limits) = self.limits {
                    // The crossing read is still the source's in-flight chunk. Do not
                    // put even one oversized chunk in retained history.
                    if chunk.len() > limits.max_bytes
                        || !r.queue.is_empty()
                            && chunk.len() > limits.startup_bytes().saturating_sub(r.queued_bytes)
                    {
                        self.deferred = Some(chunk);
                        r.release(ReleaseReason::ByteLimit);
                        return false;
                    }
                    if r.push_read(chunk, Some(&mut self.deferred)).is_some() {
                        return false;
                    }
                    if r.queued_bytes >= limits.startup_bytes().min(limits.startup.max_bytes)
                        || r.queue.len() >= limits.startup_entries()
                    {
                        r.release(ReleaseReason::ByteLimit);
                        return false;
                    }
                    true
                } else {
                    r.push(chunk).is_none()
                }
            }
            None => {
                self.ended = true;
                self.reservoir.release(ReleaseReason::EndOfStream);
                false
            }
        }
    }

    /// Release on an exhausted live backlog. Delivered media may still be unread in the
    /// source channel, so first take the media that is already readable: it may still
    /// reach the target, and the release log should count it. Returns the stats it read.
    fn release_exhausted_backlog(&mut self) -> SourceStats {
        let stats = self.inner.stats();
        // A provider delivery cursor reports input to a converter, not output from it.
        if self.reservoir.generation.is_some() || !live_backlog_exhausted(&stats) {
            return stats;
        }
        for _ in 0..READY_DRAIN_LIMIT {
            // A read that is not ready is dropped; production sources read from a
            // channel, which is cancel-safe.
            let Some(next) = self
                .deferred
                .take()
                .map(Some)
                .or_else(|| self.inner.next().now_or_never())
            else {
                break;
            };
            if !self.accept(next) {
                return self.inner.stats();
            }
        }
        if let Some(reason) = self.reservoir.backlog_exhausted() {
            self.reservoir.release(reason);
        }
        self.inner.stats()
    }

    async fn collect_next(&mut self) {
        let next = if let Some(chunk) = self.deferred.take() {
            Some(chunk)
        } else if let Some(deadline) = self.reservoir.deadline() {
            // Once the deadline has expired, drain the retained media before consuming
            // another ready chunk, which may belong to a new source epoch. The recheck
            // cancels a pending read; production sources read from a channel, which is
            // cancel-safe, as the deadline arm already requires.
            let recheck = Instant::now() + BACKLOG_RECHECK;
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => {
                    self.reservoir.release(ReleaseReason::Deadline);
                    self.publish_stats();
                    return;
                }
                _ = tokio::time::sleep_until(recheck), if recheck < deadline => {
                    let stats = self.release_exhausted_backlog();
                    self.publish_cached_stats(stats);
                    return;
                }
                chunk = self.inner.next() => chunk,
            }
        } else {
            self.inner.next().await
        };

        let empty = next.as_ref().is_some_and(Bytes::is_empty);
        if self.accept(next) {
            let stats = self.release_exhausted_backlog();
            self.publish_cached_stats(stats);
        } else {
            self.publish_stats();
        }
        if empty {
            // A source can return ready empty chunks without ever yielding to cancellation
            // or the deadline. Its gap and stats are recorded; now cooperate.
            tokio::task::yield_now().await;
        }
    }
}

#[async_trait]
impl TsSource for StartupBufferedSource {
    async fn next(&mut self) -> Option<Bytes> {
        loop {
            match self.reservoir.phase {
                Phase::Collecting => self.collect_next().await,
                Phase::Draining(_) => {
                    if let Some(chunk) = self.reservoir.pop_front() {
                        self.released_chunk_discontinuity =
                            std::mem::take(&mut self.pending_discontinuity);
                        self.publish_stats();
                        return Some(chunk);
                    }
                    self.reservoir.finish_drain();
                    self.publish_stats();
                }
                Phase::Released => {
                    let next = self.inner.next().await;
                    // Independent readers already see the current source stats. Only sources
                    // without one still need a refreshed cache after the reservoir releases.
                    if self.stats.inner.is_none() {
                        self.publish_stats();
                    }
                    if next.as_ref().is_some_and(Bytes::is_empty) {
                        // Never hand an empty chunk downstream; carry its gap to the next
                        // real payload, and stay cooperative for always-ready sources.
                        self.pending_discontinuity |= self.inner.take_discontinuity();
                        tokio::task::yield_now().await;
                        continue;
                    }
                    return next;
                }
            }
        }
    }

    async fn shutdown(&mut self) {
        self.inner.shutdown().await;
    }

    fn take_discontinuity(&mut self) -> bool {
        if self.reservoir.phase == Phase::Released {
            // A gap carried from an empty read, or from a post-gap reservoir that released
            // empty, belongs to this payload. Consume both flags.
            let inner = self.inner.take_discontinuity();
            std::mem::take(&mut self.pending_discontinuity) || inner
        } else {
            std::mem::take(&mut self.released_chunk_discontinuity)
        }
    }

    fn stats(&self) -> SourceStats {
        self.stats.snapshot()
    }
    fn stats_handle(&self) -> Option<StatsHandle> {
        Some(self.stats.clone())
    }

    fn chunk_generation(&self) -> Option<u64> {
        self.inner.chunk_generation()
    }
    fn playback_state(&self) -> Option<stream_core::playback::PlaybackStateHandle> {
        self.inner.playback_state()
    }

    fn metadata(&self) -> StreamMetadata {
        self.inner.metadata()
    }
    fn set_resolution(&mut self, resolution: stream_core::ResolutionProvenance) {
        self.resolution = Some(resolution);
    }
    fn resolution(&self) -> Option<stream_core::ResolutionProvenance> {
        self.resolution.or_else(|| self.inner.resolution())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use bytes::Bytes;
    use std::collections::VecDeque;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    use stream_core::StreamMetadata;
    use stream_core::{SourceStats, TsSource};

    const PID: u16 = 0x100;

    fn config(target_ms: u64, max_bytes: usize, timeout_ms: u64) -> StartupBufferConfig {
        StartupBufferConfig {
            target_ms,
            max_bytes,
            timeout_ms,
        }
    }

    fn packet(pid: u16, pcr: Option<u64>, discontinuity: bool, marker: u8) -> Bytes {
        let mut p = [marker; 188];
        p[0] = 0x47;
        p[1] = (pid >> 8) as u8 & 0x1f;
        p[2] = pid as u8;
        p[3] = if pcr.is_some() || discontinuity {
            0x30
        } else {
            0x10
        };
        if let Some(pcr) = pcr {
            p[4] = 7;
            p[5] = 0x10 | if discontinuity { 0x80 } else { 0 };
            p[6] = (pcr >> 25) as u8;
            p[7] = (pcr >> 17) as u8;
            p[8] = (pcr >> 9) as u8;
            p[9] = (pcr >> 1) as u8;
            p[10] = ((pcr & 1) << 7) as u8 | 0x7e;
        } else if discontinuity {
            p[4] = 1;
            p[5] = 0x80;
        }
        Bytes::copy_from_slice(&p)
    }

    struct FixtureSource {
        chunks: VecDeque<(Bytes, bool)>,
        last_gap: bool,
        stats: SourceStats,
        live_stats: Option<Arc<std::sync::Mutex<SourceStats>>>,
        metadata: StreamMetadata,
        delay_after: Option<usize>,
        reads: usize,
        count_reads: bool,
        dropped: Option<Arc<AtomicBool>>,
    }

    impl FixtureSource {
        fn new(chunks: Vec<(Bytes, bool)>) -> Self {
            Self {
                chunks: chunks.into(),
                last_gap: false,
                stats: SourceStats::default(),
                live_stats: None,
                metadata: StreamMetadata::default(),
                delay_after: None,
                reads: 0,
                count_reads: false,
                dropped: None,
            }
        }
    }

    #[test]
    fn resumed_gate_indexes_first_keyframe_with_only_adjacent_tables() {
        use media::mpegts::{mpeg_crc32, KeyframeGate};
        fn psi(pid: u8, section: &[u8]) -> [u8; TS_PACKET_LEN] {
            let mut pkt = [0xff; TS_PACKET_LEN];
            pkt[..5].copy_from_slice(&[0x47, 0x40, pid, 0x10, 0]);
            let end = 5 + section.len();
            pkt[5..end].copy_from_slice(section);
            pkt[end..end + 4].copy_from_slice(&mpeg_crc32(section).to_be_bytes());
            pkt
        }
        let pat = psi(0, &[0, 0xb0, 13, 0, 1, 0xc1, 0, 0, 0, 1, 0xe0, 32]);
        let pmt = psi(
            32,
            &[
                2, 0xb0, 18, 0, 1, 0xc1, 0, 0, 0xe0, 33, 0xf0, 0, 0x1b, 0xe0, 33, 0xf0, 0,
            ],
        );
        let mut idr = [0xff; TS_PACKET_LEN];
        idr[..17].copy_from_slice(&[
            0x47, 0x40, 33, 0x10, 0, 0, 1, 0xe0, 0, 0, 0x80, 0, 0, 0, 0, 1, 0x65,
        ]);
        let mut gate = KeyframeGate::new();
        assert!(!gate.push(&[pat, pmt, idr].concat()).is_empty());
        gate.rearm_for_discontinuity();
        let resumed = Bytes::from(gate.push(&idr));
        assert_eq!(resumed.len(), 4 * TS_PACKET_LEN);
        let mut source = StartupBufferedSource::wrap(
            Box::new(FixtureSource::new(vec![])),
            StartupBufferConfig::default(),
            None,
        );
        source.reservoir.index = Some(AccessIndex::default());
        let actual = source.live_entry(resumed.clone(), true, None);
        assert_eq!(actual.reset, Some(2 * TS_PACKET_LEN));
        let mut expected = Entry::from(resumed.clone());
        expected.gap = true;
        expected.reset = actual.reset;
        AccessIndex::default().index(&mut expected, 0);
        assert!(actual == expected, "missing resumed access point");

        // A media packet between the tables and the marker makes those tables stale.
        let stale = Bytes::from(
            [
                &resumed[..2 * TS_PACKET_LEN],
                &idr,
                &resumed[2 * TS_PACKET_LEN..],
            ]
            .concat(),
        );
        let actual = source.live_entry(stale.clone(), false, None);
        let mut expected = Entry::from(stale);
        expected.reset = Some(3 * TS_PACKET_LEN);
        assert!(actual == expected, "reused pre-gap tables");
    }

    impl Drop for FixtureSource {
        fn drop(&mut self) {
            if let Some(flag) = &self.dropped {
                flag.store(true, Ordering::SeqCst);
            }
        }
    }

    #[async_trait]
    impl TsSource for FixtureSource {
        async fn next(&mut self) -> Option<Bytes> {
            if self.delay_after == Some(self.reads) {
                std::future::pending().await
            };
            let (bytes, gap) = self.chunks.pop_front()?;
            self.reads += 1;
            self.last_gap = gap;
            Some(bytes)
        }
        fn take_discontinuity(&mut self) -> bool {
            std::mem::take(&mut self.last_gap)
        }
        fn stats(&self) -> SourceStats {
            let mut stats = self
                .live_stats
                .as_ref()
                .map(|stats| stats.lock().unwrap().clone())
                .unwrap_or_else(|| self.stats.clone());
            if self.count_reads {
                stats.downloaded += self.reads as u64;
            }
            stats
        }
        fn stats_handle(&self) -> Option<stream_core::StatsHandle> {
            self.live_stats
                .as_ref()
                .map(|stats| Arc::new(MutableStats(stats.clone())) as stream_core::StatsHandle)
        }
        fn metadata(&self) -> StreamMetadata {
            self.metadata.clone()
        }
    }

    struct MutableStats(Arc<std::sync::Mutex<SourceStats>>);
    impl stream_core::StatsReader for MutableStats {
        fn snapshot(&self) -> SourceStats {
            self.0.lock().unwrap().clone()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn live_stats_are_visible_during_pending_startup_and_cancel_cleanly() {
        let stats = Arc::new(std::sync::Mutex::new(SourceStats {
            bitrate: 8192,
            peers: 3,
            ..SourceStats::default()
        }));
        let dropped = Arc::new(AtomicBool::new(false));
        let mut inner = FixtureSource::new(vec![
            (packet(PID, Some(0), false, 1), false),
            (packet(PID, Some(90000), false, 2), false),
        ]);
        inner.live_stats = Some(stats.clone());
        inner.delay_after = Some(2);
        inner.dropped = Some(dropped.clone());
        let buffered =
            StartupBufferedSource::new(Box::new(inner), config(10000, 4096, 30000), None);
        let session = crate::session::Session::<()>::start(buffered, 16);
        let mut subscription = session.subscribe();
        tokio::task::yield_now().await;
        assert_eq!(session.stats().await.bitrate, 8192);
        let snapshot = session.stats().await;
        assert_eq!(snapshot.buffer_ms, 1000);
        assert_eq!(
            snapshot.startup_prebuffer,
            Some(stream_core::StartupPrebufferStats {
                phase: stream_core::StartupPrebufferPhase::Collecting,
                reservoir_ms: 1000,
                target_ms: 10000,
            })
        );
        assert!(matches!(
            subscription.rx.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
        stats.lock().unwrap().peers = 4;
        assert_eq!(session.stats().await.peers, 4);
        drop(session);
        tokio::task::yield_now().await;
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn released_wrapper_updates_sources_without_readers() {
        let mut inner = FixtureSource::new(vec![(Bytes::from_static(b"x"), false)]);
        inner.count_reads = true;
        let mut buffered =
            StartupBufferedSource::new(Box::new(inner), config(0, 4096, 30000), None);
        let reader = buffered.stats_handle().unwrap();
        assert!(buffered.next().await.is_some());
        assert_eq!(reader.snapshot().downloaded, 1);
    }

    #[tokio::test]
    async fn independent_reservoir_stats_decrease_while_draining_and_finish() {
        let mut inner = FixtureSource::new(vec![
            (packet(PID, Some(0), false, 1), false),
            (packet(PID, Some(90000), false, 2), false),
        ]);
        inner.stats.buffer_ms = 19;
        let mut buffered =
            StartupBufferedSource::new(Box::new(inner), config(1000, 4096, 30000), None);
        let reader = buffered
            .stats_handle()
            .expect("independent reservoir reader");
        assert!(buffered.next().await.is_some());
        let snapshot = reader.snapshot();
        assert_eq!(snapshot.buffer_ms, 500);
        assert_eq!(
            snapshot.startup_prebuffer,
            Some(stream_core::StartupPrebufferStats {
                phase: stream_core::StartupPrebufferPhase::Draining,
                reservoir_ms: 500,
                target_ms: 1000,
            })
        );
        assert!(buffered.next().await.is_some());
        assert_eq!(reader.snapshot().buffer_ms, 0);
        assert!(buffered.next().await.is_none());
        let snapshot = reader.snapshot();
        assert_eq!(snapshot.buffer_ms, 19);
        assert_eq!(
            snapshot.startup_prebuffer,
            Some(stream_core::StartupPrebufferStats {
                phase: stream_core::StartupPrebufferPhase::Released,
                reservoir_ms: 0,
                target_ms: 1000,
            })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn startup_stats_discontinuity_removes_the_old_epoch() {
        let mut inner = FixtureSource::new(vec![
            (packet(PID, Some(0), false, 1), false),
            (packet(PID, Some(90000), false, 2), false),
            (packet(PID, Some(900000), false, 3), true),
            (packet(PID, Some(990000), false, 4), false),
        ]);
        inner.delay_after = Some(4);
        let session = crate::session::Session::<()>::start(
            StartupBufferedSource::new(Box::new(inner), config(20000, 4096, 30000), None),
            16,
        );
        tokio::task::yield_now().await;
        assert_eq!(session.stats().await.buffer_ms, 1000);
    }

    fn boxed(chunks: Vec<(Bytes, bool)>) -> Box<dyn TsSource> {
        Box::new(FixtureSource::new(chunks))
    }

    #[tokio::test]
    async fn withholds_until_target_then_releases_exact_bytes_in_order() {
        let source = boxed(vec![
            (packet(PID, Some(0), false, b'a'), false),
            (packet(PID, Some(90_000), false, b'b'), false),
            (packet(PID, Some(180_000), false, b'c'), false),
        ]);
        let mut buffered = StartupBufferedSource::new(source, config(2_000, 4096, 10_000), None);
        assert_eq!(buffered.next().await.unwrap()[20], b'a');
        assert_eq!(buffered.next().await.unwrap()[20], b'b');
        assert_eq!(buffered.next().await.unwrap()[20], b'c');
    }

    #[tokio::test]
    async fn startup_discontinuity_discards_pre_gap_but_runtime_gap_never_regates() {
        let source = boxed(vec![
            (packet(PID, Some(0), false, b'a'), false),
            (packet(PID, Some(45_000), false, b'b'), false),
            (packet(PID, Some(0), false, b'c'), true),
            (packet(PID, Some(90_000), false, b'd'), false),
            (packet(PID, Some(180_000), false, b'e'), false),
            (packet(PID, Some(270_000), false, b'f'), true),
        ]);
        let mut buffered = StartupBufferedSource::new(source, config(1_000, 4096, 10_000), None);
        assert_eq!(buffered.next().await.unwrap()[20], b'c');
        assert!(buffered.take_discontinuity());
        assert_eq!(buffered.next().await.unwrap()[20], b'd');
        assert_eq!(buffered.next().await.unwrap()[20], b'e');
        assert_eq!(buffered.next().await.unwrap()[20], b'f');
        assert!(buffered.take_discontinuity());
    }

    #[tokio::test]
    async fn in_chunk_clock_reset_discards_every_byte_before_reset_packet() {
        let pre_gap_a = packet(PID, Some(0), false, b'a');
        let pre_gap_b = packet(PID, Some(45_000), false, b'b');
        let reset = packet(PID, Some(90_000), true, b'c');
        let post_gap_a = packet(PID, Some(0), false, b'd');
        let post_gap_b = packet(PID, Some(90_000), false, b'e');
        let chunk = [
            pre_gap_a.as_ref(),
            pre_gap_b.as_ref(),
            reset.as_ref(),
            post_gap_a.as_ref(),
            post_gap_b.as_ref(),
        ]
        .concat();
        let expected = [reset.as_ref(), post_gap_a.as_ref(), post_gap_b.as_ref()].concat();
        let mut buffered = StartupBufferedSource::new(
            boxed(vec![(Bytes::from(chunk), false)]),
            config(1_000, 4096, 10_000),
            None,
        );

        assert_eq!(buffered.next().await.unwrap().as_ref(), expected);
    }

    #[tokio::test]
    async fn reset_packet_split_across_chunks_retains_its_prefix_not_pre_gap_bytes() {
        let pre_gap = packet(PID, Some(0), false, b'a');
        let reset = packet(PID, Some(45_000), true, b'b');
        let post_gap_a = packet(PID, Some(0), false, b'c');
        let post_gap_b = packet(PID, Some(90_000), false, b'd');
        let first = [pre_gap.as_ref(), &reset[..73]].concat();
        let second = [&reset[73..], post_gap_a.as_ref(), post_gap_b.as_ref()].concat();
        let mut buffered = StartupBufferedSource::new(
            boxed(vec![
                (Bytes::from(first), false),
                (Bytes::from(second), false),
            ]),
            config(1_000, 4096, 10_000),
            None,
        );

        assert_eq!(buffered.next().await.unwrap().as_ref(), &reset[..73]);
        assert_eq!(
            buffered.next().await.unwrap().as_ref(),
            [&reset[73..], post_gap_a.as_ref(), post_gap_b.as_ref()].concat()
        );
    }

    #[tokio::test]
    async fn zero_target_is_disabled_and_reads_only_one_chunk() {
        let mut buffered = StartupBufferedSource::new(
            boxed(vec![
                (packet(PID, Some(0), false, b'a'), false),
                (packet(PID, Some(90_000), false, b'b'), false),
            ]),
            config(0, 188, 1),
            None,
        );
        assert_eq!(buffered.next().await.unwrap()[20], b'a');
        assert_eq!(
            buffered.stats().startup_prebuffer,
            Some(StartupPrebufferStats {
                phase: StartupPrebufferPhase::Disabled,
                reservoir_ms: 0,
                target_ms: 0,
            })
        );
    }

    #[tokio::test]
    async fn pcr_wrap_and_other_pid_still_reach_target() {
        let modulus = 1_u64 << 33;
        let source = boxed(vec![
            (packet(PID, Some(modulus - 45_000), false, b'a'), false),
            (packet(PID + 1, Some(5_000_000), false, b'x'), false),
            (packet(PID, Some(45_000), false, b'b'), false),
        ]);
        let mut buffered = StartupBufferedSource::new(source, config(1_000, 4096, 10_000), None);
        assert_eq!(buffered.next().await.unwrap()[20], b'a');
        assert_eq!(buffered.next().await.unwrap()[20], b'x');
    }

    #[tokio::test]
    async fn backward_pcr_discards_prior_startup_data() {
        let source = boxed(vec![
            (packet(PID, Some(180_000), false, b'a'), false),
            (packet(PID, Some(90_000), false, b'b'), false),
            (packet(PID, Some(180_000), false, b'c'), false),
            (packet(PID, Some(270_000), false, b'd'), false),
        ]);
        let mut buffered = StartupBufferedSource::new(source, config(1_000, 4096, 10_000), None);
        assert_eq!(buffered.next().await.unwrap()[20], b'b');
    }

    #[test]
    fn sparse_pcrs_count_as_buffered_media() {
        let mut reservoir = StartupReservoir::new(config(6_000, 4096, 10_000), None);
        for step in 0..3 {
            let pcr = step * 2 * 90_000;
            assert_eq!(reservoir.push(packet(PID, Some(pcr), false, b'a')), None);
            assert_eq!(reservoir.duration(), Duration::from_secs(step * 2));
        }
        assert_eq!(
            reservoir.push(packet(PID, Some(6 * 90_000), false, b'a')),
            Some(ReleaseReason::TargetDuration)
        );
    }

    #[test]
    fn forward_pcr_jump_is_not_buffered_media() {
        forward_pcr_jump_adds_nothing(60 * 90_000);
    }

    #[test]
    fn largest_forward_pcr_jump_leaves_the_clock_counting() {
        // Half the PCR range is the longest step the clock takes as forward.
        forward_pcr_jump_adds_nothing(1 << 32);
    }

    fn forward_pcr_jump_adds_nothing(jump: u64) {
        let mut reservoir = StartupReservoir::new(config(2_000, 4096, 10_000), None);
        for (pcr, buffered) in [
            (0, 0),
            (45_000, 500),
            (45_000 + jump, 500),
            (90_000 + jump, 1_000),
            (135_000 + jump, 1_500),
        ] {
            let pcr = pcr % (1 << 33);
            assert_eq!(reservoir.push(packet(PID, Some(pcr), false, b'a')), None);
            assert_eq!(reservoir.duration(), Duration::from_millis(buffered));
        }
        assert_eq!(
            reservoir.push(packet(PID, Some(180_000 + jump), false, b'b')),
            Some(ReleaseReason::TargetDuration)
        );
        // Both sides of the jump are kept, and the drain is measured without it.
        assert_eq!(reservoir.queued_bytes(), 6 * TS_PACKET_LEN);
        for _ in 0..3 {
            reservoir.pop_front();
        }
        assert_eq!(reservoir.duration(), Duration::from_secs(1));
    }

    #[test]
    fn restarted_clock_forgets_an_earlier_pcr_jump() {
        let mut reservoir = StartupReservoir::new(config(2_000, 4096, 10_000), None);
        for pcr in [0, 45_000, 60 * 90_000] {
            assert_eq!(reservoir.push(packet(PID, Some(pcr), false, b'a')), None);
        }
        reservoir.discontinuity();
        for pcr in [0, 90_000] {
            assert_eq!(reservoir.push(packet(PID, Some(pcr), false, b'b')), None);
        }
        assert_eq!(reservoir.duration(), Duration::from_secs(1));
    }

    #[tokio::test]
    async fn late_pcr_and_split_packets_are_timed_without_losing_chunks() {
        let p0 = packet(PID, Some(0), false, b'b');
        let p1 = packet(PID, Some(90_000), false, b'c');
        let source = boxed(vec![
            (packet(PID, None, false, b'a'), false),
            (p0.slice(..91), false),
            (p0.slice(91..), false),
            (p1, false),
        ]);
        let mut buffered = StartupBufferedSource::new(source, config(1_000, 4096, 10_000), None);
        assert_eq!(buffered.next().await.unwrap()[20], b'a');
        assert_eq!(buffered.next().await.unwrap().len(), 91);
        assert_eq!(buffered.next().await.unwrap().len(), 97);
    }

    #[tokio::test]
    async fn bitrate_fallback_sets_queued_duration_and_reaches_target() {
        let source = boxed(vec![
            (Bytes::from(vec![b'a'; 500]), false),
            (Bytes::from(vec![b'b'; 500]), false),
        ]);
        let mut buffered =
            StartupBufferedSource::new(source, config(1_000, 4096, 10_000), Some(1_000));
        let first = buffered.next().await.unwrap();
        assert_eq!(first[0], b'a');
        assert_eq!(buffered.stats().buffer_ms, 500);
    }

    #[test]
    fn no_pcr_duration_uses_descriptor_bytes_per_second() {
        let mut reservoir = StartupReservoir::new(config(1_000, 4096, 10_000), Some(1_000));
        assert_eq!(reservoir.push(Bytes::from(vec![b'a'; 500])), None);
        assert_eq!(reservoir.duration(), Duration::from_millis(500));
        assert_eq!(
            reservoir.push(Bytes::from(vec![b'b'; 500])),
            Some(ReleaseReason::TargetDuration)
        );
        assert_eq!(reservoir.duration(), Duration::from_secs(1));
    }

    #[tokio::test]
    async fn byte_cap_keeps_one_chunk_overhead_then_releases() {
        let source = boxed(vec![
            (Bytes::from(vec![b'a'; 150]), false),
            (Bytes::from(vec![b'b'; 100]), false),
        ]);
        let mut buffered = StartupBufferedSource::new(source, config(10_000, 200, 10_000), None);
        assert_eq!(buffered.next().await.unwrap().len(), 150);
        assert_eq!(buffered.next().await.unwrap().len(), 100);
    }

    #[tokio::test]
    async fn deadline_releases_while_inner_is_stalled() {
        let mut source = FixtureSource::new(vec![(packet(PID, None, false, b'a'), false)]);
        source.delay_after = Some(1);
        let mut buffered =
            StartupBufferedSource::new(Box::new(source), config(10_000, 4096, 10), None);
        assert_eq!(buffered.next().await.unwrap()[20], b'a');
    }

    struct ControlledSource {
        rx: tokio::sync::mpsc::UnboundedReceiver<(Bytes, bool)>,
        discontinuity: bool,
    }

    #[async_trait]
    impl TsSource for ControlledSource {
        async fn next(&mut self) -> Option<Bytes> {
            let (bytes, discontinuity) = self.rx.recv().await?;
            self.discontinuity = discontinuity;
            Some(bytes)
        }
        fn take_discontinuity(&mut self) -> bool {
            std::mem::take(&mut self.discontinuity)
        }
        fn stats(&self) -> SourceStats {
            SourceStats::default()
        }
    }

    fn controlled(
        target_ms: u64,
        timeout_ms: u64,
    ) -> (
        tokio::sync::mpsc::UnboundedSender<(Bytes, bool)>,
        Box<dyn TsSource>,
    ) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let source = ControlledSource {
            rx,
            discontinuity: false,
        };
        (
            tx,
            StartupBufferedSource::new(Box::new(source), config(target_ms, 4096, timeout_ms), None),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn source_gaps_keep_the_absolute_startup_deadline() {
        let (tx, mut buffered) = controlled(30_000, 10_000);
        let retained = packet(PID, Some(0), false, b'c');
        {
            let next = buffered.next();
            tokio::pin!(next);
            assert!(futures::poll!(next.as_mut()).is_pending());
            // Waiting before the first media byte does not count.
            tokio::time::advance(Duration::from_secs(20)).await;
            assert!(futures::poll!(next.as_mut()).is_pending());

            let started = Instant::now();
            tx.send((packet(PID, Some(0), false, b'a'), false)).unwrap();
            assert!(futures::poll!(next.as_mut()).is_pending());
            tokio::time::advance(Duration::from_secs(4)).await;
            tx.send((packet(PID, Some(0), false, b'b'), true)).unwrap();
            assert!(futures::poll!(next.as_mut()).is_pending());
            tokio::time::advance(Duration::from_secs(4)).await;
            tx.send((retained.clone(), true)).unwrap();
            assert!(futures::poll!(next.as_mut()).is_pending());
            tokio::time::advance(Duration::from_millis(1999)).await;
            assert!(futures::poll!(next.as_mut()).is_pending());
            tokio::time::advance(Duration::from_millis(1)).await;
            // Two gaps discarded earlier media but not the elapsed wait.
            assert_eq!(next.await, Some(retained));
            assert_eq!(Instant::now() - started, Duration::from_secs(10));
        }
        assert!(buffered.take_discontinuity());
        assert!(!buffered.take_discontinuity());

        // Later media passes through at once, without regating.
        let bytes = packet(PID, Some(90_000), false, b'd');
        tx.send((bytes.clone(), false)).unwrap();
        let before = Instant::now();
        assert_eq!(buffered.next().await, Some(bytes));
        assert_eq!(Instant::now(), before);
        assert!(!buffered.take_discontinuity());
        drop(tx);
        assert!(buffered.next().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn empty_startup_burst_waits_for_first_media_byte_without_queueing() {
        let (tx, mut buffered) = controlled(30_000, 10_000);
        let bytes = packet(PID, Some(0), false, b'a');
        {
            let next = buffered.next();
            tokio::pin!(next);
            for _ in 0..16 {
                tx.send((Bytes::new(), false)).unwrap();
                // Each empty read yields cooperatively.
                assert!(futures::poll!(next.as_mut()).is_pending());
            }
            tokio::time::advance(Duration::from_secs(20)).await;
            assert!(futures::poll!(next.as_mut()).is_pending());
            let first_byte = Instant::now();
            tx.send((bytes.clone(), false)).unwrap();
            assert!(futures::poll!(next.as_mut()).is_pending());
            tokio::time::advance(Duration::from_secs(10)).await;
            assert_eq!(next.await, Some(bytes));
            assert_eq!(Instant::now() - first_byte, Duration::from_secs(10));
        }
        assert!(!buffered.take_discontinuity());
    }

    #[tokio::test(start_paused = true)]
    async fn released_pass_through_skips_empty_reads_and_keeps_their_gap() {
        let first = packet(PID, None, false, b'a');
        let after_gap = packet(PID, None, false, b'b');
        let mut source = StartupBufferedSource::new(
            boxed(vec![
                (first.clone(), false),
                (Bytes::new(), true),
                (Bytes::new(), false),
                (after_gap.clone(), false),
            ]),
            config(0, 4096, 500),
            None,
        );
        assert_eq!(source.next().await.unwrap(), first);
        assert!(!source.take_discontinuity());
        assert_eq!(source.next().await.unwrap(), after_gap);
        assert!(
            source.take_discontinuity(),
            "the empty read's gap marks the payload"
        );
        assert!(!source.take_discontinuity());
        assert!(source.next().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn ready_empty_burst_does_not_starve_the_existing_media_deadline() {
        let first = packet(PID, None, false, b'a');
        let mut chunks = vec![(first.clone(), false)];
        chunks.extend(vec![(Bytes::new(), false); 64]);
        chunks.push((packet(PID, None, false, b'b'), false));
        let mut inner = FixtureSource::new(chunks);
        inner.count_reads = true;
        let mut source =
            StartupBufferedSource::new(Box::new(inner), config(1_000, 4096, 500), None);
        let stats = source.stats_handle().unwrap();
        let mut pending = Box::pin(source.next());

        assert!(futures::poll!(pending.as_mut()).is_pending());
        assert_eq!(
            stats.snapshot().downloaded,
            2,
            "one media and one empty read per poll"
        );
        tokio::time::advance(Duration::from_millis(500)).await;
        assert_eq!(pending.await.unwrap(), first);
        assert_eq!(stats.snapshot().downloaded, 2);
        assert_eq!(source.next().await.unwrap()[20], b'b');
    }

    #[tokio::test(start_paused = true)]
    async fn expired_deadline_drains_retained_media_before_a_ready_source_gap() {
        let first = packet(PID, None, false, b'a');
        let after_gap = packet(PID, None, false, b'b');
        let mut inner = FixtureSource::new(vec![
            (first.clone(), false),
            (Bytes::new(), false),
            (after_gap.clone(), true),
        ]);
        inner.count_reads = true;
        let mut source =
            StartupBufferedSource::new(Box::new(inner), config(1_000, 4096, 500), None);
        let stats = source.stats_handle().unwrap();
        let mut pending = Box::pin(source.next());
        assert!(futures::poll!(pending.as_mut()).is_pending());
        assert_eq!(stats.snapshot().downloaded, 2);

        tokio::time::advance(Duration::from_millis(500)).await;
        assert_eq!(pending.await.unwrap(), first);
        assert_eq!(
            stats.snapshot().downloaded,
            2,
            "the gap was not consumed early"
        );
        assert!(!source.take_discontinuity());
        assert_eq!(source.next().await.unwrap(), after_gap);
        assert_eq!(stats.snapshot().downloaded, 3);
        assert!(source.take_discontinuity());
        assert!(!source.take_discontinuity());
        assert!(source.next().await.is_none());
    }

    fn live_position(pos: u64, last: u64) -> Arc<std::sync::Mutex<SourceStats>> {
        delivery_position(pos, pos, last)
    }

    fn delivery_position(
        pos: u64,
        delivered: u64,
        last: u64,
    ) -> Arc<std::sync::Mutex<SourceStats>> {
        Arc::new(std::sync::Mutex::new(SourceStats {
            livepos: Some(stream_core::LivePositionStats {
                pos: Some(pos),
                delivered: Some(delivered),
                last: Some(last),
                ..Default::default()
            }),
            ..SourceStats::default()
        }))
    }

    /// Two media packets one second apart, then a source that never yields again.
    fn short_live_backlog(stats: &Arc<std::sync::Mutex<SourceStats>>) -> Box<dyn TsSource> {
        let mut inner = FixtureSource::new(vec![
            (packet(PID, Some(0), false, b'a'), false),
            (packet(PID, Some(90_000), false, b'b'), false),
        ]);
        inner.live_stats = Some(stats.clone());
        inner.delay_after = Some(2);
        Box::new(inner)
    }

    #[tokio::test(start_paused = true)]
    async fn exhausted_live_backlog_releases_without_waiting_for_target_or_deadline() {
        let stats = live_position(10, 10);
        let mut buffered = StartupBufferedSource::new(
            short_live_backlog(&stats),
            config(30_000, 1 << 20, 15_000),
            None,
        );
        let started = Instant::now();
        assert_eq!(buffered.next().await.unwrap()[20], b'a');
        assert_eq!(buffered.next().await.unwrap()[20], b'b');
        assert!(Instant::now() - started < Duration::from_millis(500));
    }

    #[tokio::test(start_paused = true)]
    async fn ready_media_behind_an_exhausted_position_still_reaches_the_target() {
        let stats = live_position(10, 10);
        let mut inner = FixtureSource::new(vec![
            (packet(PID, Some(0), false, b'a'), false),
            (packet(PID, Some(90_000), false, b'b'), false),
            (packet(PID, Some(2 * 90_000), false, b'c'), false),
        ]);
        inner.live_stats = Some(stats.clone());
        inner.delay_after = Some(3);
        let mut buffered =
            StartupBufferedSource::new(Box::new(inner), config(2_000, 1 << 20, 15_000), None);
        assert_eq!(buffered.next().await.unwrap()[20], b'a');
        // Released with all three packets queued: two remain, two thirds of the 2 s
        // release duration. Releasing before the ready reads would leave nothing queued.
        assert_eq!(buffered.stats().buffer_ms, 1_333);
        assert_eq!(buffered.next().await.unwrap()[20], b'b');
        assert_eq!(buffered.next().await.unwrap()[20], b'c');
    }

    #[tokio::test(start_paused = true)]
    async fn media_held_in_the_session_keeps_the_deadline() {
        // Reassembly reached the head, but output is still held before the channel.
        let stats = delivery_position(10, 8, 10);
        let mut buffered = StartupBufferedSource::new(
            short_live_backlog(&stats),
            config(30_000, 1 << 20, 15_000),
            None,
        );
        let started = Instant::now();
        assert_eq!(buffered.next().await.unwrap()[20], b'a');
        assert_eq!(Instant::now() - started, Duration::from_secs(15));
    }

    #[tokio::test(start_paused = true)]
    async fn outstanding_live_backlog_keeps_the_deadline() {
        let stats = live_position(5, 10);
        let mut buffered = StartupBufferedSource::new(
            short_live_backlog(&stats),
            config(30_000, 1 << 20, 15_000),
            None,
        );
        let started = Instant::now();
        assert_eq!(buffered.next().await.unwrap()[20], b'a');
        assert_eq!(Instant::now() - started, Duration::from_secs(15));
    }

    #[tokio::test(start_paused = true)]
    async fn backlog_exhaustion_published_after_the_last_chunk_releases_on_recheck() {
        let stats = live_position(5, 10);
        let mut buffered = StartupBufferedSource::new(
            short_live_backlog(&stats),
            config(30_000, 1 << 20, 15_000),
            None,
        );
        let started = Instant::now();
        let next = buffered.next();
        tokio::pin!(next);
        assert!(futures::poll!(next.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(futures::poll!(next.as_mut()).is_pending());
        {
            let mut stats = stats.lock().unwrap();
            let position = stats.livepos.as_mut().unwrap();
            position.pos = Some(11);
            position.delivered = Some(11);
        }
        assert_eq!(next.await.unwrap()[20], b'a');
        let waited = Instant::now() - started;
        assert!(
            waited <= Duration::from_secs(2) + BACKLOG_RECHECK,
            "{waited:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn sources_without_live_position_keep_the_deadline() {
        let mut inner = FixtureSource::new(vec![(packet(PID, Some(0), false, b'a'), false)]);
        inner.delay_after = Some(1);
        let mut buffered =
            StartupBufferedSource::new(Box::new(inner), config(30_000, 1 << 20, 15_000), None);
        let started = Instant::now();
        assert_eq!(buffered.next().await.unwrap()[20], b'a');
        assert_eq!(Instant::now() - started, Duration::from_secs(15));
    }

    #[test]
    fn exhausted_backlog_never_releases_an_empty_reservoir() {
        let mut reservoir = StartupReservoir::new(config(30_000, 4096, 15_000), None);
        assert!(reservoir.backlog_exhausted().is_none());
        assert!(reservoir.push(Bytes::new()).is_none());
        assert!(reservoir.backlog_exhausted().is_none());
        assert!(reservoir.push(packet(PID, Some(0), false, b'a')).is_none());
        assert_eq!(
            reservoir.backlog_exhausted(),
            Some(ReleaseReason::BacklogExhausted)
        );
    }

    #[test]
    fn caught_up_requires_only_the_head_piece_outstanding() {
        let at = |pos, delivered, last| SourceStats {
            livepos: Some(stream_core::LivePositionStats {
                pos,
                delivered,
                last,
                ..Default::default()
            }),
            ..SourceStats::default()
        };
        assert!(!live_backlog_exhausted(&SourceStats::default()));
        assert!(!live_backlog_exhausted(&at(Some(9), Some(9), Some(10))));
        assert!(live_backlog_exhausted(&at(Some(10), Some(10), Some(10))));
        assert!(live_backlog_exhausted(&at(Some(11), Some(11), Some(10))));
        assert!(!live_backlog_exhausted(&at(None, None, Some(10))));
        assert!(!live_backlog_exhausted(&at(Some(10), Some(10), None)));
        // The reassembler cursor alone is not delivery.
        assert!(!live_backlog_exhausted(&at(Some(10), Some(9), Some(10))));
        assert!(!live_backlog_exhausted(&at(Some(10), None, Some(10))));
    }

    #[tokio::test]
    async fn eof_drains_collected_chunks() {
        let mut buffered = StartupBufferedSource::new(
            boxed(vec![(packet(PID, None, false, b'a'), false)]),
            config(10_000, 4096, 10_000),
            None,
        );
        assert_eq!(buffered.next().await.unwrap()[20], b'a');
        assert!(buffered.next().await.is_none());
    }

    #[test]
    fn reservoir_never_exceeds_cap_plus_one_chunk() {
        let mut reservoir = StartupReservoir::new(config(10_000, 200, 10_000), None);
        assert!(reservoir.push(Bytes::from(vec![0; 150])).is_none());
        assert_eq!(
            reservoir.push(Bytes::from(vec![0; 100])),
            Some(ReleaseReason::ByteLimit)
        );
        assert_eq!(reservoir.queued_bytes(), 250);
        assert!(reservoir.push(Bytes::from(vec![0; 100])).is_some());
        assert_eq!(reservoir.queued_bytes(), 250);
    }

    #[test]
    fn release_event_reports_reason_duration_and_queued_bytes() {
        assert_eq!(
            release_event(ReleaseReason::TargetDuration, Duration::from_millis(20_125), 42_000),
            "[prebuffer] startup buffer released: reason=TargetDuration duration_ms=20125 queued_bytes=42000"
        );
    }

    #[tokio::test]
    async fn delegates_metadata_stats_and_drop() {
        let dropped = Arc::new(AtomicBool::new(false));
        let mut source = FixtureSource::new(vec![(Bytes::from_static(b"x"), false)]);
        source.stats = SourceStats {
            peers: 3,
            bitrate: 7,
            downloaded: 11,
            ..SourceStats::default()
        };
        source.dropped = Some(dropped.clone());
        let mut buffered =
            StartupBufferedSource::new(Box::new(source), config(10_000, 4096, 10_000), Some(8));
        assert_eq!(buffered.stats().peers, 3);
        assert_eq!(buffered.metadata(), StreamMetadata::default());
        assert_eq!(buffered.next().await.unwrap(), Bytes::from_static(b"x"));
        drop(buffered);
        assert!(dropped.load(Ordering::SeqCst));
    }
}

#[cfg(test)]
mod scan_tests;
