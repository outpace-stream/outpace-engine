//! Live HLS packaging and playlist state over a session's TS ring.
//!
//! [`HlsPackager`] consumes [`crate::session::StreamSession`] events in a background task,
//! tracks PCR timing and discontinuities, and owns startup readiness, the retained segment
//! window, and live playlist rendering. It uses [`media::mpegts::SelectedPcrClock`] and
//! [`media::mpegts::VideoAccessPointState`] for pure media analysis. Segments carry cached
//! PAT/PMT tables and prefer video access points or AAC PES starts for audio-only programs.
//! Before the duration target, the packet ceiling can cut at a buffered access point with
//! elapsed PCR time, or discard the incomplete run. Once the target is reached, the ceiling
//! can force a mid-GOP continuation.
//!
//! [`crate::manager`] manages shared packagers and session lifecycle. [`crate::http`] handles
//! HTTP playlist and segment requests, using this module's readiness and media accessors.
//! [`VodHlsLayout`] separately describes the static segment geometry and playlist for VOD.

use crate::config::{HlsConfig, HlsHistoryConfig};
use crate::history::{HistoryBudget, HistoryEntry, HistoryStore};
pub use crate::history::{HlsHistoryError, HlsHistorySnapshot, HlsHistoryStatus};
use crate::session::{StreamEvent, StreamSession};
use bytes::Bytes;
use media::audio::{AudioLanguage, AudioPreference, LiveAudioSelection};
use media::mpegts::{
    ts_pid, ts_timing, ClockObservation, SelectedPcrClock, TsTiming, VideoAccessPointState,
};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TS_PACKET: usize = 188;
/// Spare capacity worth an exact-size copy when a finished segment is retained.
const SEGMENT_COMPACTION_MIN_SAVINGS: usize = 256 * 1024;
#[cfg(test)]
const PCR_MODULUS: u64 = 1 << 33;
const SDT_PID: u16 = 0x0011;

/// A monotonically increasing token fencing writes from retired workers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct GenerationId(pub u64);

pub use crate::audio_normalize::{Failure as HlsFailure, State as HlsStatus};

/// How a preferred audio language maps onto a packager's current native audio selection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AudioChoice {
    /// No usable PMT has been observed yet.
    Pending,
    /// The language selects the same track as the default (or nothing matches).
    Default,
    /// The language selects a different elementary stream.
    Track(u16),
}

pub struct HlsPackager {
    state: Mutex<HlsState>,
    ready: tokio::sync::Notify,
    /// Hard packet ceiling for every segment. PCR/random-access timing may cut earlier, but never
    /// later, so configuration-time retained-memory calculations match the runtime invariant.
    max_segment_bytes: usize,
    /// Number of segments retained in the sliding window.
    window: usize,
    /// Requested segment duration (seconds).
    seg_duration: f32,
    /// Number of completed segments required before advertising startup readiness.
    startup_segments: usize,
    startup_timeout: Duration,
}

struct HlsState {
    generation: GenerationId,
    status: HlsStatus,
    deadline: Option<tokio::time::Instant>,
    // Keep this across generation changes, even when consecutive gaps interrupt recovery.
    startup_complete: bool,
    replay_pending: bool,
    replay_deadline: Option<tokio::time::Instant>,
    strict: bool,
    source_generation: bool,
    generation_segments: usize,
    // The owner already announced this generation. An opening mux marker must
    // not discard its freshly validated prefix; expire at accepted access point.
    generation_opening: bool,
    audio: LiveAudioSelection,
    /// One source packet staged before filtering, outside the bounded segment buffer.
    input: Vec<u8>,
    /// Sequence number of the first retained segment.
    media_seq: u64,
    discontinuity_sequence: u64,
    segments: VecDeque<HlsSegment>,
    /// Optional bounded retained replay, sharing completed segment allocations.
    history: HistoryStore,
    cur: Vec<u8>,
    scanned_packets: usize,
    clock: SelectedPcrClock,
    /// Selected PCR retained only to rebase the clock at a segment boundary.
    boundary_timing: Option<TsTiming>,
    /// Latest internal access point with positive elapsed PCR time.
    buffered_access_point: Option<BufferedAccessPoint>,
    max_segment_duration: f32,
    discontinuity_pending: bool,
    /// A provider recovery announces its boundary out of band and also marks the first resumed
    /// access point in band. Consume that marker as confirmation instead of resetting twice.
    deduplicate_source_marker: bool,
    last_access: Option<Instant>,
    access: VideoAccessPointState,
    awaiting_access_point: bool,
    /// The current run starts at an access point with fresh tables and can begin a replay.
    /// A forced byte-ceiling continuation can start between access points.
    independent_start: bool,
    /// Set when `access` carries a title, so upstream SDT-PID packets must be dropped from
    /// segment bodies to avoid duplicating (or conflicting with) our synthesized SDT.
    filter_sdt: bool,
    /// The source reached EOF: the retained segments are final and the playlist is closed.
    ended: bool,
}

struct HlsSegment {
    bytes: Bytes,
    duration: f32,
    discontinuity: bool,
}

struct BufferedAccessPoint {
    offset: usize,
    duration: f32,
    timing: TsTiming,
}

impl HlsPackager {
    fn new(config: HlsConfig, service_name: Option<String>) -> Arc<HlsPackager> {
        let seg_packets = config.segment_packets.max(3);
        let max_segment_bytes = seg_packets
            .checked_mul(TS_PACKET)
            .expect("HLS config must be validated before packager construction");
        let mut access = VideoAccessPointState::with_service_name(service_name);
        let mut filter_sdt = access.has_service_name();
        // The injected SDT costs one extra prefix packet, so a titled segment must fit
        // [PAT][PMT][SDT] (3) plus a keyframe = 4 packets. If the configured ceiling can't hold
        // that, serve this stream WITHOUT the title SDT rather than stalling every segment forever.
        if filter_sdt && seg_packets < 4 {
            crate::alog!(
                "[hls] segment ceiling too small ({seg_packets} packets) for SDT service_name; \
                 serving without title SDT (needs >= 4 packets)"
            );
            access = VideoAccessPointState::new();
            filter_sdt = false;
        }
        access.enable_mpeg2();
        Arc::new(HlsPackager {
            state: Mutex::new(HlsState {
                generation: GenerationId(0),
                status: HlsStatus::Starting,
                deadline: None,
                startup_complete: false,
                replay_pending: false,
                replay_deadline: None,
                strict: false,
                source_generation: false,
                generation_segments: 0,
                generation_opening: false,
                audio: LiveAudioSelection::default(),
                input: Vec::with_capacity(TS_PACKET),
                media_seq: 0,
                discontinuity_sequence: 0,
                segments: VecDeque::new(),
                history: HistoryStore::disabled(),
                cur: Vec::new(),
                scanned_packets: 0,
                clock: SelectedPcrClock::new(),
                boundary_timing: None,
                buffered_access_point: None,
                max_segment_duration: config.segment_duration_secs(),
                discontinuity_pending: false,
                deduplicate_source_marker: false,
                last_access: None,
                access,
                awaiting_access_point: true,
                independent_start: false,
                filter_sdt,
                ended: false,
            }),
            ready: tokio::sync::Notify::new(),
            max_segment_bytes,
            window: config.window_segments.max(1),
            seg_duration: config.segment_duration_secs(),
            startup_segments: config.startup_segments.max(1),
            startup_timeout: Duration::from_millis(config.startup_timeout_ms),
        })
    }

    /// Create readable media state only; the manager separately owns its worker.
    pub fn create(session: &StreamSession, config: HlsConfig, strict: bool) -> Arc<Self> {
        let media = Self::new(config, session.metadata().title.clone());
        {
            let mut st = media.state.lock().unwrap();
            st.strict = strict;
            st.generation_opening = strict;
            if strict {
                st.access.enable_mpeg2();
            }
            if strict || session.playback_state().is_some() {
                st.access.preserve_transport_identity();
            }
            st.deadline = Some(tokio::time::Instant::now() + media.startup_timeout);
        }
        media
    }

    /// Like [`Self::create`], also retaining bounded replay history charged to `budget`.
    pub(crate) fn create_with_history(
        session: &StreamSession,
        config: HlsConfig,
        strict: bool,
        history: HlsHistoryConfig,
        budget: HistoryBudget,
    ) -> Arc<Self> {
        let media = Self::create(session, config, strict);
        media.state.lock().unwrap().history = HistoryStore::new(history, budget);
        media
    }

    /// Whether this packager's worker converts its audio: it was created strict, and only the
    /// conversion worker opens generations, which also make it strict.
    pub(crate) fn audio_converted(&self) -> bool {
        self.state.lock().unwrap().strict
    }

    /// Make this packager carry exactly the audio elementary stream `pid`, for an audio-language
    /// variant. Call before its worker starts; the choice survives every later table reset. If
    /// current tables stop offering `pid` as a recognized audio track, the packager fails
    /// ([`HlsFailure::Unsupported`]) instead of carrying another track.
    pub(crate) fn set_audio_track(&self, pid: u16) {
        self.state.lock().unwrap().audio =
            LiveAudioSelection::with_preference(AudioPreference::Track(pid));
    }

    /// Resolve `language` against the currently observed PMT. A stopped, failed or ended
    /// packager will never learn tables again, so it reports [`AudioChoice::Default`].
    pub(crate) fn audio_choice(&self, language: AudioLanguage) -> AudioChoice {
        let st = self.state.lock().unwrap();
        if st.ended || matches!(st.status, HlsStatus::Stopped | HlsStatus::Failed(_)) {
            return AudioChoice::Default;
        }
        match (
            st.audio.selection_for(Some(language)),
            st.audio.selection_for(None),
        ) {
            (Some(Some(pid)), Some(default)) if Some(pid) != default => AudioChoice::Track(pid),
            (Some(_), Some(_)) => AudioChoice::Default,
            _ => AudioChoice::Pending,
        }
    }

    /// Wait (bounded by `timeout`) until `language` resolves; a timeout means the default.
    pub(crate) async fn wait_audio_choice(
        &self,
        language: AudioLanguage,
        timeout: Duration,
    ) -> AudioChoice {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.ready.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self.audio_choice(language) {
                AudioChoice::Pending => {}
                choice => return choice,
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return match self.audio_choice(language) {
                    AudioChoice::Pending => AudioChoice::Default,
                    choice => choice,
                };
            }
        }
    }

    /// Retained replay history, on this packager's media-duration timeline.
    pub fn history_status(&self) -> HlsHistoryStatus {
        self.state.lock().unwrap().history.status(Instant::now())
    }

    /// Prepare an immutable replay starting at least `back` behind the completed head.
    /// Preparation never changes any viewer.
    pub fn prepare_history(&self, back: Duration) -> Result<HlsHistorySnapshot, HlsHistoryError> {
        self.state
            .lock()
            .unwrap()
            .history
            .prepare(back, Instant::now())
    }

    /// Prepare replay at an absolute retained-media position, not a UTC timestamp.
    pub fn prepare_history_at(
        &self,
        position_ms: u64,
    ) -> Result<HlsHistorySnapshot, HlsHistoryError> {
        self.state
            .lock()
            .unwrap()
            .history
            .prepare_at(position_ms, Instant::now())
    }

    /// Render a prepared replay as a finite VOD playlist, or report that it is gone.
    pub fn history_playlist(
        &self,
        view: &HlsHistorySnapshot,
        prefix: &str,
    ) -> Result<String, HlsHistoryError> {
        self.state
            .lock()
            .unwrap()
            .history
            .playlist(view, prefix, Instant::now())
    }

    /// Fetch one retained segment of a prepared replay. Never falls back to live media.
    pub fn history_segment(
        &self,
        view: &HlsHistorySnapshot,
        seq: u64,
    ) -> Result<Bytes, HlsHistoryError> {
        self.state
            .lock()
            .unwrap()
            .history
            .segment(view, seq, Instant::now())
    }

    /// Fence old output and reset only incomplete media. Completed sequences remain readable.
    pub fn begin_generation(
        &self,
        generation: GenerationId,
        deadline: tokio::time::Instant,
        recovering: bool,
    ) {
        let mut st = self.state.lock().unwrap();
        if matches!(st.status, HlsStatus::Stopped | HlsStatus::Failed(_))
            || st.ended
            || generation <= st.generation
        {
            return;
        }
        st.generation = generation;
        st.strict = true;
        st.access.enable_mpeg2();
        st.access.preserve_transport_identity();
        st.deadline = Some(deadline);
        st.status = if recovering {
            HlsStatus::Recovering
        } else {
            HlsStatus::Starting
        };
        st.generation_segments = 0;
        Self::reset_partial(&mut st, false);
        st.generation_opening = true;
        st.discontinuity_pending = recovering;
        self.ready.notify_waiters();
    }

    pub fn feed_generation(&self, generation: GenerationId, data: &[u8]) {
        let mut st = self.state.lock().unwrap();
        if generation != st.generation
            || matches!(st.status, HlsStatus::Stopped | HlsStatus::Failed(_))
        {
            return;
        }
        self.feed_locked(&mut st, data);
    }

    pub fn fail_generation(&self, generation: GenerationId, reason: HlsFailure) {
        let mut st = self.state.lock().unwrap();
        if generation == st.generation
            && !matches!(st.status, HlsStatus::Stopped | HlsStatus::Failed(_))
        {
            st.status = HlsStatus::Failed(reason);
            Self::reset_partial(&mut st, false);
            self.ready.notify_waiters();
        }
    }

    pub fn stop(&self) {
        let mut st = self.state.lock().unwrap();
        st.status = HlsStatus::Stopped;
        Self::reset_partial(&mut st, false);
        self.ready.notify_waiters();
    }

    /// The source ended: keep completed segments as a closed (`#EXT-X-ENDLIST`) playlist and
    /// drop the incomplete tail. Media that was never published ends as `Stopped`. A reported
    /// failure or an explicit stop that won the race with EOF is left untouched.
    pub(crate) fn finish(&self) {
        let mut st = self.state.lock().unwrap();
        self.expire(&mut st);
        if matches!(st.status, HlsStatus::Stopped | HlsStatus::Failed(_)) {
            return;
        }
        st.ended = true;
        Self::reset_partial(&mut st, false);
        st.status = match st.status {
            HlsStatus::Ready => HlsStatus::Ready,
            // No more segments can arrive to reopen the playlist after the gap.
            // Completed segments are final.
            HlsStatus::Recovering if !st.segments.is_empty() => HlsStatus::Ready,
            _ => HlsStatus::Stopped,
        };
        self.ready.notify_waiters();
    }

    pub fn status(&self) -> HlsStatus {
        let mut st = self.state.lock().unwrap();
        self.expire(&mut st);
        st.status
    }

    /// Only the first playlist waits for replay. Start its extra budget when a
    /// complete playlist first exists, so short history costs no additional wait.
    pub(crate) fn start_replay(&self, pending: bool) {
        self.state.lock().unwrap().replay_pending = pending;
    }

    pub(crate) fn finish_replay(&self) {
        let mut st = self.state.lock().unwrap();
        self.expire(&mut st);
        st.replay_pending = false;
        st.replay_deadline = None;
        self.publish_if_ready(&mut st);
    }

    fn publish_if_ready(&self, st: &mut HlsState) {
        if !matches!(st.status, HlsStatus::Starting | HlsStatus::Recovering) {
            return;
        }
        let count = if st.strict || st.source_generation {
            st.generation_segments
        } else {
            st.segments.len()
        };
        let resumed = st.status == HlsStatus::Recovering && st.startup_complete;
        if !resumed && count < self.startup_segments {
            return;
        }
        if !st.startup_complete && st.replay_pending {
            if st.replay_deadline.is_none() {
                st.replay_deadline = Some(tokio::time::Instant::now() + Duration::from_millis(500));
                self.ready.notify_waiters();
            }
            return;
        }
        st.startup_complete = true;
        st.status = HlsStatus::Ready;
        self.ready.notify_waiters();
    }

    fn expire(&self, st: &mut HlsState) {
        let startup_deadline = st.deadline.filter(|_| {
            (st.strict || st.source_generation)
                && matches!(st.status, HlsStatus::Starting | HlsStatus::Recovering)
        });
        if startup_deadline.is_none() && st.replay_deadline.is_none() {
            return;
        }
        let now = tokio::time::Instant::now();
        let startup_expired = startup_deadline.is_some_and(|deadline| now >= deadline);
        // Replay is optional once this generation has enough segments. Recheck
        // the count before failing startup, even if both timers elapsed together.
        if st
            .replay_deadline
            .is_some_and(|d| now >= d || startup_expired)
        {
            st.replay_pending = false;
            st.replay_deadline = None;
            crate::alog!("[hls] startup ring replay wait expired");
            self.publish_if_ready(st);
        }
        if startup_expired && matches!(st.status, HlsStatus::Starting | HlsStatus::Recovering) {
            st.status = HlsStatus::Failed(HlsFailure::Deadline);
            self.ready.notify_waiters();
        }
    }

    pub fn playlist_snapshot(
        &self,
        prefix: &str,
        native_access: bool,
    ) -> Result<String, HlsStatus> {
        let mut st = self.state.lock().unwrap();
        self.expire(&mut st);
        if st.status != HlsStatus::Ready {
            return Err(st.status);
        }
        if native_access {
            st.last_access = Some(crate::session::monotonic_now());
        }
        Ok(Self::render_playlist(&st, prefix))
    }

    pub async fn wait_available(&self, timeout: Duration) -> HlsStatus {
        let request_deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.ready.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let (status, deadline) = {
                let mut st = self.state.lock().unwrap();
                self.expire(&mut st);
                (
                    st.status,
                    st.replay_deadline
                        .into_iter()
                        .chain(st.deadline.filter(|_| st.strict || st.source_generation))
                        .min(),
                )
            };
            if !matches!(status, HlsStatus::Starting | HlsStatus::Recovering) {
                return status;
            }
            let until = deadline.map_or(request_deadline, |d| d.min(request_deadline));
            if tokio::time::timeout_at(until, notified).await.is_err() && until == request_deadline
            {
                return self.status();
            }
        }
    }

    // Source generation identity is carried on each media chunk. The watch only
    // controls availability: it can coalesce and must never relabel queued bytes.
    fn observe_source_generation(&self, generation: u64) {
        let mut st = self.state.lock().unwrap();
        st.source_generation = true;
        if GenerationId(generation) <= st.generation
            || matches!(st.status, HlsStatus::Failed(_) | HlsStatus::Stopped)
        {
            return;
        }
        let was_ready = st.status == HlsStatus::Ready;
        st.generation = GenerationId(generation);
        if was_ready || st.deadline.is_none() {
            st.deadline = Some(tokio::time::Instant::now() + self.startup_timeout);
        }
        st.status = if generation > 1 {
            HlsStatus::Recovering
        } else {
            HlsStatus::Starting
        };
        st.generation_segments = 0;
        Self::reset_partial(&mut st, false);
        st.generation_opening = true;
        st.discontinuity_pending = generation > 1;
        // Do not switch strict output policy: native audio selection still applies.
        self.ready.notify_waiters();
    }

    pub(crate) async fn run_native(
        self: Arc<Self>,
        rx: impl Into<crate::session::Events>,
        mut cancel: tokio::sync::watch::Receiver<bool>,
        mut source_state: Option<crate::audio_normalize::PlaybackStateHandle>,
    ) {
        use tokio::sync::broadcast::error::RecvError;
        let mut rx = rx.into();
        let mut replay = !rx.replay_complete();
        fn source_failure(
            state: &Option<crate::audio_normalize::PlaybackStateHandle>,
        ) -> Option<HlsFailure> {
            match state.as_ref()?.snapshot().phase {
                crate::audio_normalize::PlaybackPhase::Failed(reason) => Some(reason),
                _ => None,
            }
        }
        loop {
            if let Some(state) = &source_state {
                self.observe_source_generation(state.snapshot().generation);
            }
            if let Some(reason) = source_failure(&source_state) {
                let generation = self.state.lock().unwrap().generation;
                self.fail_generation(generation, reason);
                return;
            }
            tokio::select! {
                biased;
                _ = cancel.changed() => { if *cancel.borrow() { break; } }
                _ = async {
                    match source_state.as_mut() {
                        Some(state) if !state.is_closed() => { let _ = state.changed().await; },
                        _ => std::future::pending().await,
                    }
                } => continue,
                event = rx.recv() => match event {
                    Ok(StreamEvent::Data(chunk)) => {
                        if source_state.is_none() { self.feed(&chunk); }
                    }
                    Ok(StreamEvent::NormalizedData { bytes, generation }) => {
                        if let Some(state) = &source_state {
                            self.observe_source_generation(state.snapshot().generation);
                            self.feed_generation(GenerationId(generation), &bytes);
                        }
                    }
                    Ok(StreamEvent::Discontinuity) => self.discontinuity(),
                    Err(RecvError::Lagged(_)) => self.receiver_lag(),
                    Err(RecvError::Closed) => {
                        self.finish_source(&source_state);
                        return;
                    }
                }
            }
            if replay && rx.replay_complete() {
                replay = false;
                self.finish_replay();
            }
        }
        // A failure published before source EOF must survive that simultaneous close.
        if let Some(reason) = source_failure(&source_state) {
            let generation = self.state.lock().unwrap().generation;
            self.fail_generation(generation, reason);
        } else {
            self.stop();
        }
    }

    /// Drop media accumulated before a known gap and mark the first complete segment after it.
    fn discontinuity(&self) {
        self.reset_for_gap(true);
    }

    /// Receiver lag has no paired in-band marker contract, so any later transport marker remains
    /// an independent discontinuity and must take the normal reset path.
    fn receiver_lag(&self) {
        self.reset_for_gap(false);
    }

    fn finish_source(&self, source: &Option<crate::audio_normalize::PlaybackStateHandle>) {
        if let Some(crate::audio_normalize::PlaybackPhase::Failed(reason)) =
            source.as_ref().map(|source| source.snapshot().phase)
        {
            let generation = self.state.lock().unwrap().generation;
            self.fail_generation(generation, reason);
        } else {
            self.finish();
        }
    }

    fn reset_for_gap(&self, deduplicate_source_marker: bool) {
        let mut st = self.state.lock().unwrap();
        Self::reset_partial(&mut st, deduplicate_source_marker);
    }

    fn reset_partial(st: &mut HlsState, deduplicate_source_marker: bool) {
        st.generation_opening = false;
        st.cur.clear();
        st.scanned_packets = 0;
        st.clock.reset();
        st.boundary_timing = None;
        st.buffered_access_point = None;
        st.discontinuity_pending = true;
        st.deduplicate_source_marker = deduplicate_source_marker;
        st.access.reset();
        st.audio.reset();
        st.input.clear();
        st.awaiting_access_point = true;
        st.independent_start = false;
    }

    /// [`Self::feed`] for tests outside this module.
    #[cfg(test)]
    pub(crate) fn feed_for_test(&self, data: &[u8]) {
        self.feed(data);
    }

    /// Append contiguous TS bytes, emitting PCR-timed, preferably random-access-aligned segments.
    fn feed(&self, data: &[u8]) {
        let mut st = self.state.lock().unwrap();
        if matches!(st.status, HlsStatus::Stopped | HlsStatus::Failed(_)) {
            return;
        }
        self.feed_locked(&mut st, data);
    }

    fn feed_locked(&self, st: &mut HlsState, data: &[u8]) {
        self.expire(st);
        if matches!(st.status, HlsStatus::Stopped | HlsStatus::Failed(_)) || st.ended {
            return;
        }
        let mut remaining = data;
        while !remaining.is_empty() {
            let take = (TS_PACKET - st.input.len()).min(remaining.len());
            st.input.extend_from_slice(&remaining[..take]);
            remaining = &remaining[take..];
            if st.input.len() != TS_PACKET {
                continue;
            }
            let mut packet: [u8; TS_PACKET] = st.input.as_slice().try_into().unwrap();
            st.input.clear();
            if (st.strict || st.source_generation)
                && st.generation_opening
                && packet[3] & 0x20 != 0
                && packet[4] > 0
            {
                // Enabled owners fence source markers before publication. A new
                // mux's opening marker belongs to the same announced boundary.
                packet[5] &= !0x80;
            }
            // Transport markers must reset state before an excluded PID can be filtered.
            if ts_timing(&packet).discontinuity && !st.deduplicate_source_marker {
                st.audio.reset();
                st.access.reset();
                self.discard_incomplete_run(st);
                continue;
            }
            let result = st.audio.observe(packet);
            // Non-short-circuit `|`: one combined test keeps the per-packet path at base cost.
            if result.changed | result.resolved {
                // Rare (tables became known or changed): wakes audio-language resolution waiters.
                self.ready.notify_waiters();
                if st.audio.track_lost() {
                    crate::alog!("[hls] audio variant track left the PMT; variant stopped");
                    st.status = HlsStatus::Failed(HlsFailure::Unsupported);
                    Self::reset_partial(st, false);
                    self.ready.notify_waiters();
                    return;
                }
            }
            if result.changed {
                let pending = st.discontinuity_pending || !st.awaiting_access_point;
                // Tables learned while still waiting for the first access point after a reset
                // are no new discontinuity: the source marker that follows stays recognised.
                let keep_marker = st.deduplicate_source_marker && st.awaiting_access_point;
                st.access.reset();
                self.discard_incomplete_run(st);
                st.discontinuity_pending = pending;
                st.deduplicate_source_marker = keep_marker;
                let tables: Vec<_> = st.audio.tables().copied().collect();
                for table in tables {
                    st.access.observe(&table);
                }
            }
            if let Some(packet) = result.packet {
                self.feed_packet(st, &packet);
            } else if ts_timing(&packet).discontinuity
                && !(st.awaiting_access_point
                    && ts_pid(&packet) != SDT_PID
                    && (packet[3] >> 4) & 0x03 == 0b10)
            {
                st.deduplicate_source_marker = false;
            }
        }
    }

    fn feed_packet(&self, st: &mut HlsState, packet: &[u8; TS_PACKET]) {
        if st.cur.len() == self.max_segment_bytes {
            self.scan_lookahead(st, packet);
        } else {
            st.cur.extend_from_slice(packet);
            self.scan(st);
        }
    }

    fn scan(&self, st: &mut HlsState) {
        while st.scanned_packets < st.cur.len() / TS_PACKET {
            let packet_offset = st.scanned_packets * TS_PACKET;
            let mut packet = [0; TS_PACKET];
            packet.copy_from_slice(&st.cur[packet_offset..packet_offset + TS_PACKET]);
            let mut timing = ts_timing(&packet);
            let video_access = st.access.observe(&packet);
            let duplicate_source_marker = timing.discontinuity && st.deduplicate_source_marker;

            if timing.discontinuity {
                if st.deduplicate_source_marker {
                    // Keep the packet bytes unchanged for downstream consumers, but normalize
                    // this already-announced boundary for the HLS clock. An accepted opening
                    // access point is scanned twice (once to prepend tables, once for timing),
                    // so retain the token until that second pass.
                    timing.discontinuity = false;
                    if !st.awaiting_access_point {
                        st.deduplicate_source_marker = false;
                    }
                } else {
                    st.access.reset();
                    st.cur.drain(..packet_offset + TS_PACKET);
                    st.scanned_packets = 0;
                    st.clock.reset();
                    st.boundary_timing = None;
                    st.buffered_access_point = None;
                    st.discontinuity_pending = true;
                    st.awaiting_access_point = true;
                    st.independent_start = false;
                    continue;
                }
            }

            // Drop a titled stream's upstream SDT before it becomes segment content, but only
            // after the discontinuity check above: `ts_timing` flags discontinuity PID-agnostically,
            // so a discontinuity-marked SDT must take the reset path, not be silently filtered.
            if st.filter_sdt && ts_pid(&packet) == SDT_PID {
                if duplicate_source_marker {
                    st.deduplicate_source_marker = false;
                }
                st.cur.drain(packet_offset..packet_offset + TS_PACKET);
                continue; // scanned_packets unchanged: the next packet slides into this offset
            }

            if st.awaiting_access_point {
                let is_access_point = video_access || st.audio.is_adts_access_point(&packet);
                let Some(prefix) = is_access_point.then(|| st.access.table_prefix()).flatten()
                else {
                    if duplicate_source_marker
                        && !(ts_pid(&packet) != SDT_PID && (packet[3] >> 4) & 0x03 == 0b10)
                    {
                        st.deduplicate_source_marker = false;
                    }
                    st.cur.drain(..packet_offset + TS_PACKET);
                    st.scanned_packets = 0;
                    continue;
                };
                if prefix.len() + TS_PACKET > self.max_segment_bytes {
                    if duplicate_source_marker {
                        st.deduplicate_source_marker = false;
                    }
                    st.cur.drain(..packet_offset + TS_PACKET);
                    st.scanned_packets = 0;
                    st.discontinuity_pending = true;
                    continue;
                }
                // A source event may resume without an in-band marker. Once its first clean
                // access point is accepted, do not let the recovery token swallow a later,
                // unrelated transport discontinuity.
                if !duplicate_source_marker {
                    st.deduplicate_source_marker = false;
                }
                let trailing = st.cur.split_off(packet_offset + TS_PACKET);
                st.cur.clear();
                st.cur.extend_from_slice(&prefix);
                st.cur.extend_from_slice(&packet);
                st.cur.extend_from_slice(&trailing);
                st.scanned_packets = prefix.len() / TS_PACKET;
                st.awaiting_access_point = false;
                st.independent_start = true;
                st.generation_opening = false;
                continue;
            }

            let observation = Self::observe_clock(st, timing);
            if observation == ClockObservation::Reset {
                st.access.reset();
                st.audio.reset();
                st.cur.drain(..packet_offset + TS_PACKET);
                st.scanned_packets = 0;
                st.buffered_access_point = None;
                st.discontinuity_pending = true;
                st.deduplicate_source_marker = false;
                st.awaiting_access_point = true;
                st.independent_start = false;
                continue;
            }
            let is_access_point = video_access || st.audio.is_adts_access_point(&packet);
            if is_access_point && packet_offset > 0 {
                if let Some(duration) = st.clock.elapsed().map(|duration| duration.as_secs_f32()) {
                    if duration >= self.seg_duration {
                        self.emit(st, packet_offset, duration, None);
                        // The next run opens at this access point behind fresh tables.
                        st.independent_start = true;
                        let prefix = st
                            .access
                            .table_prefix()
                            .expect("an observed access point has PAT/PMT state");
                        st.cur.splice(0..0, prefix.iter().copied());
                        st.scanned_packets = prefix.len() / TS_PACKET;
                        st.clock.reset();
                        if let Some(boundary) = st.boundary_timing {
                            st.clock.observe(boundary);
                        }
                        continue;
                    }
                    Self::remember_access_point(st, packet_offset, duration);
                }
            }
            st.scanned_packets += 1;
        }
    }

    fn remember_access_point(st: &mut HlsState, offset: usize, duration: f32) {
        if let Some(timing) = st.boundary_timing.filter(|_| duration > 0.0) {
            st.buffered_access_point = Some(BufferedAccessPoint {
                offset,
                duration,
                timing,
            });
        }
    }

    /// Classify the packet after a ceiling-full run. It provides timing and access-point
    /// lookahead while the current segment stays within its byte ceiling.
    fn scan_lookahead(&self, st: &mut HlsState, packet: &[u8; TS_PACKET]) {
        let mut timing = ts_timing(packet);
        let is_access_point = st.access.observe(packet) || st.audio.is_adts_access_point(packet);

        if timing.discontinuity {
            if st.deduplicate_source_marker {
                st.deduplicate_source_marker = false;
                timing.discontinuity = false;
            } else {
                st.access.reset();
                self.discard_incomplete_run(st);
                return;
            }
        }

        if Self::observe_clock(st, timing) == ClockObservation::Reset {
            st.access.reset();
            st.audio.reset();
            self.discard_incomplete_run(st);
            return;
        }

        // Drop a titled stream's upstream SDT lookahead packet only after the discontinuity and
        // PCR-regression safety checks above (both PID-agnostic), so a flagged SDT still forces a
        // reset. `feed` already consumed the source packet, so returning here refills cleanly.
        if st.filter_sdt && ts_pid(packet) == SDT_PID {
            return;
        }

        let elapsed = st.clock.elapsed().map(|duration| duration.as_secs_f32());

        // Once a full target duration has elapsed, emit the ceiling-full segment even if this
        // boundary packet is not a keyframe. On a peaky or long-GOP stream (e.g. 2160p HEVC in a
        // high-motion scene) the next keyframe can land just past the byte ceiling; discarding
        // the run there would stall the playlist. Emitting keeps playback advancing. A run forced
        // out this way does not end on a keyframe, so the continuation segment starts mid-GOP --
        // seamless for sequential live playback, with the next keyframe re-aligning boundaries.
        // It is not a transport discontinuity, so no #EXT-X-DISCONTINUITY is emitted.
        if let Some(duration) = elapsed.filter(|&duration| duration >= self.seg_duration) {
            let boundary_timing = st.boundary_timing;
            self.emit(st, self.max_segment_bytes, duration, None);
            let prefix = st
                .access
                .table_prefix()
                .expect("an accumulated run past the ceiling has cached PAT/PMT state");
            // A continuation between access points cannot be used as a replay seek point.
            self.seed_clean_run(st, &prefix, packet, timing, is_access_point);
            st.boundary_timing = boundary_timing;
            st.clock.reset();
            if let Some(boundary) = boundary_timing {
                st.clock.observe(boundary);
            }
            return;
        }

        if elapsed.is_some_and(|duration| duration > 0.0)
            && self.cut_at_buffered_access_point(st, packet, is_access_point)
        {
            return;
        }

        self.discard_incomplete_run(st);
        if is_access_point {
            let prefix = st
                .access
                .table_prefix()
                .expect("an observed access point has PAT/PMT state");
            self.seed_clean_run(st, &prefix, packet, timing, true);
        }
    }

    fn cut_at_buffered_access_point(
        &self,
        st: &mut HlsState,
        packet: &[u8; TS_PACKET],
        is_access_point: bool,
    ) -> bool {
        let Some(boundary) = st.buffered_access_point.take() else {
            return false;
        };
        let Some(prefix) = st.access.table_prefix() else {
            return false;
        };
        self.emit(st, boundary.offset, boundary.duration, Some(prefix));
        // The retained tail and lookahead have already passed packet and clock checks.
        // Rebase at the saved keyframe timing and keep the latest PCR for subsequent cuts.
        let lookahead_offset = st.cur.len();
        st.cur.extend_from_slice(packet);
        st.scanned_packets = st.cur.len() / TS_PACKET;
        st.independent_start = true;
        st.clock.reset();
        st.clock.observe(boundary.timing);
        if let Some(latest) = st.boundary_timing {
            if let (true, ClockObservation::Advanced(duration)) =
                (is_access_point, st.clock.observe(latest))
            {
                Self::remember_access_point(st, lookahead_offset, duration.as_secs_f32());
            }
        }
        true
    }

    fn seed_clean_run(
        &self,
        st: &mut HlsState,
        prefix: &[u8],
        packet: &[u8; TS_PACKET],
        timing: TsTiming,
        independent: bool,
    ) {
        debug_assert!(prefix.len() + TS_PACKET <= self.max_segment_bytes);
        st.cur.clear();
        st.cur.extend_from_slice(prefix);
        st.cur.extend_from_slice(packet);
        st.scanned_packets = st.cur.len() / TS_PACKET;
        st.clock.reset();
        st.boundary_timing = None;
        Self::observe_clock(st, timing);
        st.awaiting_access_point = false;
        st.independent_start = independent;
    }

    fn discard_incomplete_run(&self, st: &mut HlsState) {
        st.cur.clear();
        st.scanned_packets = 0;
        st.clock.reset();
        st.boundary_timing = None;
        st.buffered_access_point = None;
        st.discontinuity_pending = true;
        st.deduplicate_source_marker = false;
        st.awaiting_access_point = true;
        st.independent_start = false;
    }

    fn observe_clock(st: &mut HlsState, mut timing: TsTiming) -> ClockObservation {
        if st.audio.pcr_pid().is_some_and(|pid| pid != timing.pid) {
            timing.pcr = None;
        }
        let observation = st.clock.observe(timing);
        match observation {
            ClockObservation::Advanced(_) => st.boundary_timing = Some(timing),
            ClockObservation::Reset => st.boundary_timing = None,
            ClockObservation::Ignored => {}
        }
        observation
    }

    fn emit(&self, st: &mut HlsState, end: usize, duration: f32, next_prefix: Option<Vec<u8>>) {
        let was_ready = st.status == HlsStatus::Ready;
        // Evict before splitting/pushing so emission never transiently retains `window + 1`
        // completed segments in addition to the current segment. Configuration accounts for
        // exactly `window` completed segments plus `cur`.
        while st.segments.len() >= self.window {
            if st
                .segments
                .pop_front()
                .is_some_and(|segment| segment.discontinuity)
            {
                st.discontinuity_sequence += 1;
            }
            st.media_seq += 1;
        }
        let rest = if let Some(mut prefix) = next_prefix {
            // Carry the early cut's tail directly behind fresh tables in one copy and
            // leave room for the packet that triggered the ceiling check.
            let tail = &st.cur[end..];
            let additional = tail.len() + TS_PACKET;
            debug_assert!(prefix.len() + additional <= self.max_segment_bytes);
            prefix.reserve_exact(additional);
            prefix.extend_from_slice(tail);
            st.cur.truncate(end);
            prefix
        } else {
            st.cur.split_off(end)
        };
        let mut seg = std::mem::replace(&mut st.cur, rest);
        st.audio.emitted(&mut seg);
        let discontinuity = std::mem::take(&mut st.discontinuity_pending);
        let (bytes, allocation) = Self::freeze_segment(seg);
        // Sequence numbers are assigned after eviction, matching `render_playlist`.
        let seq = st.media_seq + st.segments.len() as u64;
        let independent = st.independent_start;
        st.history.push(
            HistoryEntry {
                seq,
                bytes: bytes.clone(),
                allocation,
                duration,
                discontinuity,
                independent,
            },
            Instant::now(),
        );
        st.segments.push_back(HlsSegment {
            bytes,
            duration,
            discontinuity,
        });
        st.generation_segments = st.generation_segments.saturating_add(1);
        if !was_ready {
            self.publish_if_ready(st);
        }
        st.max_segment_duration = st.max_segment_duration.max(duration);
        st.scanned_packets = 0;
        st.buffered_access_point = None;
    }

    /// Whether the playlist is available to serve.
    pub fn is_ready(&self) -> bool {
        self.status() == HlsStatus::Ready
    }

    pub fn startup_timeout(&self) -> Duration {
        self.startup_timeout
    }

    /// Wait up to `timeout` for the first independently joinable live segment.
    pub async fn wait_ready(&self, timeout: Duration) -> bool {
        self.wait_available(timeout).await == HlsStatus::Ready
    }

    /// Render the native live media playlist served at `/streams/{network}/{id}.m3u8`.
    /// Segment URIs are relative to that manifest (`./{id}/seg/{n}.ts`), so they resolve
    /// under any path prefix a reverse proxy adds; the leading `./` keeps an id containing
    /// `:` from parsing as a URL scheme.
    pub fn playlist(&self, id: &str) -> String {
        self.playlist_with_segment_prefix(&native_live_segment_prefix(id))
    }

    /// Record native HLS demand before a newly created packager is returned to its caller.
    pub(crate) fn record_native_access(&self) {
        self.state.lock().unwrap().last_access = Some(crate::session::monotonic_now());
    }

    /// Render a native live playlist with a caller-provided segment route and refresh activity.
    pub fn playlist_with_segment_prefix(&self, segment_prefix: &str) -> String {
        let mut st = self.state.lock().unwrap();
        st.last_access = Some(crate::session::monotonic_now());
        Self::render_playlist(&st, segment_prefix)
    }

    /// Render the retained live window for a compatibility route without refreshing native HLS
    /// activity. Compatibility lifetime is controlled by its explicit subscription pin.
    pub fn compatibility_playlist_with_segment_prefix(&self, segment_prefix: &str) -> String {
        Self::render_playlist(&self.state.lock().unwrap(), segment_prefix)
    }

    fn render_playlist(st: &HlsState, segment_prefix: &str) -> String {
        let mut out = String::from("#EXTM3U\n#EXT-X-VERSION:3\n");
        out.push_str(&format!(
            "#EXT-X-TARGETDURATION:{}\n",
            st.max_segment_duration.ceil() as u64
        ));
        if let Some(offset) = Self::advisory_start_offset(st) {
            out.push_str(&format!(
                "#EXT-X-START:TIME-OFFSET=-{offset:.3},PRECISE=NO\n"
            ));
        }
        out.push_str(&format!("#EXT-X-MEDIA-SEQUENCE:{}\n", st.media_seq));
        if st.discontinuity_sequence != 0 {
            out.push_str(&format!(
                "#EXT-X-DISCONTINUITY-SEQUENCE:{}\n",
                st.discontinuity_sequence
            ));
        }
        for (i, segment) in st.segments.iter().enumerate() {
            if segment.discontinuity {
                out.push_str("#EXT-X-DISCONTINUITY\n");
            }
            out.push_str(&format!("#EXTINF:{:.3},\n", segment.duration));
            out.push_str(&format!(
                "{segment_prefix}/{}.ts\n",
                st.media_seq + i as u64
            ));
        }
        if st.ended {
            out.push_str("#EXT-X-ENDLIST\n");
        }
        out
    }

    fn advisory_start_offset(st: &HlsState) -> Option<f32> {
        let safety_distance = 3.0 * st.max_segment_duration.ceil();
        let mut suffix = 0.0;
        let mut safe_boundary = None;
        for index in (1..st.segments.len()).rev() {
            suffix += st.segments[index].duration;
            if suffix >= safety_distance {
                safe_boundary = Some((index, suffix));
                break;
            }
        }
        let (index, suffix) = safe_boundary?;
        if index > 1 {
            Some(suffix + st.segments[index - 1].duration)
        } else {
            Some(suffix)
        }
    }

    /// Fetch a retained segment by its absolute sequence number.
    pub fn segment(&self, seq: u64) -> Option<Bytes> {
        let mut st = self.state.lock().unwrap();
        let bytes = Self::retained_segment(&st, seq);
        if bytes.is_some() {
            st.last_access = Some(crate::session::monotonic_now());
        }
        bytes
    }

    /// Fetch a retained segment for a compatibility route without refreshing native HLS activity.
    pub fn compatibility_segment(&self, seq: u64) -> Option<Bytes> {
        Self::retained_segment(&self.state.lock().unwrap(), seq)
    }

    fn retained_segment(st: &HlsState, seq: u64) -> Option<Bytes> {
        // Checked: on 32-bit targets a far-off sequence must not truncate to a live index.
        let index = usize::try_from(seq.checked_sub(st.media_seq)?).ok()?;
        st.segments.get(index).map(|segment| segment.bytes.clone())
    }

    /// Freeze a finished segment. Its buffer is the assembly allocation, whose capacity grew
    /// while filling; reclaim substantial slack once with an exact-size copy, and keep smaller
    /// savings zero-copy. Also returns the retained backing allocation size.
    fn freeze_segment(segment: Vec<u8>) -> (Bytes, usize) {
        if segment.capacity() - segment.len() >= SEGMENT_COMPACTION_MIN_SAVINGS {
            // Unlike best-effort `shrink_to_fit`, a boxed slice has exactly `len` capacity.
            let allocation = segment.len();
            (Bytes::from(segment.into_boxed_slice()), allocation)
        } else {
            let allocation = segment.capacity();
            (Bytes::from(segment), allocation)
        }
    }

    /// Duration of the completed segments in the live playlist window.
    pub(crate) fn retained_window_ms(&self) -> u64 {
        let st = self.state.lock().unwrap();
        let seconds: f64 = st
            .segments
            .iter()
            .map(|segment| f64::from(segment.duration))
            .sum();
        (seconds * 1000.0).round() as u64
    }

    pub(crate) fn was_accessed_within(&self, now: Instant, grace: Duration) -> bool {
        self.state
            .lock()
            .unwrap()
            .last_access
            .is_some_and(|last_access| now.saturating_duration_since(last_access) < grace)
    }

    #[cfg(test)]
    pub(crate) fn set_last_access_for_test(&self, last_access: Instant) {
        self.state.lock().unwrap().last_access = Some(last_access);
    }

    #[cfg(test)]
    pub(crate) fn last_access_for_test(&self) -> Option<Instant> {
        self.state.lock().unwrap().last_access
    }
}

/// Byte-range HLS layout for a finite, length-known VOD.
///
/// Unlike [`HlsPackager`] (a live sliding window fed by a broadcast), a VOD's whole geometry is
/// known up front, so segmentation is a pure function of the total length and configured segment
/// size — no state, no retained window. Each segment maps to an inclusive byte range that the
/// HTTP layer serves via `VodContent::open_range` (which SHA-1-verifies the covering pieces).
///
/// Segmentation is byte-based and aligned to whole 188-byte TS packets, exactly like the live
/// packager: it assumes MPEG-TS content and is not keyframe-aware (fine for tolerant players;
/// precise GOP segmentation is a documented follow-up).
pub struct VodHlsLayout {
    total: u64,
    /// Segment size in bytes (a whole number of 188-byte TS packets, >= 188).
    seg_bytes: u64,
    /// Nominal duration of a full segment (seconds).
    seg_duration: f32,
}

/// The VOD segment URL parameter holding the segment size, in TS packets, of the playlist that
/// listed the segment.
pub(crate) const SEGMENT_PACKETS_PARAM: &str = "segment_packets";

impl VodHlsLayout {
    pub fn new(total: u64, config: HlsConfig) -> VodHlsLayout {
        VodHlsLayout {
            total,
            seg_bytes: (config.segment_packets.max(3) * TS_PACKET) as u64,
            seg_duration: config.segment_duration_secs(),
        }
    }

    /// Number of segments covering the whole file (ceil division). Zero-length → 0 segments.
    pub fn segment_count(&self) -> u64 {
        self.total.div_ceil(self.seg_bytes)
    }

    /// Inclusive byte range `[start, end]` for segment `index`, or `None` if `index` is past the
    /// last segment. The final segment is clamped to the last byte, so it may be shorter than a
    /// full segment.
    pub fn segment_range(&self, index: u64) -> Option<(u64, u64)> {
        if index >= self.segment_count() {
            return None;
        }
        let start = index * self.seg_bytes;
        let end = ((index + 1) * self.seg_bytes).min(self.total) - 1;
        Some((start, end))
    }

    /// Render the VOD media playlist: a static `#EXT-X-PLAYLIST-TYPE:VOD` list of every segment,
    /// terminated by `#EXT-X-ENDLIST`. Per-segment `#EXTINF` durations are the nominal segment
    /// duration, with the trailing partial segment scaled by its byte fraction. Segment URIs
    /// (`./seg/{n}.ts?segment_packets=P`) are relative to `/vod/{network}/{id}/manifest.m3u8`, so
    /// they resolve under any reverse-proxy path prefix. `P` is this layout's segment size, which
    /// the segment route cuts by: the playlist stays valid after the VOD's cache entry expires and
    /// `stream.hls.segment_packets` changes.
    pub fn playlist(&self) -> String {
        self.playlist_for_file(None)
    }

    /// [`Self::playlist`] for an explicitly selected file: every segment URL also carries the
    /// same `index=N`, so each segment request selects that file again. `None` renders exactly
    /// the selector-free playlist.
    pub fn playlist_for_file(&self, index: Option<u32>) -> String {
        let packets = self.seg_bytes / TS_PACKET as u64;
        let query = match index {
            Some(index) => format!("?index={index}&{SEGMENT_PACKETS_PARAM}={packets}"),
            None => format!("?{SEGMENT_PACKETS_PARAM}={packets}"),
        };
        let count = self.segment_count();
        let mut out = String::from("#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-PLAYLIST-TYPE:VOD\n");
        out.push_str(&format!(
            "#EXT-X-TARGETDURATION:{}\n",
            self.seg_duration.ceil() as u64
        ));
        out.push_str("#EXT-X-MEDIA-SEQUENCE:0\n");
        for i in 0..count {
            let (start, end) = self.segment_range(i).expect("i < count");
            let dur = self.seg_duration * (end - start + 1) as f32 / self.seg_bytes as f32;
            out.push_str(&format!("#EXTINF:{dur:.3},\n"));
            out.push_str(&format!("./seg/{i}.ts{query}\n"));
        }
        out.push_str("#EXT-X-ENDLIST\n");
        out
    }
}

/// Segment prefix for the native live playlist served at `/streams/{network}/{id}.m3u8`:
/// relative to that manifest's directory (`/streams/{network}/`), with a leading `./` so an id
/// containing `:` (`cid:`, `ih:`, `key:...~label`) cannot parse as a URL scheme.
pub(crate) fn native_live_segment_prefix(public_id: &str) -> String {
    format!("./{public_id}/seg")
}

#[cfg(test)]
mod audio_tests;
#[cfg(test)]
mod bench;
#[cfg(test)]
mod rtmp_reference_tests;

#[cfg(test)]
mod tests;
