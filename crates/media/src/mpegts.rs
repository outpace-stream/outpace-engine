//! MPEG-TS packet basics (pure).
//!
//! An MPEG-TS stream is a sequence of fixed 188-byte packets, each starting with the
//! sync byte `0x47`. Before re-exposing or segmenting we must confirm the byte stream is
//! packet-aligned (and find the alignment offset if it isn't).

use std::time::Duration;

/// MPEG-TS sync byte at the start of every packet.
pub const TS_SYNC: u8 = 0x47;
/// MPEG-TS packet length in bytes.
pub const TS_PACKET_LEN: usize = 188;

const PCR_MODULUS: u64 = 1 << 33;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TsTiming {
    pub pid: u16,
    pub pcr: Option<u64>,
    pub discontinuity: bool,
}

/// Parse the PID, PCR base, and discontinuity indicator from a complete TS packet.
pub fn ts_timing(packet: &[u8; TS_PACKET_LEN]) -> TsTiming {
    if packet[0] != TS_SYNC || packet[3] & 0x20 == 0 {
        return TsTiming {
            pid: 0,
            pcr: None,
            discontinuity: false,
        };
    }
    let pid = ts_pid(packet);
    let adaptation_len = packet[4] as usize;
    if adaptation_len == 0 || adaptation_len > 183 {
        return TsTiming {
            pid,
            pcr: None,
            discontinuity: false,
        };
    }
    let flags = packet[5];
    let pcr = if flags & 0x10 != 0 && adaptation_len >= 7 {
        Some(
            ((packet[6] as u64) << 25)
                | ((packet[7] as u64) << 17)
                | ((packet[8] as u64) << 9)
                | ((packet[9] as u64) << 1)
                | ((packet[10] as u64) >> 7),
        )
    } else {
        None
    };
    TsTiming {
        pid,
        pcr,
        discontinuity: flags & 0x80 != 0,
    }
}

fn pcr_delta(start: u64, end: u64) -> Option<u64> {
    let delta = (end + PCR_MODULUS - start) % PCR_MODULUS;
    (delta <= PCR_MODULUS / 2).then_some(delta)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClockObservation {
    Ignored,
    Advanced(Duration),
    Reset,
}

#[derive(Debug, Default)]
pub struct SelectedPcrClock {
    pid: Option<u16>,
    start: Option<u64>,
    last: Option<u64>,
}

impl SelectedPcrClock {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn reset(&mut self) {
        *self = Self::default();
    }

    pub fn elapsed(&self) -> Option<Duration> {
        Some(Duration::from_secs_f64(
            pcr_delta(self.start?, self.last?)? as f64 / 90_000.0,
        ))
    }

    pub fn observe(&mut self, timing: TsTiming) -> ClockObservation {
        if timing.discontinuity {
            self.reset();
            return ClockObservation::Reset;
        }
        let Some(pcr) = timing.pcr else {
            return ClockObservation::Ignored;
        };
        match self.pid {
            Some(pid) if pid != timing.pid => return ClockObservation::Ignored,
            None => self.pid = Some(timing.pid),
            _ => {}
        }
        if self.last.is_some_and(|last| pcr_delta(last, pcr).is_none()) {
            self.reset();
            return ClockObservation::Reset;
        }
        self.start.get_or_insert(pcr);
        self.last = Some(pcr);
        ClockObservation::Advanced(self.elapsed().unwrap_or_default())
    }
}

/// PID carrying the Service Description Table (and BAT).
const SDT_PID: u16 = 0x0011;
/// SDT `table_id` for the actual transport stream.
const SDT_TABLE_ID: u8 = 0x42;
/// DVB service descriptor tag.
const SERVICE_DESCRIPTOR_TAG: u8 = 0x48;
/// Fixed provider name advertised in every synthesized SDT.
const SERVICE_PROVIDER_NAME: &[u8] = b"outpace";
/// Largest `service_name` (in bytes) that still lets the whole SDT section fit one TS packet:
/// 188 - 4 (TS header) - 1 (pointer_field) - 25 (fixed section fields + CRC) - provider length.
const MAX_SERVICE_NAME_BYTES: usize = TS_PACKET_LEN - 4 - 1 - 25 - SERVICE_PROVIDER_NAME.len();

/// Number of consecutive packets to check when probing for sync alignment.
const PROBE_PACKETS: usize = 4;

/// Find the smallest offset `0..188` at which `buf` is TS-packet-aligned — i.e. the sync
/// byte `0x47` recurs every 188 bytes for up to `PROBE_PACKETS` packets. Returns `None`
/// if no alignment is found (not a TS stream / too short).
pub fn find_sync_offset(buf: &[u8]) -> Option<usize> {
    for off in 0..TS_PACKET_LEN {
        if off >= buf.len() {
            break;
        }
        let mut ok = true;
        let mut checked = 0;
        let mut pos = off;
        while pos < buf.len() && checked < PROBE_PACKETS {
            if buf[pos] != TS_SYNC {
                ok = false;
                break;
            }
            pos += TS_PACKET_LEN;
            checked += 1;
        }
        if ok && checked > 0 {
            return Some(off);
        }
    }
    None
}

/// True iff `buf` is a whole number of TS packets and every packet starts with `0x47`.
pub fn is_aligned(buf: &[u8]) -> bool {
    if buf.is_empty() || !buf.len().is_multiple_of(TS_PACKET_LEN) {
        return false;
    }
    buf.as_chunks::<TS_PACKET_LEN>()
        .0
        .iter()
        .all(|p| p[0] == TS_SYNC)
}

/// Number of complete TS packets in `buf` (truncating any trailing partial packet).
pub fn packet_count(buf: &[u8]) -> usize {
    buf.len() / TS_PACKET_LEN
}

/// Maximum unconfirmed tail retained between pushes. Confirming a packet start needs the
/// byte AND its `+TS_PACKET_LEN` neighbor, so only the final `2 * TS_PACKET_LEN - 1` bytes
/// can still become sync-lockable once more data arrives — any earlier byte already has its
/// neighbor present and has been scan-rejected. Capping the retained tail to this window
/// bounds memory against a peer that streams unsynchronizable (non-TS) data forever (#14),
/// without dropping anything a later push could have re-locked.
const MAX_UNSYNCED_TAIL: usize = 2 * TS_PACKET_LEN - 1;

/// Stateful TS packet re-aligner for a continuous byte stream that may contain misaligned
/// regions (e.g. Acestream live pieces, which are each internally 188-aligned but don't
/// byte-chain — ~one partial packet of junk at each piece boundary). Feed arbitrary byte
/// runs; it emits only sync-locked 188-byte packets, discarding bytes as needed to re-lock,
/// and buffers the unconfirmed tail (bounded to `MAX_UNSYNCED_TAIL`) until more data arrives.
#[derive(Default)]
pub struct TsResync {
    buf: Vec<u8>,
    locked: bool,
    acquired_sync: bool,
}

/// Loss immediately before `output_offset` in one push's aligned output. An offset at the
/// end arms recovery for a later push; offsets are ordered and packet aligned.
#[derive(Debug, PartialEq, Eq)]
pub struct TsResyncBoundary {
    pub output_offset: usize,
    pub discarded_bytes: usize,
}

pub struct TsResyncOutput {
    /// Selected original ranges in the previous retained tail followed by this input.
    pub selected: Vec<std::ops::Range<usize>>,
    /// Prefix removed from that combined input, including discarded bytes.
    pub consumed: usize,
    pub bytes: Vec<u8>,
    pub discarded_bytes: usize,
    pub boundaries: Vec<TsResyncBoundary>,
    /// The packet that ends `bytes` (or ended an earlier push) is followed by unaligned
    /// data, so a later push will report a loss right after it.
    pub lost_sync: bool,
}

impl TsResync {
    pub fn new() -> Self {
        TsResync {
            buf: Vec::new(),
            locked: false,
            acquired_sync: false,
        }
    }

    /// Append `data`; return all newly emittable sync-locked packets (a whole number of
    /// 188-byte packets, each starting with `0x47`). Initial/reacquired sync requires a pair
    /// of packet starts. Once locked, retain the complete packet at an expected sync start
    /// even when its successor is misaligned. One packet of lookahead stays buffered.
    pub fn push(&mut self, data: &[u8]) -> Vec<u8> {
        self.push_report(data).bytes
    }

    /// Like [`Self::push`], while reporting bytes discarded after sync was first acquired.
    /// Callers can treat such loss as a media discontinuity instead of silently joining
    /// transport packets across an unrecoverable boundary.
    pub fn push_report(&mut self, data: &[u8]) -> TsResyncOutput {
        self.buf.extend_from_slice(data);
        let n = self.buf.len();
        let mut out = Vec::new();
        let mut selected: Vec<std::ops::Range<usize>> = Vec::new();
        let mut discarded_bytes = 0;
        let mut boundaries: Vec<TsResyncBoundary> = Vec::new();
        let mut report_loss = |offset, count| {
            discarded_bytes += count;
            if let Some(last) = boundaries.last_mut().filter(|b| b.output_offset == offset) {
                last.discarded_bytes += count;
            } else {
                boundaries.push(TsResyncBoundary {
                    output_offset: offset,
                    discarded_bytes: count,
                });
            }
        };
        let mut i = 0;
        while i + 2 * TS_PACKET_LEN <= n {
            if self.buf[i] == TS_SYNC && (self.locked || self.buf[i + TS_PACKET_LEN] == TS_SYNC) {
                if let Some(last) = selected.last_mut().filter(|last| last.end == i) {
                    last.end += TS_PACKET_LEN;
                } else {
                    selected.push(i..i + TS_PACKET_LEN);
                }
                if out.is_empty() {
                    // Reserve only once sync is confirmed. One packet stays
                    // behind as lookahead for the next call.
                    out.reserve_exact((n - i - TS_PACKET_LEN) / TS_PACKET_LEN * TS_PACKET_LEN);
                }
                out.extend_from_slice(&self.buf[i..i + TS_PACKET_LEN]);
                self.locked = true;
                self.acquired_sync = true;
                i += TS_PACKET_LEN;
            } else {
                // Lost lock: scan forward to the next confirmable packet start.
                self.locked = false;
                let mut j = i + 1;
                while j + TS_PACKET_LEN < n
                    && !(self.buf[j] == TS_SYNC && self.buf[j + TS_PACKET_LEN] == TS_SYNC)
                {
                    j += 1;
                }
                if j + TS_PACKET_LEN < n {
                    if self.acquired_sync {
                        report_loss(out.len(), j - i);
                    }
                    i = j;
                } else {
                    break; // can't confirm yet; keep from i for the next push
                }
            }
        }
        self.buf.drain(0..i);
        // Bound the unconfirmed tail: if a run of unsynchronizable bytes has accumulated
        // past the sync lookahead, everything before the last `MAX_UNSYNCED_TAIL` bytes has
        // already been scan-rejected (its `+TS_PACKET_LEN` neighbor is present) and can never
        // re-lock, so drop it. Bounds memory against a non-TS junk flood (#14).
        let mut consumed = i;
        if self.buf.len() > MAX_UNSYNCED_TAIL {
            let excess = self.buf.len() - MAX_UNSYNCED_TAIL;
            if self.acquired_sync {
                report_loss(out.len(), excess);
            }
            self.locked = false;
            self.buf.drain(0..excess);
            consumed += excess;
        }
        out.shrink_to_fit();
        TsResyncOutput {
            selected,
            consumed,
            bytes: out,
            discarded_bytes,
            boundaries,
            lost_sync: self.acquired_sync
                && self
                    .buf
                    .first()
                    .is_some_and(|&b| !self.locked || b != TS_SYNC),
        }
    }
}

/// Tracks the MPEG-TS tables and video PID needed to identify a candidate access point.
#[derive(Default)]
pub struct VideoAccessPointState {
    allow_mpeg2: bool,
    preserve_transport_identity: bool,
    pmt_pid: Option<u16>,
    pcr_pid: Option<u16>,
    video_pid: Option<u16>,
    video_codec: Option<VideoCodec>,
    audio_pids: Vec<u16>,
    audio_only_pid: Option<u16>,
    audio_pat_valid: bool,
    cached_pat: Option<Vec<u8>>,
    cached_pmt: Option<Vec<u8>>,
    service_name: Option<String>,
    program_number: Option<u16>,
    /// Per-viewer audio language preference applied by [`Self::observe_mut`]; survives resets.
    audio_language: Option<crate::audio::AudioLanguage>,
}

impl VideoAccessPointState {
    pub fn new() -> Self {
        Self::default()
    }

    /// Like [`new`](Self::new) but injects a synthesized SDT `service_name` into every
    /// [`table_prefix`](Self::table_prefix). `raw` is sanitized/bounded here; a title that
    /// sanitizes to empty leaves the state untitled.
    pub fn with_service_name(raw: Option<String>) -> Self {
        Self {
            service_name: raw.as_deref().and_then(sanitize_service_name),
            ..Self::default()
        }
    }

    /// Enable packet-local MPEG-2 picture access detection. Raw gates enable this by default.
    pub fn enable_mpeg2(&mut self) {
        self.allow_mpeg2 = true;
    }

    /// Match synthesized service metadata to the current validated HLS transport.
    /// Legacy/raw consumers retain their historical SDT identity by default.
    pub fn preserve_transport_identity(&mut self) {
        self.preserve_transport_identity = true;
    }

    pub fn has_service_name(&self) -> bool {
        self.service_name.is_some()
    }

    /// Selected video PID from the currently validated PAT/PMT, if known.
    pub fn video_pid(&self) -> Option<u16> {
        self.video_pid
    }

    pub fn reset(&mut self) {
        let name = self.service_name.take();
        let allow_mpeg2 = self.allow_mpeg2;
        let preserve_transport_identity = self.preserve_transport_identity;
        let audio_language = self.audio_language;
        *self = Self {
            service_name: name,
            allow_mpeg2,
            preserve_transport_identity,
            audio_language,
            ..Self::default()
        };
    }

    pub fn observe(&mut self, packet: &[u8]) -> bool {
        if packet.len() != TS_PACKET_LEN || packet[0] != 0x47 {
            return false;
        }
        let pid = ts_pid(packet);
        if pid == 0 {
            self.observe_pat(packet);
        } else if Some(pid) == self.pmt_pid {
            self.observe_pmt(packet);
        }
        Some(pid) == self.video_pid && is_random_access_point(packet, self.video_codec)
    }

    /// Like [`Self::observe`], but first reorders a PMT packet in place for this viewer's audio
    /// language preference, so the cached table prefix and the forwarded packet agree. Only PMT
    /// packets pay for the preference check; every other packet takes the same path as `observe`.
    pub fn observe_mut(&mut self, packet: &mut [u8]) -> bool {
        if packet.len() != TS_PACKET_LEN || packet[0] != 0x47 {
            return false;
        }
        let pid = ts_pid(packet);
        if pid == 0 {
            self.observe_pat(packet);
        } else if Some(pid) == self.pmt_pid {
            if let (Some(language), Some(program)) = (self.audio_language, self.program_number) {
                crate::audio::prefer_audio_track(packet, language, program);
            }
            self.observe_pmt(packet);
        }
        Some(pid) == self.video_pid && is_random_access_point(packet, self.video_codec)
    }

    fn observe_pat(&mut self, packet: &[u8]) {
        if let Some(mapping) = parse_pat_first_program(packet) {
            self.cached_pat = Some(packet.to_vec());
            let program = mapping.map(|(program, _)| program);
            let pmt_pid = mapping.map(|(_, pid)| pid);
            if self.pmt_pid != pmt_pid || self.program_number != program {
                self.cached_pmt = None;
                self.pcr_pid = None;
                self.video_pid = None;
                self.video_codec = None;
                self.audio_pids.clear();
                self.audio_only_pid = None;
            }
            self.audio_pat_valid =
                self.audio_only_pid.is_some() && crate::audio::complete_pat(packet);
            self.program_number = program;
            self.pmt_pid = pmt_pid;
        }
    }

    fn observe_pmt(&mut self, packet: &[u8]) {
        if let Some(streams) = parse_pmt_streams(packet, self.program_number, self.allow_mpeg2) {
            self.cached_pmt = Some(packet.to_vec());
            self.pcr_pid = streams.pcr_pid;
            self.video_pid = streams.video.map(|(pid, _)| pid);
            self.video_codec = streams.video.map(|(_, codec)| codec);
            self.audio_pids = streams.audio_pids;
            self.audio_only_pid = if streams.video.is_none() {
                self.program_number
                    .and_then(|program| crate::audio::audio_only_pmt_pid(packet, program))
            } else {
                None
            };
            self.audio_pat_valid = self.audio_only_pid.is_some()
                && self
                    .cached_pat
                    .as_deref()
                    .is_some_and(crate::audio::complete_pat);
        }
    }

    /// Distinct active media and PCR PIDs announced by the current PMT (video, audio, PCR).
    fn media_pids(&self) -> Vec<u16> {
        let mut pids = Vec::with_capacity(self.audio_pids.len() + 2);
        let mut push_unique = |pid: u16| {
            if pid != 0x1fff && !pids.contains(&pid) {
                pids.push(pid);
            }
        };
        if let Some(video) = self.video_pid {
            push_unique(video);
        }
        for &audio in &self.audio_pids {
            push_unique(audio);
        }
        if let Some(pcr) = self.pcr_pid {
            push_unique(pcr);
        }
        pids
    }

    /// Follow the same opening rule as the direct TS gate, including audio-only programs.
    pub fn observe_start(&mut self, packet: &[u8; TS_PACKET_LEN]) -> bool {
        self.observe(packet) || self.starts_audio_pes(packet)
    }

    fn starts_audio_pes(&self, packet: &[u8]) -> bool {
        self.audio_pat_valid
            && self.audio_only_pid == Some(ts_pid(packet))
            && audio_pes_start(packet)
    }

    /// The latest program tables, before any per-viewer SDT is synthesized.
    pub fn program_tables(&self) -> Option<(&[u8], &[u8])> {
        Some((self.cached_pat.as_deref()?, self.cached_pmt.as_deref()?))
    }

    pub fn table_prefix(&self) -> Option<Vec<u8>> {
        let mut prefix = Vec::with_capacity(TS_PACKET_LEN * 3);
        prefix.extend_from_slice(self.cached_pat.as_ref()?);
        prefix.extend_from_slice(self.cached_pmt.as_ref()?);
        if let (Some(name), Some(program)) = (self.service_name.as_deref(), self.program_number) {
            let sdt = if self.preserve_transport_identity {
                let pat = self.cached_pat.as_ref()?;
                let start = psi_section_start(pat)?;
                let identity = pat.get(start + 3..start + 5)?;
                build_sdt_with_transport(
                    program,
                    name,
                    u16::from_be_bytes([identity[0], identity[1]]),
                )
            } else {
                build_sdt(program, name)
            };
            prefix.extend_from_slice(&sdt);
        }
        Some(prefix)
    }
}

/// Per-client gate that drops opening packets until a video access point or the first PES
/// start on the selected audio PID of an audio-only program.
///
/// Feed it sync-locked, 188-aligned TS packets (e.g. [`TsResync`] output). At lock it emits the
/// most recent PAT and PMT followed by the access packet, then passes media through. A titled
/// gate repeats its synthesized table prefix at later video access points and filters upstream
/// SDT. If the gate reaches `max_scan_packets` before an access point, it passes media through.
pub struct KeyframeGate {
    buf: Vec<u8>,
    locked: bool,
    access: VideoAccessPointState,
    scanned: usize,
    max_scan_packets: usize,
    filter_sdt: bool,
    // Belongs to this client's emitted PID, not the table cache or recovery run.
    next_sdt_counter: u8,
    /// Last emitted continuity counter per PID (bounded to [`MAX_TRACKED_CC_PIDS`]).
    /// Cleared on full [`reset`](Self::reset); preserved across same-stream
    /// [`rearm_for_discontinuity`](Self::rearm_for_discontinuity).
    last_cc: Vec<(u16, u8)>,
    /// Index of the `last_cc` entry recorded last (see [`record_cc_at`]).
    last_cc_hit: usize,
    mark_discontinuity: bool,
}

/// Bound on PIDs tracked for continuity counters so a malformed stream cannot grow memory.
const MAX_TRACKED_CC_PIDS: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GateResume {
    /// A candidate video access point or a PES start in a validated audio-only program.
    AccessPoint,
    /// Explicit bounded passthrough fallback, without an observed access point.
    ScanBudget,
}

pub struct KeyframeGateOutput {
    /// Original packet ranges forwarded by this call; generated tables/markers excluded.
    pub forwarded: Vec<std::ops::Range<usize>>,
    pub bytes: Vec<u8>,
    /// Input bytes actually withheld, excluding the resumed packet and inserted tables/marker.
    pub withheld_bytes: usize,
    pub resumed: Option<GateResume>,
}

/// Default packet budget before the gate gives up looking for a keyframe and passes through.
/// ~60k packets ≈ 11 MB ≈ a few seconds of HD — far longer than any sane GOP.
const DEFAULT_MAX_SCAN_PACKETS: usize = 60_000;

impl KeyframeGate {
    pub fn new() -> Self {
        Self::with_max_scan_packets(DEFAULT_MAX_SCAN_PACKETS)
    }

    /// Observe current tables while passing initial media through unchanged. A later
    /// same-stream transport loss can rearm without waiting for repeated PSI.
    pub fn new_passthrough() -> Self {
        Self {
            locked: true,
            ..Self::new()
        }
    }

    pub fn is_locked(&self) -> bool {
        self.locked
    }

    /// Like [`new`](Self::new) but with an explicit safety budget (packets scanned before
    /// falling back to passthrough when no keyframe is found).
    pub fn with_max_scan_packets(max_scan_packets: usize) -> Self {
        Self::with_access(VideoAccessPointState::new(), max_scan_packets)
    }

    /// Like [`new`](Self::new) but injects a synthesized SDT `service_name` at keyframe lock and
    /// later video access points. Drops upstream SDT (PID 0x0011) packets from the post-lock
    /// passthrough, so the injected title is the only SDT the client sees.
    pub fn with_service_name(raw: Option<String>) -> Self {
        Self::with_access(
            VideoAccessPointState::with_service_name(raw),
            DEFAULT_MAX_SCAN_PACKETS,
        )
    }

    fn with_access(mut access: VideoAccessPointState, max_scan_packets: usize) -> Self {
        access.enable_mpeg2();
        Self {
            buf: Vec::new(),
            locked: false,
            filter_sdt: access.has_service_name(),
            access,
            scanned: 0,
            max_scan_packets,
            next_sdt_counter: 0,
            last_cc: Vec::new(),
            last_cc_hit: 0,
            mark_discontinuity: false,
        }
    }

    /// Enable packet-local MPEG-2 access detection, which is on by default for this gate.
    pub fn enable_mpeg2(&mut self) {
        self.access.enable_mpeg2();
    }

    /// Synthesize service metadata using the current source PAT's transport ID.
    /// Legacy consumers keep their historical identity unless explicitly enabled.
    pub fn preserve_transport_identity(&mut self) {
        self.access.preserve_transport_identity();
    }

    /// Reorder every PMT this viewer receives so the best track tagged `language` is the first
    /// audio entry (see [`crate::audio::prefer_audio_track`]). All tracks are still forwarded.
    /// Without a matching track the PMT passes unchanged. Set before the first push.
    pub fn prefer_audio_language(&mut self, language: crate::audio::AudioLanguage) {
        self.access.audio_language = Some(language);
    }

    /// Re-arm the gate (drop its buffer and wait for an access point) while preserving its
    /// configured title, so a mid-stream reset keeps injecting/filtering the SDT.
    pub fn reset(&mut self) {
        self.buf.clear();
        self.locked = false;
        self.scanned = 0;
        self.access.reset();
        self.last_cc.clear();
        self.mark_discontinuity = false;
    }

    /// Re-arm after known media loss and mark the first resumed access point so MPEG-TS
    /// decoders reset continuity/timestamp state at the same boundary.
    pub fn reset_for_discontinuity(&mut self) {
        // The viewer keeps the counters it was sent: the markers continue them.
        let last_cc = std::mem::take(&mut self.last_cc);
        self.reset();
        self.last_cc = last_cc;
        self.mark_discontinuity = true;
    }

    /// Re-arm after byte loss within the same stream, retaining only complete learned tables
    /// and stream metadata. Partial input and the scan budget belong to the lost region.
    /// For an unrelated stream or unknown table changes during subscriber lag, use the fresh
    /// [`Self::reset_for_discontinuity`] instead.
    pub fn rearm_for_discontinuity(&mut self) {
        self.buf.clear();
        self.locked = false;
        self.scanned = 0;
        self.mark_discontinuity = true;
    }

    /// Append `data` (assumed 188-aligned TS) and return the bytes to forward to the client.
    pub fn push(&mut self, data: &[u8]) -> Vec<u8> {
        self.push_report(data).bytes
    }

    pub fn push_report(&mut self, data: &[u8]) -> KeyframeGateOutput {
        self.buf.extend_from_slice(data);
        // Passthrough is the common path. Geometric growth from one packet
        // needlessly pins spare capacity for every piece in session history.
        let mut out = if self.locked {
            Vec::with_capacity(self.buf.len() / TS_PACKET_LEN * TS_PACKET_LEN)
        } else {
            Vec::new()
        };
        let mut forwarded: Vec<std::ops::Range<usize>> = Vec::new();
        let mut withheld_bytes = 0;
        let mut resumed = None;
        let mut i = 0;
        while i + TS_PACKET_LEN <= self.buf.len() {
            let pkt = &mut self.buf[i..i + TS_PACKET_LEN];
            if self.filter_sdt && ts_pid(pkt) == SDT_PID {
                // Filter in both phases: even the scan-budget trigger must not
                // publish upstream SDT into this gate's owned continuity sequence.
                // Count it toward scanning, but resume only on a forwardable packet
                // so the recovery marker is attached to media rather than discarded.
                if !self.locked {
                    self.scanned = self.scanned.saturating_add(1);
                }
                i += TS_PACKET_LEN;
                continue;
            }
            if self.locked {
                let access_point = self.access.observe_mut(pkt);
                if self.filter_sdt && access_point {
                    append_gate_tables(&self.access, &mut self.next_sdt_counter, &mut out);
                }
                if let Some(last) = forwarded.last_mut().filter(|last| last.end == i) {
                    last.end += TS_PACKET_LEN;
                } else {
                    forwarded.push(i..i + TS_PACKET_LEN);
                }
                record_cc_at(&mut self.last_cc, &mut self.last_cc_hit, pkt);
                out.extend_from_slice(pkt);
                i += TS_PACKET_LEN;
                continue;
            }
            self.scanned += 1;
            if self.access.observe_mut(pkt) || self.access.starts_audio_pes(pkt) {
                // Hand the player the tables before the starting media packet.
                append_gate_tables(&self.access, &mut self.next_sdt_counter, &mut out);
                let extra_pids = if self.mark_discontinuity {
                    self.access.media_pids()
                } else {
                    Vec::new()
                };
                append_resumed_packet(
                    &mut self.mark_discontinuity,
                    None,
                    &extra_pids,
                    &self.last_cc,
                    self.access.pmt_pid,
                    pkt,
                    &mut out,
                );
                self.locked = true;
                resumed = Some(GateResume::AccessPoint);
            } else if self.scanned >= self.max_scan_packets {
                // Prefer a known media PID for the PID-specific discontinuity indicator.
                let extra_pids = if self.mark_discontinuity {
                    self.access.media_pids()
                } else {
                    Vec::new()
                };
                append_resumed_packet(
                    &mut self.mark_discontinuity,
                    self.access.video_pid.or(self.access.audio_only_pid),
                    &extra_pids,
                    &self.last_cc,
                    self.access.pmt_pid,
                    pkt,
                    &mut out,
                );
                self.locked = true;
                resumed = Some(GateResume::ScanBudget);
            } else {
                withheld_bytes += TS_PACKET_LEN;
            }
            if self.locked {
                record_cc_at(&mut self.last_cc, &mut self.last_cc_hit, pkt);
                if let Some(last) = forwarded.last_mut().filter(|last| last.end == i) {
                    last.end += TS_PACKET_LEN;
                } else {
                    forwarded.push(i..i + TS_PACKET_LEN);
                }
            }
            // otherwise: drop this prefix packet and keep scanning.
            i += TS_PACKET_LEN;
        }
        self.buf.drain(0..i);
        // A gate opening part way through a piece, or an injected table,
        // changes the output length. Keep only the actual published bytes.
        out.shrink_to_fit();
        KeyframeGateOutput {
            forwarded,
            bytes: out,
            withheld_bytes,
            resumed,
        }
    }
}

/// Only emitted synthesized SDTs consume the gate's continuity sequence. Cached
/// PAT/PMT packets retain their upstream headers, and filtering consumes no counter.
/// Recognize a gate's leading PAT/PMT, optional SDT and adaptation-only markers
/// before the last discontinuity. Never include earlier media in a new access index.
pub fn has_gate_resume_prefix(bytes: &[u8], reset: usize) -> bool {
    let Some((prefix, resumed)) = bytes.split_at_checked(reset) else {
        return false;
    };
    let (packets, tail) = prefix.as_chunks::<TS_PACKET_LEN>();
    let [pat, pmt, rest @ ..] = packets else {
        return false;
    };
    let Some(marker) = resumed.first_chunk::<TS_PACKET_LEN>() else {
        return false;
    };
    if !tail.is_empty() || !ts_timing(marker).discontinuity || ts_pid(pat) != 0 {
        return false;
    }
    let Some(Some((program, pid))) = parse_pat_first_program(pat) else {
        return false;
    };
    let rest = match rest {
        [sdt, markers @ ..] if ts_pid(sdt) == SDT_PID => markers,
        _ => rest,
    };
    ts_pid(pmt) == pid
        && parse_pmt_streams(pmt, Some(program), true).is_some()
        && rest
            .iter()
            .all(|pkt| pkt[3] & 0x30 == 0x20 && ts_timing(pkt).discontinuity)
}

fn append_gate_tables(
    access: &VideoAccessPointState,
    next_sdt_counter: &mut u8,
    out: &mut Vec<u8>,
) {
    let Some(mut prefix) = access.table_prefix() else {
        return;
    };
    for packet in prefix.as_chunks_mut::<TS_PACKET_LEN>().0 {
        if ts_pid(packet) == SDT_PID {
            packet[3] = (packet[3] & 0xf0) | *next_sdt_counter;
            *next_sdt_counter = (*next_sdt_counter + 1) & 0x0f;
        }
    }
    out.extend_from_slice(&prefix);
}

fn is_psi_pid(pid: u16, pmt_pid: Option<u16>) -> bool {
    matches!(pid, 0x0000 | 0x0001 | 0x0002 | 0x0010..=0x0014) || pmt_pid == Some(pid)
}

#[cfg(test)]
fn record_cc(last_cc: &mut Vec<(u16, u8)>, packet: &[u8]) {
    record_cc_at(last_cc, &mut 0, packet);
}

/// Record `packet`'s continuity counter. `hit` is the index of the last PID recorded:
/// packets of one PID come in runs, so most packets update that entry without a search.
fn record_cc_at(last_cc: &mut Vec<(u16, u8)>, hit: &mut usize, packet: &[u8]) {
    let pid = ts_pid(packet);
    let has_payload = matches!((packet[3] >> 4) & 0x03, 0b01 | 0b11);
    if let Some(entry) = last_cc.get_mut(*hit).filter(|entry| entry.0 == pid) {
        if has_payload {
            entry.1 = packet[3] & 0x0f;
        }
        return;
    }
    if pid == 0x1fff {
        return;
    }
    let cc = packet[3] & 0x0f;
    if let Some(at) = last_cc.iter().position(|entry| entry.0 == pid) {
        *hit = at;
        if has_payload {
            last_cc[at].1 = cc;
        }
    } else {
        if last_cc.len() >= MAX_TRACKED_CC_PIDS {
            last_cc.remove(0);
        }
        *hit = last_cc.len();
        last_cc.push((pid, cc));
    }
}

fn lookup_cc(last_cc: &[(u16, u8)], pid: u16) -> Option<u8> {
    last_cc
        .iter()
        .rev()
        .find(|entry| entry.0 == pid)
        .map(|entry| entry.1)
}

fn append_resumed_packet(
    mark_discontinuity: &mut bool,
    marker_pid: Option<u16>,
    extra_pids: &[u16],
    last_cc: &[(u16, u8)],
    pmt_pid: Option<u16>,
    packet: &[u8],
    out: &mut Vec<u8>,
) {
    if !std::mem::take(mark_discontinuity) {
        out.extend_from_slice(packet);
        return;
    }

    let resumed_pid = ts_pid(packet);
    // ISO/IEC 13818-1 discontinuity_indicator is per-PID. Signal every other active
    // elementary/PCR PID using that PID's own last emitted continuity counter so
    // adaptation-only markers do not violate continuity on audio or PCR tracks.
    // A malformed PMT can name a PSI PID (PAT, or the PMT itself) as a media or PCR PID;
    // a marker is never sent on one.
    let markable = |pid: u16| pid != 0x1fff && pid != resumed_pid && !is_psi_pid(pid, pmt_pid);
    for (idx, &pid) in extra_pids.iter().enumerate() {
        if markable(pid) && !extra_pids[..idx].contains(&pid) {
            let cc = lookup_cc(last_cc, pid).unwrap_or(0);
            out.extend_from_slice(&discontinuity_packet(pid, cc));
        }
    }
    if let Some(m) = marker_pid {
        if markable(m) && !extra_pids.contains(&m) {
            let cc = lookup_cc(last_cc, m).unwrap_or(0);
            out.extend_from_slice(&discontinuity_packet(m, cc));
        }
    }

    if resumed_pid == 0x1fff || is_psi_pid(resumed_pid, pmt_pid) {
        out.extend_from_slice(packet);
        return;
    }

    let mut resumed = packet.to_vec();
    if !set_discontinuity_indicator(&mut resumed) {
        let cc = lookup_cc(last_cc, resumed_pid).unwrap_or(packet[3] & 0x0f);
        out.extend_from_slice(&discontinuity_packet(resumed_pid, cc));
    }
    out.extend_from_slice(&resumed);
}

fn set_discontinuity_indicator(packet: &mut [u8]) -> bool {
    let afc = (packet[3] >> 4) & 0x03;
    if matches!(afc, 0b10 | 0b11) && packet[4] >= 1 {
        packet[5] |= 0x80;
        true
    } else {
        false
    }
}

fn discontinuity_packet(pid: u16, continuity_counter: u8) -> [u8; TS_PACKET_LEN] {
    let mut packet = [0xff; TS_PACKET_LEN];
    packet[0] = TS_SYNC;
    packet[1] = ((pid >> 8) as u8) & 0x1f;
    packet[2] = pid as u8;
    packet[3] = 0x20 | continuity_counter;
    packet[4] = 183;
    packet[5] = 0x80;
    packet
}

/// PID (13-bit) of a TS packet.
pub fn ts_pid(pkt: &[u8]) -> u16 {
    (((pkt[1] & 0x1F) as u16) << 8) | pkt[2] as u16
}

/// True iff the payload_unit_start_indicator is set.
fn ts_pusi(pkt: &[u8]) -> bool {
    pkt[1] & 0x40 != 0
}

/// Byte offset of the payload within `pkt`, or `None` if the packet carries no payload.
pub(crate) fn ts_payload_offset(pkt: &[u8]) -> Option<usize> {
    let afc = (pkt[3] >> 4) & 0x03;
    let start = match afc {
        0b01 => 4,                   // payload only
        0b11 => 5 + pkt[4] as usize, // adaptation field, then payload
        _ => return None,            // 0b10 adaptation-only / 0b00 reserved
    };
    (start < TS_PACKET_LEN).then_some(start)
}

/// A complete audio PES header at the start of the TS payload.
fn audio_pes_start(packet: &[u8]) -> bool {
    if packet[0] != TS_SYNC || packet[1] & 0x80 != 0 || !ts_pusi(packet) || packet[3] & 0xc0 != 0 {
        return false;
    }
    let Some(offset) = ts_payload_offset(packet) else {
        return false;
    };
    let [0, 0, 1, 0xbd | 0xc0..=0xdf | 0xfd, hi, lo, flags, _, header_len, rest @ ..] =
        &packet[offset..]
    else {
        return false;
    };
    let header_len = *header_len as usize;
    flags & 0xc0 == 0x80
        && header_len <= rest.len()
        && 3 + header_len <= u16::from_be_bytes([*hi, *lo]) as usize
}

/// Candidate access point: video PES start (PUSI) with random_access_indicator or a
/// packet-local H.264 IDR / HEVC IRAP NAL, H.264 I-only access unit with an SPS, or MPEG-2
/// I-picture header. These heuristics
/// do not parse a complete picture or prove that its decoding dependencies are available.
fn is_random_access_point(pkt: &[u8], codec: Option<VideoCodec>) -> bool {
    if !ts_pusi(pkt) {
        return false;
    }
    ts_random_access_indicator(pkt) || payload_has_irap(pkt, codec)
}

fn ts_random_access_indicator(pkt: &[u8]) -> bool {
    let afc = (pkt[3] >> 4) & 0x03;
    if afc & 0b10 == 0 {
        return false; // no adaptation field
    }
    let af_len = pkt[4] as usize;
    af_len >= 1 && pkt[5] & 0x40 != 0
}

/// Scan packet-local PES elementary bytes for an Annex-B start code `00 00 01` followed
/// by a keyframe NAL for the stream's `codec`: H.264 IDR (5) or [`h264_entry_point`]'s
/// non-IDR form, or HEVC IRAP (16..=21).
/// Parameter sets alone do not contain a picture and must not open the gate.
/// The scan is codec-gated because the two codecs read the NAL-type bits differently (H.264 uses
/// `byte & 0x1F`, HEVC uses `(byte >> 1) & 0x3F`), so an H.264 slice type would otherwise be
/// interpreted under the wrong codec. Without a resolved codec, returns false and
/// leaves keyframe detection to the codec-agnostic random_access_indicator.
/// MPEG-2 instead requires its first complete picture header to be an I-picture.
fn payload_has_irap(pkt: &[u8], codec: Option<VideoCodec>) -> bool {
    let Some(codec) = codec else {
        return false;
    };
    let Some(off) = ts_payload_offset(pkt) else {
        return false;
    };
    let Some(elementary) = video_pes_elementary_payload(&pkt[off..]) else {
        return false;
    };
    match codec {
        VideoCodec::Mpeg2 => mpeg2_has_i_picture(elementary),
        VideoCodec::H264 => h264_entry_point(elementary),
        VideoCodec::Hevc => elementary
            .windows(4)
            .any(|w| w[..3] == [0, 0, 1] && matches!((w[3] >> 1) & 0x3F, 16..=21)),
    }
}

/// An IDR slice, or a non-IDR entry point: an SPS in an access unit whose delimiter says that
/// it has only I slices (`primary_pic_type` 0). Some encoders never send an IDR and repeat
/// that pair at every GOP instead, without the random_access_indicator. The pair has to be in
/// the first access unit, because output starts there.
fn h264_entry_point(elementary: &[u8]) -> bool {
    let (mut delimiters, mut only_i_slices, mut sps) = (0, false, false);
    for (at, w) in elementary.windows(4).enumerate() {
        if w[..3] != [0, 0, 1] {
            continue;
        }
        match w[3] & 0x1F {
            5 => return true,
            7 if delimiters == 1 => sps = true,
            9 => {
                delimiters += 1;
                if delimiters == 1 {
                    only_i_slices = elementary.get(at + 4).is_some_and(|byte| byte >> 5 == 0);
                }
            }
            _ => {}
        }
    }
    only_i_slices && sps
}

/// Borrow elementary bytes after a complete packet-local video PES header, bounded by
/// the available packet payload and, when nonzero, the declared PES end.
/// Split PES headers deliberately remain false negatives: reporting access on their
/// continuation would discard the earlier PES-start packet needed by the decoder.
fn video_pes_elementary_payload(payload: &[u8]) -> Option<&[u8]> {
    if payload.len() < 9
        || payload[..3] != [0, 0, 1]
        || !(0xe0..=0xef).contains(&payload[3])
        || payload[6] & 0xc0 != 0x80
    {
        return None;
    }
    let declared_length = u16::from_be_bytes([payload[4], payload[5]]) as usize;
    let end = if declared_length == 0 {
        payload.len()
    } else {
        (6 + declared_length).min(payload.len())
    };
    let start = 9 + payload[8] as usize;
    if start > end || !mpeg2_pes_optional_header_valid(payload[7], &payload[9..start]) {
        return None;
    }
    Some(&payload[start..end])
}

/// Inspect the first complete MPEG-2 picture header in elementary bytes. Split picture
/// headers remain false negatives. An I-picture indicates intra coding, not complete
/// decoding independence.
fn mpeg2_has_i_picture(elementary: &[u8]) -> bool {
    for (offset, code) in elementary.windows(4).enumerate() {
        if code == [0, 0, 1, 0] {
            // The first picture alone decides: a later I cannot make an earlier P/B
            // safe to include when cutting at the start of this PES packet.
            return elementary
                .get(offset + 4..offset + 8)
                .is_some_and(|header| (header[1] >> 3) & 7 == 1);
        }
    }
    false
}

/// Validate only the PES optional-header envelope needed before trusting picture bytes.
/// This is packet-local syntax validation, not timestamp interpretation or PES reassembly.
fn mpeg2_pes_optional_header_valid(flags: u8, mut data: &[u8]) -> bool {
    fn take<'a>(data: &mut &'a [u8], len: usize) -> Option<&'a [u8]> {
        let field = data.get(..len)?;
        *data = &data[len..];
        Some(field)
    }
    fn timestamp(field: &[u8], prefix: u8) -> bool {
        field[0] >> 4 == prefix && field[0] & 1 == 1 && field[2] & 1 == 1 && field[4] & 1 == 1
    }
    let valid = (|| -> Option<()> {
        match flags >> 6 {
            0 => {}
            1 => return None, // forbidden PTS_DTS_flags
            2 => {
                if !timestamp(take(&mut data, 5)?, 2) {
                    return None;
                }
            }
            3 => {
                if !timestamp(take(&mut data, 5)?, 3) || !timestamp(take(&mut data, 5)?, 1) {
                    return None;
                }
            }
            _ => unreachable!(),
        }
        if flags & 0x20 != 0 {
            let escr = take(&mut data, 6)?;
            if escr[0] & 4 == 0 || escr[2] & 4 == 0 || escr[4] & 4 == 0 || escr[5] & 1 == 0 {
                return None;
            }
        }
        if flags & 0x10 != 0 {
            let rate = take(&mut data, 3)?;
            if rate[0] & 0x80 == 0 || rate[2] & 1 == 0 {
                return None;
            }
        }
        if flags & 8 != 0 {
            let trick = take(&mut data, 1)?[0];
            if trick >> 5 > 4 || (trick >> 5 == 2 && trick & 7 != 7) {
                return None;
            }
        }
        if flags & 4 != 0 && take(&mut data, 1)?[0] & 0x80 == 0 {
            return None;
        }
        if flags & 2 != 0 {
            take(&mut data, 2)?; // previous_PES_packet_CRC: presence only
        }
        if flags & 1 != 0 {
            let extension = take(&mut data, 1)?[0];
            if extension & 0x0e != 0x0e {
                return None;
            }
            if extension & 0x80 != 0 {
                take(&mut data, 16)?; // PES_private_data
            }
            if extension & 0x40 != 0 {
                let len = take(&mut data, 1)?[0] as usize;
                take(&mut data, len)?; // opaque pack header, bounded by its own length
            }
            if extension & 0x20 != 0 {
                let sequence = take(&mut data, 2)?;
                if sequence[0] & 0x80 == 0 || sequence[1] & 0x80 == 0 {
                    return None;
                }
            }
            if extension & 0x10 != 0 && take(&mut data, 2)?[0] & 0xc0 != 0x40 {
                return None;
            }
            if extension & 1 != 0 {
                let length = take(&mut data, 1)?[0];
                if length & 0x80 == 0 {
                    return None;
                }
                let mut extra = take(&mut data, (length & 0x7f) as usize)?;
                let selector = take(&mut extra, 1)?[0];
                if selector & 0x80 != 0 {
                    if selector & 0x7e != 0x7e {
                        return None;
                    }
                    if selector & 1 == 0 && !timestamp(take(&mut extra, 5)?, 0xf) {
                        return None;
                    }
                }
                if !extra.iter().all(|&byte| byte == 0xff) {
                    return None;
                }
            }
        }
        data.iter().all(|&byte| byte == 0xff).then_some(())
    })();
    valid.is_some()
}

/// Only complete, current single-packet tables may replace the cached metadata. Multi-packet
/// PSI remains unsupported here; a fragment must not become a synthesized table prefix.
fn current_psi_section(pkt: &[u8], table_id: u8, minimum_length: usize) -> Option<(usize, usize)> {
    if !ts_pusi(pkt) {
        return None;
    }
    let sec = psi_section_start(pkt)?;
    if *pkt.get(sec)? != table_id || *pkt.get(sec + 5)? & 1 == 0 {
        return None;
    }
    let length = ((pkt.get(sec + 1)? & 0x0f) as usize) << 8 | *pkt.get(sec + 2)? as usize;
    let end = sec.checked_add(3)?.checked_add(length)?;
    (length >= minimum_length && end <= pkt.len()).then_some((sec, end - 4))
}

/// First real program of a current PAT, or no mapping when the table removes all programs.
fn parse_pat_first_program(pkt: &[u8]) -> Option<Option<(u16, u16)>> {
    let (sec, end) = current_psi_section(pkt, 0x00, 9)?;
    if (end - (sec + 8)) % 4 != 0 {
        return None;
    }
    let mut pos = sec + 8;
    while pos + 4 <= end {
        let program = ((pkt[pos] as u16) << 8) | pkt[pos + 1] as u16;
        let pid = (((pkt[pos + 2] & 0x1F) as u16) << 8) | pkt[pos + 3] as u16;
        if program != 0 {
            return Some(Some((program, pid)));
        }
        pos += 4;
    }
    Some(None)
}

/// Elementary-stream video codec, as identified from the PMT `stream_type`. Determines which
/// Annex-B NAL layout [`payload_has_irap`] scans for.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum VideoCodec {
    Mpeg2,
    H264,
    Hevc,
}

struct PmtStreams {
    pcr_pid: Option<u16>,
    video: Option<(u16, VideoCodec)>,
    audio_pids: Vec<u16>,
}

/// Parse a PMT packet, returning its PCR PID, the first recognized video stream
/// (H.264 `0x1b`, HEVC `0x24`, or MPEG-2 `0x02` when enabled), and recognized audio PIDs.
fn parse_pmt_streams(pkt: &[u8], program: Option<u16>, allow_mpeg2: bool) -> Option<PmtStreams> {
    let (sec, end) = current_psi_section(pkt, 0x02, 13)?;
    let table_program = u16::from_be_bytes([pkt[sec + 3], pkt[sec + 4]]);
    if program != Some(table_program) {
        return None;
    }
    let raw_pcr = u16::from_be_bytes([*pkt.get(sec + 8)? & 0x1F, *pkt.get(sec + 9)?]);
    let pcr_pid = (raw_pcr != 0x1FFF).then_some(raw_pcr);
    let program_info_length =
        ((pkt.get(sec + 10)? & 0x0F) as usize) << 8 | *pkt.get(sec + 11)? as usize;
    let mut pos = sec + 12 + program_info_length;
    let mut video = None;
    let mut audio_pids = Vec::new();
    while pos + 5 <= end {
        let stream_type = pkt[pos];
        let epid = (((pkt[pos + 1] & 0x1F) as u16) << 8) | pkt[pos + 2] as u16;
        let es_info_length = ((pkt[pos + 3] & 0x0F) as usize) << 8 | pkt[pos + 4] as usize;
        let desc_end = pos + 5 + es_info_length;
        if desc_end > end {
            return None;
        }
        let desc = &pkt[pos + 5..desc_end];
        if video.is_none() {
            video = match stream_type {
                0x02 if allow_mpeg2 => Some((epid, VideoCodec::Mpeg2)),
                0x1B => Some((epid, VideoCodec::H264)),
                0x24 => Some((epid, VideoCodec::Hevc)),
                _ => None,
            };
        }
        if crate::audio::is_pmt_audio_stream(stream_type, desc) && !audio_pids.contains(&epid) {
            audio_pids.push(epid);
        }
        pos = desc_end;
    }
    (pos == end).then_some(PmtStreams {
        pcr_pid,
        video,
        audio_pids,
    })
}

/// Start offset of the PSI section within a table packet (skips payload offset + pointer_field).
fn psi_section_start(pkt: &[u8]) -> Option<usize> {
    let po = ts_payload_offset(pkt)?;
    let pointer = *pkt.get(po)? as usize;
    let sec = po + 1 + pointer;
    (sec < TS_PACKET_LEN).then_some(sec)
}

/// CRC-32/MPEG-2 (poly 0x04C11DB7, MSB-first, init 0xFFFFFFFF, no final XOR) — the CRC used by
/// MPEG-2 PSI/SI sections. Canonical impl for the workspace; `engine`'s RTMP→TS PSI
/// synthesis reuses it rather than keeping its own copy.
pub fn mpeg_crc32(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in data {
        crc ^= (byte as u32) << 24;
        for _ in 0..8 {
            crc = if crc & 0x8000_0000 != 0 {
                (crc << 1) ^ 0x04C1_1DB7
            } else {
                crc << 1
            };
        }
    }
    crc
}

/// Build a single-packet SDT on PID 0x0011 advertising `service_name` for `service_id`, with
/// `service_provider_name = "outpace"`. `service_name` must already be sanitized/bounded by
/// [`sanitize_service_name`] so the section fits one packet. Starts at continuity counter
/// zero; an owner repeating the packet must assign its output continuity sequence.
fn build_sdt(service_id: u16, service_name: &str) -> [u8; TS_PACKET_LEN] {
    build_sdt_with_transport(service_id, service_name, 1)
}

fn build_sdt_with_transport(
    service_id: u16,
    service_name: &str,
    transport_stream_id: u16,
) -> [u8; TS_PACKET_LEN] {
    let name = service_name.as_bytes();

    // Service descriptor (0x48): service_type + provider + service_name.
    let mut desc = vec![
        SERVICE_DESCRIPTOR_TAG,
        (3 + SERVICE_PROVIDER_NAME.len() + name.len()) as u8, // descriptor_length
        0x01,                                                 // service_type = digital television
        SERVICE_PROVIDER_NAME.len() as u8,
    ];
    desc.extend_from_slice(SERVICE_PROVIDER_NAME);
    desc.push(name.len() as u8);
    desc.extend_from_slice(name);

    // SDT section (table_id through CRC).
    let mut sec = Vec::new();
    sec.push(SDT_TABLE_ID);
    let section_length = 8 + 5 + desc.len() + 4; // tsid..reserved, loop header, descriptors, CRC
    sec.push(0xF0 | ((section_length >> 8) as u8 & 0x0F)); // syntax=1 + reserved bits + len hi
    sec.push((section_length & 0xFF) as u8);
    sec.extend_from_slice(&transport_stream_id.to_be_bytes());
    sec.push(0xC1); // version 0, current_next_indicator = 1
    sec.push(0x00); // section_number
    sec.push(0x00); // last_section_number
    sec.extend_from_slice(&[0xFF, 0x01]); // original_network_id
    sec.push(0xFF); // reserved_future_use
    sec.extend_from_slice(&service_id.to_be_bytes());
    sec.push(0xFC); // reserved(6) + EIT_schedule=0 + EIT_present_following=0
    let dll = desc.len();
    sec.push(0x80 | ((dll >> 8) as u8 & 0x0F)); // running_status=running + free_CA=0 + len hi
    sec.push((dll & 0xFF) as u8);
    sec.extend_from_slice(&desc);
    let crc = mpeg_crc32(&sec);
    sec.extend_from_slice(&crc.to_be_bytes());

    // Wrap into a payload-only TS packet, PUSI set, pointer_field 0, rest padded 0xFF.
    let mut pkt = [0xFFu8; TS_PACKET_LEN];
    pkt[0] = TS_SYNC;
    pkt[1] = 0x40 | ((SDT_PID >> 8) as u8 & 0x1F); // PUSI = 1
    pkt[2] = (SDT_PID & 0xFF) as u8;
    pkt[3] = 0x10; // AFC = 01 (payload only), CC = 0
    pkt[4] = 0x00; // pointer_field
    pkt[5..5 + sec.len()].copy_from_slice(&sec);
    pkt
}

/// Turn a raw title into an SDT `service_name`: trim, strip control characters, and byte-cap on a
/// UTF-8 boundary so the whole SDT section fits one TS packet. Returns `None` if nothing remains.
fn sanitize_service_name(raw: &str) -> Option<String> {
    let stripped: String = raw.trim().chars().filter(|c| !c.is_control()).collect();
    let stripped = stripped.trim();
    if stripped.is_empty() {
        return None;
    }
    let mut end = stripped.len().min(MAX_SERVICE_NAME_BYTES);
    while !stripped.is_char_boundary(end) {
        end -= 1;
    }
    Some(stripped[..end].to_string())
}

/// Read the first SDT `service_name` from a run of 188-aligned TS packets, if present.
pub fn read_sdt_service_name(ts: &[u8]) -> Option<String> {
    for pkt in ts.as_chunks::<TS_PACKET_LEN>().0.iter() {
        if pkt[0] != TS_SYNC || ts_pid(pkt) != SDT_PID {
            continue;
        }
        let Some(sec) = psi_section_start(pkt) else {
            continue;
        };
        if *pkt.get(sec)? != SDT_TABLE_ID {
            continue;
        }
        // sec + table_id(1) + section_length(2) + tsid..reserved(8) = first service loop entry.
        let mut pos = sec + 3 + 8;
        pos += 3; // service_id(2) + EIT flags(1)
        let dll = (((*pkt.get(pos)? & 0x0F) as usize) << 8) | *pkt.get(pos + 1)? as usize;
        pos += 2;
        let end = (pos + dll).min(TS_PACKET_LEN);
        while pos + 2 <= end {
            let tag = pkt[pos];
            let len = pkt[pos + 1] as usize;
            if tag == SERVICE_DESCRIPTOR_TAG {
                let mut p = pos + 2 + 1; // skip service_type
                let provlen = *pkt.get(p)? as usize;
                p += 1 + provlen;
                let namelen = *pkt.get(p)? as usize;
                p += 1;
                let name = pkt.get(p..p + namelen)?;
                return String::from_utf8(name.to_vec()).ok();
            }
            pos += 2 + len;
        }
    }
    None
}

impl Default for KeyframeGate {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests;
