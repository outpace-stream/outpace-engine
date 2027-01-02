//! Single-writer session history. Readers never pin an entry in the deque.
//! Positions count chunks, including across gaps and converter generations.
use crate::session::StreamEvent;
use crate::startup::StartupBufferConfig;
use bytes::Bytes;
use media::mpegts::{VideoAccessPointState, TS_PACKET_LEN};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use stream_core::{StartupPrebufferPhase, StartupPrebufferStats};
use tokio::sync::{
    broadcast::error::{RecvError, TryRecvError},
    Notify,
};

pub const DEFAULT_RING_BYTES: usize = 24 * 1024 * 1024;

#[derive(Clone, Copy, Debug)]
pub struct RingConfig {
    pub startup: StartupBufferConfig,
    pub max_bytes: usize,
    pub depth: usize,
}

impl RingConfig {
    pub(crate) fn startup_bytes(self) -> usize {
        ((self.max_bytes - self.max_bytes.div_ceil(8)) / TS_PACKET_LEN).max(1) * TS_PACKET_LEN
    }

    pub(crate) fn startup_entries(self) -> usize {
        (self.entries() - self.entries().div_ceil(4)).max(1)
    }

    pub(crate) fn entries(self) -> usize {
        // A 1 MiB source piece can become 32 converter writes. Do not preallocate.
        self.depth.saturating_mul(32).clamp(1, 65536)
    }
}

#[derive(Default, Debug, Clone, Copy, serde::Serialize)]
pub struct RingStats {
    pub retained_ms: u64,
    pub retained_bytes: usize,
    pub max_viewer_lag_ms: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Entry {
    pub bytes: Bytes,
    pub end_ms: u64,
    pub generation: Option<u64>,
    pub gap: bool,
    pub reset: Option<usize>,
    // At most one index record per chunk, including audio-only streams.
    access: Option<(usize, Bytes)>,
}

impl From<Bytes> for Entry {
    fn from(bytes: Bytes) -> Self {
        Self {
            bytes,
            end_ms: 0,
            generation: None,
            gap: false,
            reset: None,
            access: None,
        }
    }
}

#[derive(Default)]
pub(crate) struct AccessIndex {
    state: VideoAccessPointState,
    tables: Bytes,
}

impl AccessIndex {
    pub fn reset(&mut self) {
        self.state.reset();
    }
    pub fn index(&mut self, entry: &mut Entry, from: usize) {
        self.state.enable_mpeg2();
        for (i, pkt) in entry.bytes[from..]
            .as_chunks::<TS_PACKET_LEN>()
            .0
            .iter()
            .enumerate()
        {
            if self.state.observe_start(pkt) && entry.access.is_none() {
                if let Some((pat, pmt)) = self.state.program_tables() {
                    // Audio-only chunks can all be access points. Share the
                    // two-packet prefix until either actual table changes.
                    if !self.tables.starts_with(pat) || !self.tables.ends_with(pmt) {
                        self.tables = Bytes::from([pat, pmt].concat());
                    }
                    entry.access = Some((from + i * TS_PACKET_LEN, self.tables.clone()));
                }
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct Window {
    entries: VecDeque<Entry>,
    bytes: usize,
    oldest_ms: u64,
    next: u64,
    epoch: u64,
    release: Option<u64>,
    closed: bool,
    waiting: bool,
    collecting: RingStats,
}

impl Window {
    fn first(&self) -> u64 {
        self.next - self.entries.len() as u64
    }
    fn end(&self) -> u64 {
        self.entries.back().map_or(0, |e| e.end_ms)
    }
    fn lag(&self, pos: u64) -> u64 {
        let prior = pos.saturating_sub(self.first()) as usize;
        let start = if prior == 0 {
            self.oldest_ms
        } else {
            self.entries.get(prior - 1).map_or(self.end(), |e| e.end_ms)
        };
        self.end().saturating_sub(start)
    }
    fn trim(&mut self, config: RingConfig, support: bool) {
        let max_ms = config.startup.target_ms.saturating_add(5_000);
        while self.bytes > config.max_bytes
            || self.entries.len() > config.entries()
            || self.entries.len() > 1
                && (support || self.end().saturating_sub(self.oldest_ms) > max_ms)
        {
            let removed = self.entries.pop_front().unwrap();
            self.bytes -= removed.bytes.len();
            self.oldest_ms = removed.end_ms;
        }
    }
    fn start(&self, config: RingConfig, kind: ReaderKind, lagged: bool) -> Cursor {
        if (self.closed || config.startup.target_ms == 0) && !lagged {
            return Cursor::at(self.next);
        }
        if config.startup.target_ms == 0 {
            return Cursor::at(self.next.saturating_sub(1));
        }
        // A reader at the eviction edge immediately falls off again. Reserve
        // space in every dimension, including on low-rate streams whose chunks
        // fill the entry budget before either of the other limits.
        let (byte_limit, entry_limit, target) = match kind {
            ReaderKind::NativeHls if !lagged => (
                config.startup_bytes(),
                config.startup_entries(),
                config.startup.target_ms.saturating_add(4_000),
            ),
            // A converter may stop draining as soon as the child's pipe fills.
            ReaderKind::Converter | ReaderKind::NativeHls => (
                config.max_bytes / 2,
                config.entries() / 2,
                config.startup.target_ms,
            ),
            ReaderKind::Viewer => (
                config.max_bytes - config.max_bytes.div_ceil(4),
                config.startup_entries(),
                config.startup.target_ms,
            ),
        };
        let mut bytes = 0;
        let mut start = self.next;
        for e in self.entries.iter().rev().take(entry_limit.max(1)) {
            if start <= self.epoch {
                break;
            }
            bytes += e.bytes.len();
            if start < self.next && (bytes > byte_limit || self.lag(start - 1) > target) {
                break;
            }
            start -= 1;
        }
        let index = (start - self.first()) as usize;
        for (offset, e) in self.entries.iter().enumerate().skip(index) {
            if let Some((skip, tables)) = &e.access {
                return Cursor {
                    pos: self.first() + offset as u64,
                    skip: *skip,
                    prefix: Some(tables.clone()),
                    gap_seen: true,
                };
            }
        }
        // Sparse/broken PSI or no complete access point yet: give the consumer's
        // normal bounded gate a chance to lock on the following live media.
        let mut cursor = Cursor::at(start);
        cursor.skip = self
            .entries
            .get(index)
            .and_then(|entry| entry.reset)
            .unwrap_or_default();
        cursor
    }
}

pub(crate) struct Ring {
    config: RingConfig,
    window: Mutex<Window>,
    changed: Notify,
    pub support: AtomicU64,
    readers: AtomicU64,
}

impl Ring {
    pub fn new(config: RingConfig) -> Arc<Self> {
        assert!(config.max_bytes >= TS_PACKET_LEN);
        Arc::new(Self {
            config,
            window: Mutex::new(Window {
                release: (config.startup.target_ms == 0).then_some(0),
                ..Default::default()
            }),
            changed: Notify::new(),
            support: AtomicU64::new(0),
            readers: AtomicU64::new(0),
        })
    }
    pub fn collecting(&self, bytes: usize, ms: u64) {
        self.window.lock().unwrap().collecting = RingStats {
            retained_bytes: bytes,
            retained_ms: ms,
            max_viewer_lag_ms: 0,
        };
    }
    pub fn release(&self, entries: VecDeque<Entry>, bytes: usize) {
        let mut w = self.window.lock().unwrap();
        w.entries = entries;
        w.next = w.entries.len() as u64;
        w.bytes = bytes;
        w.release = Some(w.next);
        w.trim(self.config, self.support_only());
        drop(w);
        self.changed.notify_waiters();
    }
    fn support_only(&self) -> bool {
        self.support.load(Ordering::Relaxed) != 0 && self.readers.load(Ordering::Relaxed) == 0
    }
    pub fn append(&self, entry: Entry) {
        self.publish(std::iter::once(entry));
    }

    pub fn flush(&self, batch: &mut Vec<Entry>) {
        if !batch.is_empty() {
            self.publish(batch.drain(..));
        }
    }

    fn publish(&self, entries: impl Iterator<Item = Entry>) {
        let mut w = self.window.lock().unwrap();
        let support = self.support_only();
        let mut evicted = None;
        for entry in entries {
            if entry.gap
                || entry.reset.is_some()
                || w.entries
                    .back()
                    .is_some_and(|e| e.generation != entry.generation)
            {
                w.epoch = w.next;
            }
            // Evict before insertion so a full power-of-two deque does not double
            // just to accommodate one transient entry. Drop the usual single eviction
            // (potentially the last owner of a large payload) outside the mutex.
            let limit = self.config.startup.target_ms.saturating_add(5_000);
            while !w.entries.is_empty()
                && (support
                    || w.entries.len() >= self.config.entries()
                    || w.bytes > self.config.max_bytes - entry.bytes.len()
                    || entry.end_ms.saturating_sub(w.oldest_ms) > limit)
            {
                let removed = w.entries.pop_front().unwrap();
                w.bytes -= removed.bytes.len();
                w.oldest_ms = removed.end_ms;
                evicted = Some(removed);
            }
            w.bytes += entry.bytes.len();
            w.entries.push_back(entry);
            w.next += 1;
        }
        let wake = std::mem::take(&mut w.waiting);
        drop(w);
        drop(evicted);
        if wake {
            self.changed.notify_waiters();
        }
    }
    pub fn closed(&self) -> bool {
        self.window.lock().unwrap().closed
    }
    pub fn close(&self) {
        self.window.lock().unwrap().closed = true;
        self.changed.notify_waiters();
    }
    pub fn stats(&self, readers: impl Iterator<Item = u64>) -> RingStats {
        let w = self.window.lock().unwrap();
        if w.release.is_none() {
            return w.collecting;
        }
        RingStats {
            retained_ms: w.lag(w.first()),
            retained_bytes: w.bytes,
            max_viewer_lag_ms: readers.map(|p| w.lag(p)).max().unwrap_or(0),
        }
    }
    pub fn startup(&self) -> StartupPrebufferStats {
        let w = self.window.lock().unwrap();
        let target_ms = self.config.startup.target_ms;
        StartupPrebufferStats {
            target_ms,
            reservoir_ms: if w.release.is_none() {
                w.collecting.retained_ms
            } else {
                0
            },
            phase: if target_ms == 0 {
                StartupPrebufferPhase::Disabled
            } else if w.release.is_none() {
                StartupPrebufferPhase::Collecting
            } else {
                StartupPrebufferPhase::Released
            },
        }
    }
}

struct Cursor {
    pos: u64,
    skip: usize,
    prefix: Option<Bytes>,
    gap_seen: bool,
}
impl Cursor {
    fn at(pos: u64) -> Self {
        Self {
            pos,
            skip: 0,
            prefix: None,
            gap_seen: false,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReaderKind {
    Viewer,
    NativeHls,
    Converter,
}

pub struct Receiver {
    ring: Option<Arc<Ring>>,
    cursor: Cursor,
    progress: Arc<AtomicU64>,
    boundary: Option<u64>,
    kind: ReaderKind,
    resume_hls: bool,
}

impl Drop for Receiver {
    fn drop(&mut self) {
        if let Some(ring) = &self.ring {
            ring.readers.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl Receiver {
    pub(crate) fn subscribe(weak: &Weak<Ring>, kind: ReaderKind) -> Self {
        let ring = weak.upgrade();
        let (cursor, boundary) = if let Some(ring) = &ring {
            ring.readers.fetch_add(1, Ordering::Relaxed);
            let w = ring.window.lock().unwrap();
            (w.start(ring.config, kind, false), w.release.map(|_| w.next))
        } else {
            (Cursor::at(0), Some(0))
        };
        Self {
            progress: Arc::new(AtomicU64::new(cursor.pos)),
            ring,
            cursor,
            boundary,
            kind,
            resume_hls: false,
        }
    }
    pub(crate) fn progress(&self) -> Arc<AtomicU64> {
        self.progress.clone()
    }
    /// Whether this reader consumed the fixed head at subscription or cold release.
    pub fn replay_complete(&self) -> bool {
        self.boundary.is_some_and(|b| self.cursor.pos >= b)
    }
    pub fn try_recv(&mut self) -> Result<StreamEvent, TryRecvError> {
        let Some(ring) = &self.ring else {
            return Err(TryRecvError::Closed);
        };
        let mut w = ring.window.lock().unwrap();
        if self.boundary.is_none() {
            self.boundary = w.release;
        }
        // An HLS converter can take longer to reap and restart than the
        // entire history lasts. Rebase at its first subsequent read so one
        // continuous outage costs one recovery, even on a tiny ring.
        if std::mem::take(&mut self.resume_hls) {
            self.cursor = w.start(ring.config, self.kind, true);
            self.cursor.gap_seen = true;
            self.progress.store(self.cursor.pos, Ordering::Relaxed);
        }
        if self.cursor.pos < w.first() {
            let from = self.cursor.pos;
            self.cursor = w.start(ring.config, self.kind, true);
            self.cursor.gap_seen = true;
            self.progress.store(self.cursor.pos, Ordering::Relaxed);
            self.resume_hls = self.kind != ReaderKind::Viewer;
            return Err(TryRecvError::Lagged(self.cursor.pos - from));
        }
        let Some(entry) = w.entries.get((self.cursor.pos - w.first()) as usize) else {
            if w.closed {
                drop(w);
                self.ring = None;
                return Err(TryRecvError::Closed);
            }
            w.waiting = true;
            return Err(TryRecvError::Empty);
        };
        if entry.gap && !self.cursor.gap_seen {
            if entry.bytes.is_empty() {
                self.cursor = Cursor::at(self.cursor.pos + 1);
                self.progress.store(self.cursor.pos, Ordering::Relaxed);
            } else {
                self.cursor.gap_seen = true;
            }
            return Ok(StreamEvent::Discontinuity);
        }
        let bytes = if let Some(prefix) = self.cursor.prefix.take() {
            prefix
        } else {
            let bytes = if self.cursor.skip == 0 {
                entry.bytes.clone()
            } else {
                entry.bytes.slice(self.cursor.skip..)
            };
            self.cursor = Cursor::at(self.cursor.pos + 1);
            self.progress.store(self.cursor.pos, Ordering::Relaxed);
            bytes
        };
        Ok(match entry.generation {
            Some(generation) => StreamEvent::NormalizedData { bytes, generation },
            None => StreamEvent::Data(bytes),
        })
    }
    /// Observe release without advancing this reader (used before sending headers).
    pub async fn wait_release(&self) {
        let Some(ring) = &self.ring else {
            return;
        };
        loop {
            let changed = ring.changed.notified();
            {
                let w = ring.window.lock().unwrap();
                if w.release.is_some() || w.closed {
                    return;
                }
            }
            changed.await;
        }
    }

    pub async fn recv(&mut self) -> Result<StreamEvent, RecvError> {
        match self.try_recv() {
            Ok(event) => return Ok(event),
            Err(TryRecvError::Closed) => return Err(RecvError::Closed),
            Err(TryRecvError::Lagged(n)) => return Err(RecvError::Lagged(n)),
            Err(TryRecvError::Empty) => {}
        }
        loop {
            let ring = self.ring.clone().ok_or(RecvError::Closed)?;
            // Construct before checking so notify_waiters cannot fall in the gap.
            let changed = ring.changed.notified();
            match self.try_recv() {
                Ok(event) => return Ok(event),
                Err(TryRecvError::Closed) => return Err(RecvError::Closed),
                Err(TryRecvError::Lagged(n)) => return Err(RecvError::Lagged(n)),
                Err(TryRecvError::Empty) => changed.await,
            }
        }
    }
}

#[cfg(test)]
mod tests;
