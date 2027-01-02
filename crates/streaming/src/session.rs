//! One shared download per stream, fanned out to many subscribers via a bounded history.
//! Exactly one [`TsSource`] is pulled regardless of how many clients are attached.

use crate::ring::{ReaderKind, Ring};
pub use crate::ring::{Receiver, RingConfig, RingStats, DEFAULT_RING_BYTES};
use crate::startup::{StartupBufferConfig, StartupBufferedSource};
use bytes::Bytes;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError};
use stream_core::StreamMetadata;
use stream_core::{SourceStats, StatsHandle, TsSource};
#[cfg(test)]
use tokio::sync::broadcast;
use tokio::sync::{watch, Mutex};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamEvent {
    Data(Bytes),
    /// Ordered chunk epoch, independent of coalescing latest-value state watches.
    NormalizedData {
        bytes: Bytes,
        generation: u64,
    },
    Discontinuity,
}

/// A live session: pulls from one `TsSource` and broadcasts TS chunks to subscribers.
pub struct Session<C = ()> {
    ring: std::sync::Weak<Ring>,
    startup: Option<StartupBufferConfig>,
    /// Every live [`Subscription`]: the subscriber count is this registry's length, so the
    /// count and the client list can never disagree.
    clients: Arc<std::sync::Mutex<ClientRegistry>>,
    support_pins: AtomicU64,
    context: C,
    /// When the pump last published a media chunk, as [`OutputClock`] ticks; zero before the
    /// first chunk. Written by the pump only, and amortized: see [`OUTPUT_STAMP_EVERY`].
    last_output: Arc<AtomicU64>,
    output_clock: OutputClock,
    stats: Arc<Mutex<SourceStats>>,
    live_stats: Option<StatsHandle>,
    metadata: StreamMetadata,
    /// Where the descriptor came from, captured from the source like `metadata`.
    resolution: Option<stream_core::ResolutionProvenance>,
    playback_state: Option<stream_core::playback::PlaybackStateHandle>,
    control: std::sync::Mutex<Option<crate::worker::WorkerControl>>,
    cancel: watch::Sender<bool>,
    completed: watch::Receiver<bool>,
    // Manager-created sessions share its cleanup owner. Standalone sessions retain
    // a private owner, destroyed only after cancellation has transferred their join.
    standalone_cleanup: Option<crate::worker::CleanupTracker>,
}

impl<C> Drop for Session<C> {
    fn drop(&mut self) {
        self.cancel();
    }
}

/// Most client entries a [`ClientSnapshot`] carries. The count stays exact past it; only the
/// reported list is truncated (oldest subscriptions first).
pub const CLIENT_LIST_CAP: usize = 64;

/// One subscription as reported by the HTTP API.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClientInfo {
    /// TCP peer of the HTTP request that opened the subscription, canonicalized so an
    /// IPv4-mapped IPv6 peer reads as IPv4. `None` until the HTTP layer records it, or for a
    /// connection served without peer information.
    pub address: Option<IpAddr>,
    /// Unix seconds when the subscription was opened.
    pub since: u64,
    /// How the subscription's viewer consumes the stream.
    pub output: Output,
}

/// The kind of playback a subscription serves, recorded once when the HTTP layer opens it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Output {
    /// A continuous MPEG-TS response (native, compatibility or lease playback).
    #[default]
    Ts,
    /// A compatibility HLS lease on the live edge.
    Hls,
    /// A compatibility HLS lease replaying retained history.
    Timeshift,
    /// A renderer fetching a cast stream, or the cast request that started it.
    Cast,
}

impl Output {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ts => "ts",
            Self::Hls => "hls",
            Self::Timeshift => "timeshift",
            Self::Cast => "cast",
        }
    }

    fn bit(self) -> u8 {
        1 << (self as u8)
    }
}

/// A set of [`Output`]s.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Outputs(u8);

impl Outputs {
    pub fn insert(&mut self, output: Output) {
        self.0 |= output.bit();
    }

    pub fn contains(self, output: Output) -> bool {
        self.0 & output.bit() != 0
    }

    /// Members in a fixed order.
    pub fn iter(self) -> impl Iterator<Item = Output> {
        [Output::Ts, Output::Hls, Output::Timeshift, Output::Cast]
            .into_iter()
            .filter(move |output| self.contains(*output))
    }
}

/// A consistent `(count, list)` view of a session's subscriptions, taken under one lock.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClientSnapshot {
    pub count: u64,
    /// The `count` oldest subscriptions, at most [`CLIENT_LIST_CAP`] of them.
    pub clients: Vec<ClientInfo>,
    /// The outputs of every subscription, including those past the list cap.
    pub outputs: Outputs,
}

/// Tokio's clock inside a runtime, so tests that pause time also move the idle timer.
pub fn monotonic_now() -> std::time::Instant {
    if tokio::runtime::Handle::try_current().is_ok() {
        tokio::time::Instant::now().into_std()
    } else {
        std::time::Instant::now()
    }
}

/// Entries are appended in subscription order. There is one entry per live
/// [`Subscription`], each of which already owns a broadcast receiver, so the registry grows
/// only with state that exists anyway; reporting is capped separately.
struct ClientRegistry {
    next_id: u64,
    entries: Vec<(u64, ClientInfo, Arc<AtomicU64>)>,
    idle_since: Option<std::time::Instant>,
}

impl Default for ClientRegistry {
    fn default() -> Self {
        Self {
            next_id: 0,
            entries: Vec::new(),
            idle_since: Some(monotonic_now()),
        }
    }
}

/// Most chunks the pump publishes back to back (its source never waiting) before it reads the
/// clock again. Bounds how stale [`Session::output_idle`] can be during a burst.
const OUTPUT_STAMP_EVERY: u32 = 256;

/// Millisecond ticks since a session was created, offset by one so that zero can mean
/// "no output yet" in a single atomic. A `u64` of milliseconds never wraps in practice.
///
/// Linux and Android read `CLOCK_MONOTONIC_COARSE` (one tick resolution, a few ms, which is
/// ample for a seconds-scale stall threshold) because the pump reads it each time its source
/// waits;
/// other platforms, and kernels without the coarse clock, use [`std::time::Instant`].
#[derive(Clone, Copy)]
struct OutputClock {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    origin_ms: u64,
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    origin: std::time::Instant,
}

impl OutputClock {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn new() -> Self {
        Self {
            origin_ms: coarse_monotonic_ms(),
        }
    }

    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    fn new() -> Self {
        Self {
            origin: std::time::Instant::now(),
        }
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn elapsed_ms(&self) -> u64 {
        coarse_monotonic_ms().saturating_sub(self.origin_ms)
    }

    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn now(&self) -> u64 {
        self.elapsed_ms().min(u64::MAX - 1) + 1
    }

    fn since(&self, tick: u64) -> std::time::Duration {
        std::time::Duration::from_millis(self.now().saturating_sub(tick))
    }
}

/// `CLOCK_MONOTONIC_COARSE` in milliseconds, falling back to a process-wide
/// [`std::time::Instant`] origin when the kernel lacks the coarse clock.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn coarse_monotonic_ms() -> u64 {
    static FALLBACK_ORIGIN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid, writable timespec for the duration of the call.
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_COARSE, &mut ts) } == 0 {
        let secs = u64::try_from(ts.tv_sec).unwrap_or(0);
        let nanos = u64::try_from(ts.tv_nsec).unwrap_or(0);
        return secs.saturating_mul(1000).saturating_add(nanos / 1_000_000);
    }
    let origin = FALLBACK_ORIGIN.get_or_init(std::time::Instant::now);
    u64::try_from(origin.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// A subscription that removes its client entry (and so decrements the live subscriber
/// count) on drop.
pub struct Subscription {
    pub rx: Receiver,
    clients: Arc<std::sync::Mutex<ClientRegistry>>,
    id: u64,
}

impl Subscription {
    /// Record the peer address of the HTTP request that owns this subscription. Called once
    /// per subscription, never per chunk.
    pub fn set_client_address(&self, address: IpAddr) {
        let mut clients = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, info, _)) = clients.entries.iter_mut().find(|(id, _, _)| *id == self.id) {
            info.address = Some(address.to_canonical());
        }
    }

    /// Record what kind of playback this subscription serves (default [`Output::Ts`]).
    /// Called when the HTTP layer opens it or switches its view, never per chunk.
    pub fn set_output(&self, output: Output) {
        let mut clients = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, info, _)) = clients.entries.iter_mut().find(|(id, _, _)| *id == self.id) {
            info.output = output;
        }
    }
}

/// Logical support ownership, separate from playback subscriptions.
pub struct SupportPin<C = ()> {
    session: Arc<Session<C>>,
}

impl<C> Drop for SupportPin<C> {
    fn drop(&mut self) {
        self.session.support_pins.fetch_sub(1, Ordering::SeqCst);
        if let Some(ring) = self.session.ring.upgrade() {
            ring.support.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl<C> SupportPin<C> {
    pub fn session(&self) -> &Arc<Session<C>> {
        &self.session
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut clients = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(index) = clients.entries.iter().position(|(id, _, _)| *id == self.id) {
            clients.entries.remove(index);
            if clients.entries.is_empty() {
                clients.idle_since = Some(monotonic_now());
            }
        }
    }
}

impl<C> Session<C> {
    /// Application-owned state, constructed once and never touched by the pump.
    pub fn context(&self) -> &C {
        &self.context
    }

    pub fn support_pin(self: &Arc<Self>) -> SupportPin<C> {
        self.support_pins.fetch_add(1, Ordering::SeqCst);
        if let Some(ring) = self.ring.upgrade() {
            ring.support.fetch_add(1, Ordering::Relaxed);
        }
        SupportPin {
            session: self.clone(),
        }
    }

    pub fn support_pin_count(&self) -> u64 {
        self.support_pins.load(Ordering::SeqCst)
    }

    /// Start pulling from `source` in a background task, broadcasting chunks. The pump stops
    /// when the source ends. Standalone sources have no startup delay or replay.
    pub fn start(source: Box<dyn TsSource>, buffer: usize) -> Arc<Self>
    where
        C: Default,
    {
        let cleanup = crate::worker::CleanupTracker::default();
        let mut session = Self::start_with_cleanup(source, buffer, &cleanup);
        Arc::get_mut(&mut session).unwrap().standalone_cleanup = Some(cleanup);
        session
    }

    pub fn start_with_cleanup(
        source: Box<dyn TsSource>,
        buffer: usize,
        cleanup: &crate::worker::CleanupTracker,
    ) -> Arc<Self>
    where
        C: Default,
    {
        Self::start_ring(
            source,
            RingConfig {
                startup: StartupBufferConfig {
                    target_ms: 0,
                    ..Default::default()
                },
                depth: buffer,
                max_bytes: DEFAULT_RING_BYTES,
            },
            cleanup,
            None,
        )
    }

    pub fn start_ring(
        source: Box<dyn TsSource>,
        config: RingConfig,
        cleanup: &crate::worker::CleanupTracker,
        resolved_at: Option<std::time::Instant>,
    ) -> Arc<Self>
    where
        C: Default,
    {
        let ring = Ring::new(config);
        let weak_ring = Arc::downgrade(&ring);
        let stats = Arc::new(Mutex::new(SourceStats::default()));
        let metadata = source.metadata();
        let resolution = source.resolution();
        // Keep individual low-rate audio pieces within the five seconds
        // reserved above the target. Large reads still yield between parts.
        let piece_bytes =
            metadata
                .bitrate
                .filter(|rate| *rate > 0)
                .map_or(config.max_bytes, |rate| {
                    usize::try_from(rate.saturating_mul(5))
                        .unwrap_or(usize::MAX)
                        .max(media::mpegts::TS_PACKET_LEN)
                        .min(config.max_bytes)
                });
        let live_stats = source.stats_handle();
        let has_live_stats = live_stats.is_some();
        let playback_state = source.playback_state();
        let mut input = StartupBufferedSource::for_session(
            source,
            config,
            metadata.bitrate,
            resolved_at.unwrap_or_else(std::time::Instant::now),
        );
        let startup =
            (resolved_at.is_some() || config.startup.target_ms > 0).then_some(config.startup);
        let pump_stats = stats.clone();
        let output_clock = OutputClock::new();
        let last_output = Arc::new(AtomicU64::new(0));
        let pump_last_output = last_output.clone();
        let failed_sources = cleanup.failed_sources();
        let mut control = cleanup.spawn(move |mut cancel| async move {
            use futures::FutureExt;
            let pull_result = std::panic::AssertUnwindSafe(async {
                // Chunks published since `last_output` was last stamped. The clock is read for
                // the first chunk, when the source first has to wait after publishing (so a
                // stall or EOF is measured from the last real output), every
                // `OUTPUT_STAMP_EVERY` chunks of a burst the source returns without waiting,
                // and when the loop ends with chunks still unstamped. That last stamp never
                // covers a wait: a wait flushes first, so the chunks were published just now.
                let mut unstamped: u32 = 0;
                let stamp = |unstamped: &mut u32| {
                    pump_last_output.store(output_clock.now(), Ordering::Release);
                    *unstamped = 0;
                };
                let released = tokio::select! {
                    biased;
                    _ = cancel.wait_for(|v|*v)=>return,
                    ready=input.prefill(&ring,&pump_stats)=>ready,
                };
                if released {
                    stamp(&mut unstamped);
                    // Give cold readers a turn before an already-ready producer can
                    // overwrite the just-opened window. Never await reader progress.
                    tokio::task::yield_now().await;
                }
                if input.ended {
                    return;
                }
                // Coalesce lock acquisitions only for a burst of already-ready small
                // chunks. The first chunk, any wait, a gap and EOF flush immediately.
                // At most eight 4 KiB reads can be in flight, with no timer or task.
                const BATCH: usize = 8;
                let mut batch = Vec::new();
                let mut gap = false;
                loop {
                    let chunk = if let Some(chunk) = input.deferred.take() {
                        Some(chunk)
                    } else {
                        let mut next = input.inner.next();
                        let next = std::future::poll_fn(|cx| {
                            let poll = std::future::Future::poll(next.as_mut(), cx);
                            if poll.is_pending() && unstamped != 0 {
                                ring.flush(&mut batch);
                                stamp(&mut unstamped);
                            }
                            poll
                        });
                        tokio::select! {
                            biased;
                            _ = async {
                                if *cancel.borrow_and_update() { return; }
                                let _ = cancel.changed().await;
                            } => break,
                            chunk = next => chunk,
                        }
                    };
                    let Some(chunk) = chunk else { break };
                    if *cancel.borrow() {
                        break;
                    }
                    if !has_live_stats {
                        if let Ok(mut stats) = pump_stats.try_lock() {
                            *stats = input.inner.stats();
                        } else {
                            ring.flush(&mut batch);
                            *pump_stats.lock().await = input.inner.stats();
                        }
                    }
                    if *cancel.borrow() {
                        break;
                    }
                    gap |= input.inner.take_discontinuity();
                    if gap || chunk.len() > 4096 || chunk.is_empty() {
                        ring.flush(&mut batch);
                    }
                    if chunk.is_empty() {
                        // A converter may need to stop a failed generation immediately,
                        // even when the next packet will not arrive for some time.
                        if gap {
                            let generation = input.inner.chunk_generation();
                            ring.append(input.live_entry(chunk, true, generation));
                            gap = false;
                        }
                        tokio::task::yield_now().await;
                        continue;
                    }
                    let generation = input.inner.chunk_generation();
                    let mut chunk = chunk;
                    let cap = piece_bytes;
                    while chunk.len() > cap {
                        let split = cap / 188 * 188;
                        let part = Bytes::copy_from_slice(&chunk[..split]);
                        chunk = chunk.slice(split..);
                        ring.append(input.live_entry(part, std::mem::take(&mut gap), generation));
                        stamp(&mut unstamped);
                        tokio::task::yield_now().await;
                        if *cancel.borrow() {
                            return;
                        }
                        if chunk.len() <= cap {
                            chunk = Bytes::copy_from_slice(&chunk);
                        }
                    }
                    let small = chunk.len() <= 4096 && cap >= 65536 && !gap;
                    let entry = input.live_entry(chunk, std::mem::take(&mut gap), generation);
                    if small && pump_last_output.load(Ordering::Relaxed) != 0 {
                        if batch.capacity() == 0 {
                            batch.reserve_exact(BATCH);
                        }
                        batch.push(entry);
                        if batch.len() == BATCH {
                            ring.flush(&mut batch);
                        }
                    } else {
                        ring.append(entry);
                    }
                    unstamped += 1;
                    if unstamped >= OUTPUT_STAMP_EVERY
                        || pump_last_output.load(Ordering::Relaxed) == 0
                    {
                        ring.flush(&mut batch);
                        stamp(&mut unstamped);
                    }
                }
                if !*cancel.borrow() {
                    ring.flush(&mut batch);
                }
                if unstamped != 0 {
                    stamp(&mut unstamped);
                }
            })
            .catch_unwind()
            .await;
            // EOF is independent of potentially slow source cleanup. Published
            // broadcast backlog remains drainable by existing receivers.
            ring.close();
            drop(ring);
            if let Err(panic) = crate::worker::shutdown_source(input.inner, &failed_sources).await {
                std::panic::resume_unwind(panic);
            }
            if pull_result.is_err() {
                logging::alog!("[session] source pull failed; owned cleanup completed");
            }
        });
        let cancel = control.cancellation_signal();
        let completed = control.completion_receiver();
        // Natural EOF must publish confirmed cleanup without waiting for media
        // owners to explicitly stop or drop the session.
        control.transfer();
        Arc::new(Session {
            ring: weak_ring,
            startup,
            clients: Arc::default(),
            support_pins: AtomicU64::new(0),
            context: C::default(),
            last_output,
            output_clock,
            stats,
            live_stats,
            metadata,
            resolution,
            playback_state,
            control: std::sync::Mutex::new(Some(control)),
            cancel,
            completed,
            standalone_cleanup: None,
        })
    }

    /// Fence new pump work and transfer its join synchronously, even if a later
    /// asynchronous stop waiter is canceled or media handles remain alive.
    pub fn cancel(&self) {
        self.cancel.send_replace(true);
        let control = self.control.lock().unwrap().take();
        drop(control);
    }

    pub fn completion_receiver(&self) -> watch::Receiver<bool> {
        self.completed.clone()
    }

    pub fn cancellation_receiver(&self) -> watch::Receiver<bool> {
        self.cancel.subscribe()
    }

    pub fn cancellation_requested(&self) -> bool {
        *self.cancel.borrow()
    }

    /// True only when owned source cleanup was confirmed.
    pub async fn stop(&self) -> bool {
        self.cancel();
        let mut completed = self.completed.clone();
        let mut success = crate::worker::wait_cleanup(&mut completed).await;
        if let Some(cleanup) = &self.standalone_cleanup {
            success &= cleanup.drain().await;
        }
        success
    }

    pub fn subscribe(&self) -> Subscription {
        self.subscribe_as(Output::Ts)
    }

    /// [`Self::subscribe`] recorded as `output` from the start, so no client snapshot ever
    /// shows it as a TS viewer.
    pub fn subscribe_as(&self, output: Output) -> Subscription {
        let rx = Receiver::subscribe(&self.ring, ReaderKind::Viewer);
        let since = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_secs());
        let mut clients = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        let id = clients.next_id;
        clients.next_id += 1;
        clients.idle_since = None;
        clients.entries.push((
            id,
            ClientInfo {
                address: None,
                since,
                output,
            },
            rx.progress(),
        ));
        drop(clients);
        Subscription {
            rx,
            clients: self.clients.clone(),
            id,
        }
    }

    /// Retained even after the media pump and source cleanup finish.
    pub fn playback_state(&self) -> Option<stream_core::playback::PlaybackStateHandle> {
        self.playback_state.clone()
    }

    /// True once the session has published its first media chunk.
    pub fn output_started(&self) -> bool {
        self.last_output.load(Ordering::Acquire) != 0
    }

    /// Time since the session last published a media chunk; `None` before the first one.
    pub fn output_idle(&self) -> Option<std::time::Duration> {
        match self.last_output.load(Ordering::Acquire) {
            0 => None,
            tick => Some(self.output_clock.since(tick)),
        }
    }

    pub fn subscriber_count(&self) -> u64 {
        let clients = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        clients.entries.len() as u64
    }

    /// How long this session has had zero live subscribers, measured at `now`.
    pub fn idle_for(&self, now: std::time::Instant) -> std::time::Duration {
        let clients = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        if !clients.entries.is_empty() {
            return std::time::Duration::ZERO;
        }
        clients
            .idle_since
            .map_or(std::time::Duration::ZERO, |since| {
                now.saturating_duration_since(since)
            })
    }

    /// The subscriber count and up to [`CLIENT_LIST_CAP`] client entries, read together.
    pub fn client_snapshot(&self) -> ClientSnapshot {
        let clients = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        ClientSnapshot {
            count: clients.entries.len() as u64,
            clients: clients
                .entries
                .iter()
                .take(CLIENT_LIST_CAP)
                .map(|(_, info, _)| *info)
                .collect(),
            outputs: clients.entries.iter().fold(
                Outputs::default(),
                |mut outputs, (_, info, _)| {
                    outputs.insert(info.output);
                    outputs
                },
            ),
        }
    }

    /// Whether the source has ended: the pump dropped its sender, so a new receiver would only
    /// see EOF.
    pub fn source_ended(&self) -> bool {
        self.ring.upgrade().is_none_or(|r| r.closed())
    }

    /// Leave room for incoming media while the HLS converter starts and fills its pipe.
    pub fn converter_receiver(&self) -> Receiver {
        Receiver::subscribe(&self.ring, ReaderKind::Converter)
    }

    /// Internal HLS packagers replay the oldest usable retained access point without
    /// registering an HTTP viewer or extending the idle grace period.
    pub fn raw_receiver(&self) -> Receiver {
        Receiver::subscribe(&self.ring, ReaderKind::NativeHls)
    }

    pub fn ring_stats(&self) -> RingStats {
        let Some(ring) = self.ring.upgrade() else {
            return RingStats::default();
        };
        let clients = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        ring.stats(
            clients
                .entries
                .iter()
                .filter(|(_, info, _)| matches!(info.output, Output::Ts | Output::Cast))
                .map(|(_, _, p)| p.load(Ordering::Relaxed)),
        )
    }

    /// Connected peers of a live source, read lock-free from its statistics handle (#700).
    pub fn peers(&self) -> Vec<stream_core::PeerStatsRow> {
        self.live_stats
            .as_ref()
            .map_or_else(Vec::new, |reader| reader.peers())
    }

    /// The live source's piece-window cell, when it has one (#705).
    pub fn piece_window(&self) -> Option<stream_core::PieceWindowCell> {
        self.live_stats
            .as_ref()
            .and_then(|reader| reader.piece_window())
    }

    /// The seed-registry key of a live swarm source (see [`stream_core::StatsReader::seed_key`]).
    pub fn seed_key(&self) -> Option<[u8; 20]> {
        self.live_stats
            .as_ref()
            .and_then(|reader| reader.seed_key())
    }

    /// The connected peer count and upstream reconnect total, without waiting: `None` when a
    /// source without a live statistics handle is updating its statistics right now. Read by
    /// the stream log's sampler (#706).
    pub fn log_counters(&self) -> Option<(u32, u64)> {
        if let Some(reader) = &self.live_stats {
            return Some(reader.log_counters());
        }
        let stats = self.stats.try_lock().ok()?;
        let reconnects = stats.recovery.as_ref().map_or(0, |r| r.upstream_reconnects);
        Some((stats.peers, reconnects))
    }

    /// Move the source's peer joins and drops since the previous call into `out` (#706).
    pub fn drain_peer_changes(&self, out: &mut stream_core::PeerChanges) {
        match &self.live_stats {
            Some(reader) => reader.drain_peer_changes(out),
            None => out.clear(),
        }
    }

    /// The cumulative counters for the engine's traffic totals, without waiting: `None` when
    /// a source without a live statistics handle is updating its statistics right now.
    pub fn traffic_counters(&self) -> Option<stream_core::SourceTraffic> {
        if let Some(reader) = &self.live_stats {
            return Some(reader.traffic());
        }
        let stats = self.stats.try_lock().ok()?;
        Some(stream_core::SourceTraffic {
            downloaded: stats.downloaded,
            uploaded: stats.uploaded,
            seed_slot: None,
        })
    }

    /// The cumulative counters for a session that has stopped, waiting for a source without a
    /// live statistics handle to finish updating them. `None` when the statistics panic.
    pub async fn final_traffic_counters(&self) -> Option<stream_core::SourceTraffic> {
        if let Some(reader) = &self.live_stats {
            return std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| reader.traffic()))
                .ok();
        }
        let stats = self.stats.lock().await;
        Some(stream_core::SourceTraffic {
            downloaded: stats.downloaded,
            uploaded: stats.uploaded,
            seed_slot: None,
        })
    }

    pub async fn stats(&self) -> SourceStats {
        let mut stats = match &self.live_stats {
            Some(reader) => reader.snapshot(),
            None => self.stats.lock().await.clone(),
        };
        if let Some(config) = self.startup {
            let startup = self.ring.upgrade().map_or_else(
                || stream_core::StartupPrebufferStats {
                    phase: if config.target_ms == 0 {
                        stream_core::StartupPrebufferPhase::Disabled
                    } else {
                        stream_core::StartupPrebufferPhase::Released
                    },
                    reservoir_ms: 0,
                    target_ms: config.target_ms,
                },
                |r| r.startup(),
            );
            if startup.phase == stream_core::StartupPrebufferPhase::Collecting {
                stats.buffer_ms = startup.reservoir_ms;
            }
            stats.startup_prebuffer = Some(startup);
        }
        stats
    }

    pub fn metadata(&self) -> &StreamMetadata {
        &self.metadata
    }

    /// Where the stream's descriptor came from, when the provider recorded it.
    pub fn resolution(&self) -> Option<stream_core::ResolutionProvenance> {
        self.resolution
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stream_core::StreamProvider;
    type StreamSession = Session<()>;

    struct TestProvider {
        chunks: usize,
    }
    #[async_trait::async_trait]
    impl StreamProvider for TestProvider {
        fn network(&self) -> &'static str {
            "test"
        }
        async fn open(&self, _: &str) -> Result<Box<dyn TsSource>, stream_core::ProviderError> {
            Ok(Box::new(Scripted {
                steps: vec![Step::Chunk; self.chunks].into(),
                release: Arc::default(),
            }))
        }
    }
    use stream_core::StreamMetadata;

    /// Plays a script: `Chunk` returns media immediately, `Wait` blocks until the test releases
    /// it, and the script's end is EOF.
    #[derive(Clone, Copy)]
    enum Step {
        Chunk,
        Wait,
    }

    struct Scripted {
        steps: std::collections::VecDeque<Step>,
        release: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl TsSource for Scripted {
        async fn next(&mut self) -> Option<Bytes> {
            loop {
                match self.steps.pop_front()? {
                    Step::Chunk => return Some(Bytes::from_static(&[0x47; 188])),
                    Step::Wait => self.release.notified().await,
                }
            }
        }
        fn stats(&self) -> SourceStats {
            SourceStats::default()
        }
    }

    /// Runs `steps`, releasing each `Wait` after `pause`, and returns `output_idle` at EOF.
    async fn idle_at_eof(steps: &[Step], pause: std::time::Duration) -> std::time::Duration {
        let release = Arc::new(tokio::sync::Notify::new());
        let session = StreamSession::start(
            Box::new(Scripted {
                steps: steps.iter().copied().collect(),
                release: release.clone(),
            }),
            64,
        );
        assert_eq!(session.output_idle(), None);
        let waits = steps.iter().filter(|s| matches!(s, Step::Wait)).count();
        for _ in 0..waits {
            tokio::time::sleep(pause).await;
            release.notify_one();
        }
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !session.source_ended() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let idle = session.output_idle().expect("media was published");
        assert!(session.stop().await);
        idle
    }

    #[tokio::test]
    async fn output_idle_counts_from_the_last_chunk_not_from_eof() {
        use Step::{Chunk, Wait};
        let pause = std::time::Duration::from_millis(300);
        let at_least = std::time::Duration::from_millis(250);
        // A partial burst, then a long wait for EOF: idle counts from the burst.
        let idle = idle_at_eof(&[Chunk, Chunk, Chunk, Wait], pause).await;
        assert!(idle >= at_least, "partial burst then wait: {idle:?}");
        // A chunk after a long wait, then EOF at once: idle counts from that chunk.
        let idle = idle_at_eof(&[Chunk, Wait, Chunk], pause).await;
        assert!(idle < at_least, "delayed chunk then EOF: {idle:?}");
        // A burst after a wait, then a wait for EOF.
        let idle = idle_at_eof(&[Chunk, Wait, Chunk, Chunk, Wait], pause).await;
        assert!(idle >= at_least, "second burst then wait: {idle:?}");
    }

    /// Bounded synthetic benchmark of the session pump: one source, one draining subscriber.
    /// `burst` sources return every chunk immediately; `channel` sources are fed by a producer
    /// task over a bounded channel, as the live swarm source is.
    /// `cargo test --release -p streaming session_pump_measurement -- --ignored --nocapture`
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "measurement; run in release with --ignored --nocapture"]
    async fn session_pump_measurement() {
        const CHUNKS: u64 = 2_000_000;
        struct Counted {
            left: u64,
            chunk: Bytes,
            feed: Option<tokio::sync::mpsc::Receiver<Bytes>>,
            /// Holds the first chunk until the measuring subscriber exists.
            gate: Option<tokio::sync::oneshot::Receiver<()>>,
        }
        #[async_trait::async_trait]
        impl TsSource for Counted {
            async fn next(&mut self) -> Option<Bytes> {
                if let Some(gate) = self.gate.take() {
                    let _ = gate.await;
                }
                if let Some(feed) = &mut self.feed {
                    return feed.recv().await;
                }
                if self.left == 0 {
                    return None;
                }
                self.left -= 1;
                Some(self.chunk.clone())
            }
            fn stats(&self) -> SourceStats {
                SourceStats::default()
            }
        }
        for mode in ["burst", "channel"] {
            let mut best = std::time::Duration::MAX;
            for _ in 0..5 {
                let chunk = Bytes::from(vec![0x47u8; 188 * 7]);
                let (gate_tx, gate_rx) = tokio::sync::oneshot::channel();
                let feed = (mode == "channel").then(|| {
                    let (tx, rx) = tokio::sync::mpsc::channel(64);
                    let chunk = chunk.clone();
                    tokio::spawn(async move {
                        for _ in 0..CHUNKS {
                            if tx.send(chunk.clone()).await.is_err() {
                                break;
                            }
                        }
                    });
                    rx
                });
                let source = Counted {
                    left: CHUNKS,
                    chunk,
                    feed,
                    gate: Some(gate_rx),
                };
                let session = StreamSession::start(Box::new(source), 4096);
                let mut sub = session.subscribe();
                let started = std::time::Instant::now();
                let _ = gate_tx.send(());
                let mut received = 0u64;
                loop {
                    match sub.rx.recv().await {
                        Ok(_) => received += 1,
                        Err(broadcast::error::RecvError::Lagged(n)) => received += n,
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
                let elapsed = started.elapsed();
                assert_eq!(received, CHUNKS);
                assert!(session.stop().await);
                best = best.min(elapsed);
            }
            eprintln!(
                "session_pump_measurement: mode={mode} {CHUNKS} chunks, best of 5 {best:?} ({:.1} ns/chunk)",
                best.as_nanos() as f64 / CHUNKS as f64
            );
        }
    }

    #[tokio::test]
    async fn raw_source_has_no_playback_state() {
        let source = TestProvider { chunks: 0 }.open("x").await.unwrap();
        assert!(source.playback_state().is_none());
        let session = StreamSession::start(source, 4);
        assert!(session.playback_state().is_none());
        assert!(session.stop().await);
    }

    #[tokio::test]
    async fn cancellation_while_stats_lock_is_pending_prevents_publication() {
        struct ReadySource(Arc<tokio::sync::Notify>);
        #[async_trait::async_trait]
        impl TsSource for ReadySource {
            async fn next(&mut self) -> Option<Bytes> {
                self.0.notify_one();
                Some(Bytes::from_static(b"ready"))
            }
            fn stats(&self) -> SourceStats {
                SourceStats::default()
            }
        }
        let ready = Arc::new(tokio::sync::Notify::new());
        let session = StreamSession::start(Box::new(ReadySource(ready.clone())), 4);
        // Current-thread execution takes this uncontended lock before the pump can run.
        let held_stats = session.stats.lock().await;
        let mut receiver = session.raw_receiver();
        ready.notified().await;
        session.cancel();
        drop(held_stats);
        session.stop().await;
        assert!(
            matches!(
                receiver.try_recv(),
                Err(broadcast::error::TryRecvError::Closed)
            ),
            "chunk ready before cancellation was published after the stats await"
        );
    }

    #[tokio::test]
    async fn session_captures_source_metadata_before_pumping() {
        struct MetadataSource;
        #[async_trait::async_trait]
        impl TsSource for MetadataSource {
            async fn next(&mut self) -> Option<Bytes> {
                std::future::pending().await
            }

            fn stats(&self) -> SourceStats {
                SourceStats::default()
            }

            fn metadata(&self) -> StreamMetadata {
                StreamMetadata {
                    title: Some("Synthetic Demo Channel".to_string()),
                    bitrate: Some(100_000),
                    categories: vec!["sports".to_string()],
                }
            }
        }

        let session = StreamSession::start(Box::new(MetadataSource), 8);

        assert_eq!(
            session.metadata(),
            &StreamMetadata {
                title: Some("Synthetic Demo Channel".to_string()),
                bitrate: Some(100_000),
                categories: vec!["sports".to_string()],
            }
        );
    }

    #[tokio::test]
    async fn two_subscribers_share_one_source() {
        let source = TestProvider { chunks: 5 }.open("x").await.unwrap();
        let session = StreamSession::start(source, 16);
        // Subscribe both before any await, so the (current-thread) pump can't run first.
        let mut a = session.subscribe();
        let mut b = session.subscribe();
        assert_eq!(session.subscriber_count(), 2);
        let ca = a.rx.recv().await.unwrap();
        let cb = b.rx.recv().await.unwrap();
        assert_eq!(ca, cb);
        let StreamEvent::Data(ca) = ca else {
            panic!("expected data")
        };
        assert_eq!(ca[0], 0x47);
        drop(a);
        assert_eq!(session.subscriber_count(), 1);
    }

    #[tokio::test]
    async fn dropping_session_aborts_pump_and_drops_source() {
        use async_trait::async_trait;
        use std::sync::atomic::AtomicBool;
        use std::time::Duration;

        // A source that never yields (like a live swarm) but flags when it is dropped.
        struct BlockingSource(Arc<AtomicBool>);
        impl Drop for BlockingSource {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        #[async_trait]
        impl TsSource for BlockingSource {
            async fn next(&mut self) -> Option<Bytes> {
                tokio::time::sleep(Duration::from_secs(3600)).await;
                None
            }
            fn stats(&self) -> SourceStats {
                SourceStats::default()
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        let session = StreamSession::start(Box::new(BlockingSource(dropped.clone())), 16);
        assert!(!dropped.load(Ordering::SeqCst));
        drop(session); // last Arc gone → pump aborted → source dropped

        // The abort + drop run on the next runtime poll; give it a moment.
        for _ in 0..50 {
            if dropped.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            dropped.load(Ordering::SeqCst),
            "pump must be aborted and source dropped"
        );
    }

    #[tokio::test]
    async fn provider_discontinuity_precedes_first_post_gap_chunk() {
        use async_trait::async_trait;

        struct GapSource {
            step: u8,
            gap: bool,
        }
        #[async_trait]
        impl TsSource for GapSource {
            async fn next(&mut self) -> Option<Bytes> {
                self.step += 1;
                match self.step {
                    1 => Some(Bytes::from_static(b"before")),
                    2 => {
                        self.gap = true;
                        Some(Bytes::from_static(b"after"))
                    }
                    _ => None,
                }
            }
            fn take_discontinuity(&mut self) -> bool {
                std::mem::take(&mut self.gap)
            }
            fn stats(&self) -> SourceStats {
                SourceStats::default()
            }
        }

        let session = StreamSession::start(
            Box::new(GapSource {
                step: 0,
                gap: false,
            }),
            8,
        );
        let mut sub = session.subscribe();
        assert_eq!(
            sub.rx.recv().await.unwrap(),
            StreamEvent::Data(Bytes::from_static(b"before"))
        );
        assert_eq!(sub.rx.recv().await.unwrap(), StreamEvent::Discontinuity);
        assert_eq!(
            sub.rx.recv().await.unwrap(),
            StreamEvent::Data(Bytes::from_static(b"after"))
        );
    }

    fn pending_session() -> Arc<StreamSession> {
        struct Pending;
        #[async_trait::async_trait]
        impl TsSource for Pending {
            async fn next(&mut self) -> Option<Bytes> {
                std::future::pending().await
            }
            fn stats(&self) -> SourceStats {
                SourceStats::default()
            }
        }
        StreamSession::start(Box::new(Pending), 4)
    }

    #[tokio::test]
    async fn client_entries_follow_subscription_lifetime_and_order() {
        let session = pending_session();
        let first = session.subscribe();
        first.set_client_address("::ffff:192.168.1.20".parse().unwrap());
        let unaddressed = session.subscribe();
        let last = session.subscribe();
        last.set_client_address("127.0.0.1".parse().unwrap());

        let snapshot = session.client_snapshot();
        assert_eq!(snapshot.count, 3);
        assert_eq!(snapshot.count, session.subscriber_count());
        let addresses: Vec<_> = snapshot.clients.iter().map(|c| c.address).collect();
        assert_eq!(
            addresses,
            [
                Some("192.168.1.20".parse().unwrap()),
                None,
                Some("127.0.0.1".parse().unwrap())
            ]
        );
        assert!(snapshot.clients.iter().all(|c| c.since > 0));

        drop(unaddressed);
        let snapshot = session.client_snapshot();
        assert_eq!(snapshot.count, 2);
        assert_eq!(snapshot.clients.len(), 2);
        assert_eq!(
            snapshot.clients[1].address,
            Some("127.0.0.1".parse().unwrap())
        );
        drop((first, last));
        assert_eq!(session.client_snapshot(), ClientSnapshot::default());
        assert_eq!(session.subscriber_count(), 0);
        session.stop().await;
    }

    #[tokio::test]
    async fn client_list_is_capped_while_the_count_stays_exact() {
        let session = pending_session();
        let subs: Vec<_> = (0..CLIENT_LIST_CAP + 5)
            .map(|_| session.subscribe())
            .collect();
        let snapshot = session.client_snapshot();
        assert_eq!(snapshot.count, (CLIENT_LIST_CAP + 5) as u64);
        assert_eq!(snapshot.clients.len(), CLIENT_LIST_CAP);
        drop(subs);
        assert_eq!(session.client_snapshot().count, 0);
        session.stop().await;
    }

    /// A stopped session's final traffic waits for busy statistics instead of being dropped
    /// (#745): the non-waiting sample gives up while a stats update holds the lock.
    #[tokio::test]
    async fn final_traffic_counters_wait_for_busy_statistics() {
        struct Counted(bool);
        #[async_trait::async_trait]
        impl TsSource for Counted {
            async fn next(&mut self) -> Option<Bytes> {
                // One chunk, after which the pump records these statistics, then the end.
                if std::mem::replace(&mut self.0, true) {
                    None
                } else {
                    Some(Bytes::from_static(&[0x47; 188]))
                }
            }
            fn stats(&self) -> SourceStats {
                SourceStats {
                    downloaded: 1_500,
                    uploaded: 150,
                    ..SourceStats::default()
                }
            }
        }
        let session = StreamSession::start(Box::new(Counted(false)), 4);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !session.source_ended() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(session.stop().await);
        let held = session.stats.lock().await;
        assert!(session.traffic_counters().is_none(), "busy");
        let waiting = {
            let session = session.clone();
            tokio::spawn(async move { session.final_traffic_counters().await })
        };
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished(), "waits for the update");
        drop(held);
        let sample = waiting.await.unwrap().expect("sampled");
        assert_eq!((sample.downloaded, sample.uploaded), (1_500, 150));
    }

    #[tokio::test]
    async fn live_stats_source_skips_redundant_per_chunk_stats_polling() {
        use std::sync::atomic::AtomicUsize;

        struct LiveStatsReader;
        impl stream_core::StatsReader for LiveStatsReader {
            fn snapshot(&self) -> SourceStats {
                SourceStats {
                    downloaded: 42,
                    ..SourceStats::default()
                }
            }
        }
        struct CountingLiveSource {
            remaining: usize,
            stats_calls: Arc<AtomicUsize>,
        }
        #[async_trait::async_trait]
        impl TsSource for CountingLiveSource {
            async fn next(&mut self) -> Option<Bytes> {
                if self.remaining == 0 {
                    return None;
                }
                self.remaining -= 1;
                Some(Bytes::from_static(&[0x47; 188]))
            }
            fn stats(&self) -> SourceStats {
                self.stats_calls.fetch_add(1, Ordering::SeqCst);
                SourceStats::default()
            }
            fn stats_handle(&self) -> Option<StatsHandle> {
                Some(Arc::new(LiveStatsReader))
            }
        }

        let stats_calls = Arc::new(AtomicUsize::new(0));
        let session = StreamSession::start(
            Box::new(CountingLiveSource {
                remaining: 8,
                stats_calls: stats_calls.clone(),
            }),
            16,
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !session.source_ended() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(session.stats().await.downloaded, 42);
        assert_eq!(
            stats_calls.load(Ordering::SeqCst),
            0,
            "pump must not poll TsSource::stats() when a live StatsHandle is provided"
        );
        assert!(session.stop().await);
    }
}
