//! Small, independently readable live metrics. No source lock is held by readers.
use acestream_swarm::live_session::{PeerSnapshot, PeerTable, PieceWindowCell};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use stream_core::{LivePositionStats, PeerStatsRow, PieceDuration, SourceStats, StatsReader};
use tokio::time::Instant;

const WINDOW: Duration = Duration::from_secs(5);
const PIECE_DURATION_MAX_AGE: Duration = Duration::from_secs(30);

struct RateMeter {
    samples: VecDeque<(Instant, u64)>,
}
impl RateMeter {
    fn new(now: Instant, total: u64) -> Self {
        Self {
            samples: VecDeque::from([(now, total)]),
        }
    }
    fn observe(&mut self, now: Instant, total: u64) {
        if let Some(&(last, old)) = self.samples.back() {
            if now < last {
                return;
            }
            if total < old {
                self.samples.clear();
            } else if now == last {
                self.samples.pop_back();
            }
        }
        self.samples.push_back((now, total));
        while self.samples.len() > 6 {
            self.samples.pop_front();
        }
    }
    fn rate(&self, now: Instant, total: u64) -> u64 {
        let Some(&(last_at, last_total)) = self.samples.back() else {
            return 0;
        };
        if total < last_total || now < last_at {
            return 0;
        }
        let cutoff = now.checked_sub(WINDOW).unwrap_or(now);
        if last_at <= cutoff && total == last_total {
            return 0;
        }
        let &(at, baseline) = self
            .samples
            .iter()
            .rev()
            .find(|(at, _)| *at <= cutoff)
            .or_else(|| self.samples.front())
            .expect("meter always has a baseline");
        let elapsed = now.saturating_duration_since(at).as_secs_f64();
        if elapsed == 0.0 {
            return 0;
        }
        (total.saturating_sub(baseline) as f64 / elapsed) as u64
    }
}

struct Measurement {
    down: RateMeter,
    up: RateMeter,
    position: Option<LivePositionStats>,
    buffer_ms: u64,
    piece_duration: Option<(Instant, PieceDuration)>,
    recovery: stream_core::LiveRecoveryStats,
    /// Down and up meters per connected peer key, pruned when the peer leaves.
    peer_rates: HashMap<u64, (RateMeter, RateMeter)>,
}

pub struct LiveMetrics {
    downloaded: Arc<AtomicU64>,
    pub(crate) received: Arc<AtomicU64>,
    uploaded: Arc<AtomicU64>,
    peers: Arc<AtomicU32>,
    peers_served: Arc<AtomicU32>,
    /// `recovery.upstream_reconnects`, also kept here so the stream log reads it without
    /// taking `measured`.
    upstream_reconnects: AtomicU64,
    /// The pool's connected upstreams; its lock is never held while `measured` is taken.
    peer_table: PeerTable,
    /// The pool's piece window, built by the pool actor only when a reader asks (#705).
    piece_window: PieceWindowCell,
    measured: Mutex<Measurement>,
    /// The infohash the session leases its seed store under and serves inbound peers from,
    /// set once by the provider (#745, #746).
    seed_key: std::sync::OnceLock<[u8; 20]>,
    /// The serve slot of that lease, set by the live loop when it takes it (#859).
    seed_slot: std::sync::OnceLock<acestream_swarm::listen::ServeSlot>,
}
impl LiveMetrics {
    pub fn new(
        downloaded: Arc<AtomicU64>,
        received: Arc<AtomicU64>,
        uploaded: Arc<AtomicU64>,
        peers: Arc<AtomicU32>,
        peers_served: Arc<AtomicU32>,
    ) -> Arc<Self> {
        let now = Instant::now();
        let measured = Mutex::new(Measurement {
            down: RateMeter::new(now, received.load(Ordering::Relaxed)),
            up: RateMeter::new(now, uploaded.load(Ordering::Relaxed)),
            position: None,
            buffer_ms: 0,
            piece_duration: None,
            recovery: Default::default(),
            peer_rates: HashMap::new(),
        });
        Arc::new(Self {
            downloaded,
            received,
            uploaded,
            peers,
            peers_served,
            upstream_reconnects: AtomicU64::new(0),
            peer_table: PeerTable::new(),
            piece_window: PieceWindowCell::new(),
            measured,
            seed_key: std::sync::OnceLock::new(),
            seed_slot: std::sync::OnceLock::new(),
        })
    }
    /// Record the seed-registry key the session's pieces are stored under, so per-source and
    /// engine-wide traffic count its inbound uploads (#745, #746). Only the first call takes
    /// effect.
    pub(crate) fn set_seed_key(&self, key: [u8; 20]) {
        let _ = self.seed_key.set(key);
    }
    pub(crate) fn publish_position(&self, position: Option<LivePositionStats>, buffer_ms: u64) {
        let mut measured = self.measured.lock().unwrap();
        if let Some(position) = &position {
            if buffer_ms > 0
                && position.buffer_complete
                && position.buffer_pieces > 0
                && measured.position.as_ref().is_none_or(|last| {
                    last.pos != position.pos
                        || last.buffer_pieces != position.buffer_pieces
                        || last.buffer_pieces_ms != position.buffer_pieces_ms
                })
            {
                measured.piece_duration = Some((
                    Instant::now(),
                    PieceDuration {
                        duration_ms: buffer_ms,
                        pieces: position.buffer_pieces,
                    },
                ));
            }
        } else {
            measured.piece_duration = None;
        }
        measured.position = position;
        measured.buffer_ms = buffer_ms;
    }
    fn sample(&self) {
        let now = Instant::now();
        // Copy the (pool-sized) peer list before taking `measured`: one fixed lock order.
        let peers = self.peer_table.snapshot();
        let mut measured = self.measured.lock().unwrap();
        measured
            .down
            .observe(now, self.received.load(Ordering::Relaxed));
        measured
            .up
            .observe(now, self.uploaded.load(Ordering::Relaxed));
        measured
            .peer_rates
            .retain(|key, _| peers.iter().any(|peer| peer.key == *key));
        for peer in &peers {
            match measured.peer_rates.get_mut(&peer.key) {
                Some((down, up)) => {
                    down.observe(now, peer.downloaded);
                    up.observe(now, peer.uploaded);
                }
                None => {
                    measured.peer_rates.insert(
                        peer.key,
                        (
                            RateMeter::new(now, peer.downloaded),
                            RateMeter::new(now, peer.uploaded),
                        ),
                    );
                }
            }
        }
    }

    fn peer_rows(&self) -> Vec<PeerStatsRow> {
        let now = Instant::now();
        let peers = self.peer_table.snapshot();
        let measured = self.measured.lock().unwrap();
        let wanted = measured
            .position
            .as_ref()
            .and_then(|position| Some((position.pos?, position.last?)))
            .filter(|(pos, last)| last >= pos);
        peers
            .into_iter()
            .map(|peer| {
                let (download_rate, upload_rate) = measured
                    .peer_rates
                    .get(&peer.key)
                    .map_or((0, 0), |(down, up)| {
                        (down.rate(now, peer.downloaded), up.rate(now, peer.uploaded))
                    });
                let has_percent = wanted.map(|range| window_share(&peer, range));
                PeerStatsRow {
                    peer,
                    download_rate,
                    upload_rate,
                    has_percent,
                }
            })
            .collect()
    }
}

/// Percentage of the request range `pos..=last` (next piece to output through the request head)
/// that `peer` advertises, held pieces included.
fn window_share(peer: &PeerSnapshot, (pos, last): (u64, u64)) -> f64 {
    let wanted = last - pos + 1;
    let first = peer.min_piece.max(pos);
    let end = peer.max_piece.min(last);
    let covered = if end >= first { end - first + 1 } else { 0 };
    covered as f64 * 100.0 / wanted as f64
}
impl acestream_swarm::live_session::LiveObserver for LiveMetrics {
    fn recovery_event(&self, event: acestream_swarm::live_session::RecoveryEvent) {
        use acestream_swarm::live_session::RecoveryEvent;
        if matches!(event, RecoveryEvent::UpstreamReconnect) {
            self.upstream_reconnects.fetch_add(1, Ordering::Relaxed);
        }
        let mut measured = self.measured.lock().unwrap();
        let counter = match event {
            RecoveryEvent::UpstreamReconnect => &mut measured.recovery.upstream_reconnects,
            RecoveryEvent::StaleTeardown => &mut measured.recovery.stale_teardowns,
            RecoveryEvent::SkippedEvictedGap => &mut measured.recovery.skipped_evicted_gaps,
            RecoveryEvent::SkippedBehindLive => &mut measured.recovery.skipped_behind_live,
            RecoveryEvent::SignatureReject => &mut measured.recovery.signature_rejects,
        };
        *counter = counter.saturating_add(1);
    }

    fn seed_leased(&self, slot: acestream_swarm::listen::ServeSlot) {
        let _ = self.seed_slot.set(slot);
    }

    fn active_upstreams(&self, count: u32) {
        self.measured.lock().unwrap().recovery.active_upstreams = count;
    }

    fn received_bytes(&self, count: u64) {
        self.received.fetch_add(count, Ordering::Relaxed);
    }

    fn publish_position(
        &self,
        position: Option<acestream_swarm::live_session::LivePosition>,
        buffer_ms: u64,
    ) {
        self.publish_position(
            position.map(|position| LivePositionStats {
                pos: position.pos,
                delivered: position.delivered,
                last: position.last,
                head: position.head,
                live_first: position.live_first,
                live_last: position.live_last,
                buffer_pieces: position.buffer_pieces,
                buffer_pieces_ms: buffer_ms,
                buffer_complete: position.buffer_complete,
            }),
            buffer_ms,
        );
    }

    fn peer_table(&self) -> Option<PeerTable> {
        Some(self.peer_table.clone())
    }

    fn piece_window(&self) -> Option<PieceWindowCell> {
        Some(self.piece_window.clone())
    }

    fn discontinuity(&self) {
        self.measured.lock().unwrap().piece_duration = None;
    }

    fn clear_active_coverage(&self) {
        let mut measured = self.measured.lock().unwrap();
        if let Some(position) = &mut measured.position {
            position.live_first = None;
            position.live_last = None;
            position.buffer_pieces = 0;
            position.buffer_pieces_ms = 0;
            position.buffer_complete = false;
        }
        measured.buffer_ms = 0;
        measured.piece_duration = None;
        measured.recovery.active_upstreams = 0;
    }
}

impl StatsReader for LiveMetrics {
    fn snapshot(&self) -> SourceStats {
        let now = Instant::now();
        let measured = self.measured.lock().unwrap();
        let download_rate = measured
            .down
            .rate(now, self.received.load(Ordering::Relaxed));
        SourceStats {
            peers: self.peers.load(Ordering::Relaxed),
            bitrate: download_rate.saturating_mul(8),
            buffer_ms: measured.buffer_ms,
            downloaded: self.downloaded.load(Ordering::Relaxed),
            uploaded: self.uploaded.load(Ordering::Relaxed),
            peers_served: self.peers_served.load(Ordering::Relaxed),
            download_rate,
            upload_rate: measured.up.rate(now, self.uploaded.load(Ordering::Relaxed)),
            livepos: measured.position.clone(),
            startup_prebuffer: None,
            recent_piece_duration: measured.piece_duration.and_then(|(at, timing)| {
                (now.saturating_duration_since(at) < PIECE_DURATION_MAX_AGE).then_some(timing)
            }),
            recovery: Some(measured.recovery.clone()),
        }
    }

    fn peers(&self) -> Vec<PeerStatsRow> {
        self.peer_rows()
    }

    fn traffic(&self) -> stream_core::SourceTraffic {
        stream_core::SourceTraffic {
            downloaded: self.downloaded.load(Ordering::Relaxed),
            uploaded: self.uploaded.load(Ordering::Relaxed),
            seed_slot: self.seed_slot.get().map(|slot| slot.accounting()),
        }
    }

    fn log_counters(&self) -> (u32, u64) {
        (
            self.peers.load(Ordering::Relaxed),
            self.upstream_reconnects.load(Ordering::Relaxed),
        )
    }

    fn drain_peer_changes(&self, out: &mut acestream_swarm::live_session::PeerChanges) {
        self.peer_table.drain_changes(out);
    }

    fn piece_window(&self) -> Option<PieceWindowCell> {
        Some(self.piece_window.clone())
    }

    fn seed_key(&self) -> Option<[u8; 20]> {
        self.seed_key.get().copied()
    }
}

pub struct MetricsSampler {
    task: Option<tokio::task::JoinHandle<()>>,
    metrics: Arc<LiveMetrics>,
}
impl MetricsSampler {
    pub(crate) async fn shutdown(&mut self) {
        if let Some(task) = self.task.as_mut() {
            task.abort();
            let _ = task.await;
            self.task.take();
            self.metrics.sample();
        }
    }
}
impl Drop for MetricsSampler {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            self.metrics.sample();
            task.abort();
        }
    }
}
pub(crate) fn spawn_sampler(metrics: Arc<LiveMetrics>) -> MetricsSampler {
    let worker = metrics.clone();
    let task = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            worker.sample();
        }
    });
    MetricsSampler {
        task: Some(task),
        metrics,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seed_key_is_reported_once_set_and_kept() {
        let metrics = LiveMetrics::new(
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU32::new(0)),
            Arc::new(AtomicU32::new(0)),
        );
        assert_eq!(metrics.seed_key(), None);
        metrics.set_seed_key([1; 20]);
        metrics.set_seed_key([2; 20]);
        assert_eq!(metrics.seed_key(), Some([1; 20]));
    }

    #[tokio::test]
    async fn sampler_shutdown_joins_and_is_idempotent() {
        let metrics = LiveMetrics::new(
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU32::new(0)),
            Arc::new(AtomicU32::new(0)),
        );
        let mut sampler = spawn_sampler(metrics);
        let task = sampler.task.as_ref().unwrap().abort_handle();
        sampler.shutdown().await;
        assert!(
            task.is_finished(),
            "sampler returned with its task still alive"
        );
        assert!(sampler.task.is_none());
        sampler.shutdown().await;
    }

    #[test]
    fn live_observer_adapter_preserves_history_and_counters() {
        use acestream_swarm::live_session::{LiveObserver, LivePosition, RecoveryEvent};
        let metrics = LiveMetrics::new(
            Arc::new(AtomicU64::new(11)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(13)),
            Arc::new(AtomicU32::new(3)),
            Arc::new(AtomicU32::new(5)),
        );
        assert_eq!(
            metrics.snapshot().recovery,
            Some(stream_core::LiveRecoveryStats::default()),
            "a newly created source starts with zero recovery history and gauge"
        );
        LiveObserver::received_bytes(metrics.as_ref(), 17);
        assert_eq!(metrics.received.load(Ordering::Relaxed), 17);
        let position = LivePosition {
            pos: Some(19),
            delivered: Some(17),
            last: Some(23),
            head: Some(27),
            live_first: Some(29),
            live_last: Some(31),
            buffer_pieces: 37,
            buffer_complete: true,
        };
        LiveObserver::publish_position(metrics.as_ref(), Some(position), 41);
        for event in [
            RecoveryEvent::UpstreamReconnect,
            RecoveryEvent::StaleTeardown,
            RecoveryEvent::SkippedEvictedGap,
            RecoveryEvent::SkippedBehindLive,
            RecoveryEvent::SignatureReject,
        ] {
            metrics.recovery_event(event);
        }
        metrics.active_upstreams(3);
        metrics.active_upstreams(0);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.downloaded, 11);
        assert_eq!(snapshot.uploaded, 13);
        assert_eq!(
            snapshot.recovery,
            Some(stream_core::LiveRecoveryStats {
                upstream_reconnects: 1,
                stale_teardowns: 1,
                skipped_evicted_gaps: 1,
                skipped_behind_live: 1,
                signature_rejects: 1,
                active_upstreams: 0,
            })
        );
        assert_eq!(snapshot.peers, 3);
        assert_eq!(snapshot.peers_served, 5);
        assert_eq!(snapshot.buffer_ms, 41);
        let position = snapshot.livepos.unwrap();
        assert!(position.buffer_complete);
        assert_eq!(position.buffer_pieces_ms, 41);
        assert_eq!(position.head, Some(27));
        assert_eq!(
            (
                position.pos,
                position.delivered,
                position.last,
                position.live_first,
                position.live_last,
                position.buffer_pieces
            ),
            (Some(19), Some(17), Some(23), Some(29), Some(31), 37)
        );
        LiveObserver::clear_active_coverage(metrics.as_ref());
        let snapshot = metrics.snapshot();
        assert_eq!(
            snapshot.recovery,
            Some(stream_core::LiveRecoveryStats {
                upstream_reconnects: 1,
                stale_teardowns: 1,
                skipped_evicted_gaps: 1,
                skipped_behind_live: 1,
                signature_rejects: 1,
                active_upstreams: 0,
            })
        );
        let position = snapshot.livepos.unwrap();
        assert!(!position.buffer_complete);
        assert_eq!(
            (position.pos, position.last, position.head),
            (Some(19), Some(23), Some(27))
        );
        assert_eq!(
            (
                position.live_first,
                position.live_last,
                position.buffer_pieces,
                position.buffer_pieces_ms,
                snapshot.buffer_ms
            ),
            (None, None, 0, 0, 0)
        );
        LiveObserver::publish_position(metrics.as_ref(), None, 0);
        LiveObserver::clear_active_coverage(metrics.as_ref());
        assert!(metrics.snapshot().livepos.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn recent_piece_duration_survives_draining_and_expires_or_resets() {
        use acestream_swarm::live_session::{LiveObserver, LivePosition};

        let metrics = LiveMetrics::new(
            Arc::default(),
            Arc::default(),
            Arc::default(),
            Arc::default(),
            Arc::default(),
        );
        let publish = |position, buffer_ms| {
            LiveObserver::publish_position(metrics.as_ref(), Some(position), buffer_ms);
        };
        let ready = LivePosition {
            pos: Some(5),
            buffer_complete: true,
            buffer_pieces: 2,
            delivered: None,
            last: None,
            head: None,
            live_first: None,
            live_last: None,
        };
        let drained = LivePosition {
            pos: Some(7),
            buffer_pieces: 0,
            ..ready.clone()
        };
        assert_eq!(metrics.snapshot().recent_piece_duration, None);
        publish(ready.clone(), 1001);
        publish(drained.clone(), 0);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.buffer_ms, 0);
        assert_eq!(
            snapshot.recent_piece_duration,
            Some(PieceDuration {
                duration_ms: 1001,
                pieces: 2,
            })
        );
        tokio::time::advance(PIECE_DURATION_MAX_AGE).await;
        assert_eq!(metrics.snapshot().recent_piece_duration, None);

        publish(ready.clone(), 1001);
        publish(drained.clone(), 0);
        assert!(metrics.snapshot().recent_piece_duration.is_some());
        metrics.discontinuity();
        assert_eq!(metrics.snapshot().recent_piece_duration, None);
        publish(drained.clone(), 0);
        assert_eq!(metrics.snapshot().recent_piece_duration, None);

        let next = LivePosition {
            pos: Some(7),
            ..ready
        };
        publish(next.clone(), 750);
        assert_eq!(
            metrics.snapshot().recent_piece_duration,
            Some(PieceDuration {
                duration_ms: 750,
                pieces: 2
            })
        );
        tokio::time::advance(PIECE_DURATION_MAX_AGE / 2).await;
        publish(next, 750);
        tokio::time::advance(PIECE_DURATION_MAX_AGE / 2).await;
        publish(drained, 0);
        assert_eq!(metrics.snapshot().recent_piece_duration, None);
    }

    #[test]
    fn rate_measures_flow_and_expires() {
        let start = Instant::now();
        let mut meter = RateMeter::new(start, 0);
        for second in 1..=10 {
            let now = start + Duration::from_secs(second);
            meter.observe(now, second * 1024);
            assert_eq!(meter.rate(now, second * 1024), 1024);
        }
        assert_eq!(meter.rate(start + Duration::from_secs(15), 10240), 0);
    }
    #[test]
    fn rate_reads_are_pure() {
        let start = Instant::now();
        let meter = RateMeter::new(start, 0);
        let now = start + Duration::from_secs(1);
        assert_eq!(meter.rate(now, 1024), 1024);
        assert_eq!(meter.rate(now, 1024), 1024);
        assert_eq!(meter.samples.len(), 1);
    }
    #[test]
    fn rate_reset_is_not_traffic() {
        let start = Instant::now();
        let mut meter = RateMeter::new(start, 10000);
        assert_eq!(meter.rate(start + Duration::from_secs(1), 5), 0);
        meter.observe(start + Duration::from_secs(1), 5);
        assert_eq!(meter.rate(start + Duration::from_secs(2), 1029), 1024);
    }
    #[test]
    fn rate_history_is_bounded() {
        let start = Instant::now();
        let mut meter = RateMeter::new(start, 0);
        for second in 1..=10000 {
            meter.observe(start + Duration::from_secs(second), second);
            assert!(meter.samples.len() <= 6);
        }
    }
    #[test]
    fn bitrate_saturates_without_changing_totals() {
        let now = Instant::now();
        let received = Arc::new(AtomicU64::new(0));
        let metrics = LiveMetrics::new(
            Arc::new(AtomicU64::new(7)),
            received.clone(),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU32::new(0)),
            Arc::new(AtomicU32::new(0)),
        );
        received.store(u64::MAX, Ordering::Relaxed);
        // Inject the measurement epoch without sleeping.
        metrics.measured.lock().unwrap().down = RateMeter::new(now - Duration::from_secs(1), 0);
        assert_eq!(metrics.snapshot().bitrate, u64::MAX);
        assert_eq!(metrics.snapshot().downloaded, 7);
    }

    #[tokio::test]
    async fn sampler_drop_releases_its_metrics() {
        let metrics = LiveMetrics::new(
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU32::new(0)),
            Arc::new(AtomicU32::new(0)),
        );
        let weak = Arc::downgrade(&metrics);
        let sampler = spawn_sampler(metrics.clone());
        tokio::task::yield_now().await;
        drop(metrics);
        drop(sampler);
        tokio::task::yield_now().await;
        assert!(weak.upgrade().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn upload_only_and_retained_reader_decay() {
        let downloaded = Arc::new(AtomicU64::new(81));
        let received = Arc::new(AtomicU64::new(0));
        let uploaded = Arc::new(AtomicU64::new(0));
        let metrics = LiveMetrics::new(
            downloaded,
            received,
            uploaded.clone(),
            Arc::new(AtomicU32::new(2)),
            Arc::new(AtomicU32::new(1)),
        );
        let sampler = spawn_sampler(metrics.clone());
        uploaded.store(1024, Ordering::Relaxed);
        tokio::time::advance(Duration::from_secs(1)).await;
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.upload_rate, 1024);
        assert_eq!(snapshot.bitrate, 0);
        assert_eq!(snapshot.downloaded, 81);
        assert_eq!(snapshot.peers, 2);
        drop(sampler);
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_eq!(metrics.snapshot().upload_rate, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn peer_rows_carry_sampled_rates_and_window_share_until_the_peer_leaves() {
        use acestream_swarm::live_session::{LiveObserver, LivePosition};
        let metrics = LiveMetrics::new(
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU32::new(0)),
            Arc::new(AtomicU32::new(0)),
        );
        let table = LiveObserver::peer_table(metrics.as_ref()).unwrap();
        let addr = std::net::SocketAddrV4::new([192, 0, 2, 7].into(), 8621);
        let peer = table.register_synthetic(addr, 15, 30, Default::default());
        let rows = metrics.peers();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].peer.addr, Some(addr));
        assert_eq!((rows[0].download_rate, rows[0].upload_rate), (0, 0));
        assert_eq!(rows[0].has_percent, None, "no position yet");

        LiveObserver::publish_position(
            metrics.as_ref(),
            Some(LivePosition {
                pos: Some(10),
                delivered: Some(10),
                last: Some(19),
                head: Some(19),
                live_first: Some(10),
                live_last: Some(19),
                buffer_pieces: 0,
                buffer_complete: false,
            }),
            0,
        );
        metrics.sample();
        peer.add_downloaded(4000);
        peer.add_uploaded(2000);
        tokio::time::advance(Duration::from_secs(2)).await;
        metrics.sample();
        let row = &metrics.peers()[0];
        assert_eq!((row.download_rate, row.upload_rate), (2000, 1000));
        assert_eq!((row.peer.downloaded, row.peer.uploaded), (4000, 2000));
        assert_eq!(row.has_percent, Some(50.0), "pieces 15..=19 of 10..=19");

        // The peer's window moves past the range still being requested: the share drops.
        // A trailing-edge frame (id=10) carries `min_piece + 1`.
        peer.observe_received(&acestream_wire::message::PeerMessage::Unknown {
            id: 10,
            payload: [[0; 4], 19_u32.to_be_bytes()].concat(),
        });
        let row = &metrics.peers()[0];
        assert_eq!(row.has_percent, Some(20.0), "pieces 18..=19");
        assert_eq!((row.peer.min_piece, row.peer.max_piece), (18, 30));
        peer.set_window(25, 40);
        let row = &metrics.peers()[0];
        assert_eq!(row.has_percent, Some(0.0));
        assert_eq!((row.peer.min_piece, row.peer.max_piece), (25, 40));

        drop(peer);
        metrics.sample();
        assert!(metrics.peers().is_empty());
        assert!(metrics.measured.lock().unwrap().peer_rates.is_empty());
    }
}
