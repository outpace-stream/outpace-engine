//! Live acquisition: discovery, the download worker and the source that owns both.

use crate::{
    announce::announce_seeder_periodically,
    live_stats::{spawn_sampler, LiveMetrics, MetricsSampler},
};
use acestream_swarm::live_session::{
    follow_live, LiveCounters, LiveSeedOptions, LiveSessionInputs,
};
use acestream_swarm::{
    discover::DiscoveryOptions,
    listen::SeedRegistry,
    live_session::{DiscoveryRun, LiveOutput, PeerDiscovery, StoreFactory, WarmPeerCache},
    peer_policy::PeerPolicy,
    reachability::ReachabilityMonitor,
    types::{StreamInfo, StreamMetadata},
};
use acestream_wire::identity::Identity;
use logging::alog;
use std::{
    net::SocketAddrV4,
    sync::{
        atomic::{AtomicU32, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use stream_core::{
    async_trait, Bytes, ProviderError, SourceStats, StatsHandle, StatsReader, TsSource,
};
use tokio::sync::{mpsc, watch};

const INITIAL_DISCOVERY_BUDGET: Duration = Duration::from_secs(10);
const EMPTY_DISCOVERY_RETRY_GAP: Duration = Duration::from_secs(1);
/// `OUTPACE_PROXY_MODE=fallback`: how long a direct start may have candidates but no connected
/// peer before new connections switch to the proxy.
const FALLBACK_CONNECT_WINDOW: Duration = Duration::from_secs(10);

pub struct AceSource {
    pub metrics: Option<Arc<LiveMetrics>>,
    pub sampler: Option<MetricsSampler>,
    pub worker: Option<tokio::task::JoinHandle<()>>,
    pub rx: mpsc::Receiver<LiveOutput>,
    pub discontinuity: bool,
    pub peers: Arc<AtomicU32>,
    pub downloaded: Arc<AtomicU64>,
    pub uploaded: Arc<AtomicU64>,
    pub peers_served: Arc<AtomicU32>,
    pub metadata: StreamMetadata,
    pub resolution: Option<stream_core::ResolutionProvenance>,
    pub resolved_at: Instant,
}

impl Drop for AceSource {
    fn drop(&mut self) {
        // Explicit shutdown owns successful completion. Drop only contains a caller
        // that failed to use that contract; it must not leave acquisition running.
        self.rx.close();
        if let Some(worker) = &self.worker {
            worker.abort();
        }
    }
}

#[async_trait]
impl TsSource for AceSource {
    async fn next(&mut self) -> Option<Bytes> {
        let output = self.rx.recv().await?;
        self.discontinuity = output.discontinuity;
        Some(output.bytes)
    }
    async fn shutdown(&mut self) {
        self.rx.close();
        if let Some(worker) = self.worker.as_mut() {
            if let Err(error) = worker.await {
                alog!("[ace] source owner ended unexpectedly during shutdown");
                if error.is_panic() {
                    std::panic::resume_unwind(error.into_panic());
                }
                panic!("ACE source owner cleanup is unconfirmed");
            }
            self.worker.take();
        }
        if let Some(sampler) = self.sampler.as_mut() {
            sampler.shutdown().await;
        }
    }
    fn take_discontinuity(&mut self) -> bool {
        std::mem::take(&mut self.discontinuity)
    }
    fn stats(&self) -> SourceStats {
        if let Some(metrics) = &self.metrics {
            return StatsReader::snapshot(metrics.as_ref());
        }
        SourceStats {
            peers: self.peers.load(Ordering::Relaxed),
            bitrate: 0,
            buffer_ms: 0,
            downloaded: self.downloaded.load(Ordering::Relaxed),
            uploaded: self.uploaded.load(Ordering::Relaxed),
            peers_served: self.peers_served.load(Ordering::Relaxed),
            ..SourceStats::default()
        }
    }
    fn stats_handle(&self) -> Option<StatsHandle> {
        self.metrics
            .as_ref()
            .map(|metrics| metrics.clone() as StatsHandle)
    }
    fn resolved_at(&self) -> Option<Instant> {
        Some(self.resolved_at)
    }
    fn set_resolution(&mut self, resolution: stream_core::ResolutionProvenance) {
        self.resolution = Some(resolution);
    }
    fn resolution(&self) -> Option<stream_core::ResolutionProvenance> {
        self.resolution
    }
    fn metadata(&self) -> StreamMetadata {
        self.metadata.clone()
    }
}
/// Everything one live start needs. The host takes its policy snapshot when it builds this, so
/// a later policy change reaches only later sessions.
pub struct LiveOpen<'a> {
    pub peer_policy: &'a PeerPolicy,
    pub bootstrap_peers: &'a [SocketAddrV4],
    pub warm_peers: &'a WarmPeerCache,
    pub identity: &'a Arc<Identity>,
    pub seed_registry: &'a SeedRegistry,
    pub announce_peer_port: &'a watch::Receiver<Option<u16>>,
    pub reachability: &'a watch::Receiver<Option<Arc<ReachabilityMonitor>>>,
    pub store_factory: StoreFactory,
    pub enable_seeding: bool,
    pub prefetch_pieces: u64,
    pub skip_repeats: bool,
    pub live_recovery: acestream_swarm::live_session::LiveRecoveryOptions,
}

impl LiveOpen<'_> {
    /// Find first candidates for a resolved descriptor and start its download worker. The
    /// returned source is unbuffered: the host applies its own startup buffer.
    pub async fn open(
        self,
        id: &str,
        info: StreamInfo,
        discovery: PeerDiscovery,
        resolved_at: Instant,
    ) -> Result<AceSource, ProviderError> {
        // Bootstrap peers are the proven/direct path and must be tried without waiting for
        // tracker/DHT discovery. Background refill can still discover more peers after start.
        let mut initial_run = None;
        let peers = if self.peer_policy.is_private() {
            self.peer_policy.endpoints()
        } else if self.bootstrap_peers.is_empty() {
            // One budget covers warm-cache initialization, both generations and the gap.
            let deadline = tokio::time::Instant::now() + INITIAL_DISCOVERY_BUDGET;
            // Keep the task owner outside the deadline-selected future so timeout can
            // close and join it before the provider releases its opening reservation.
            let mut run = DiscoveryRun::start(&discovery, DiscoveryOptions::default());
            let acquired = tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => None,
                result = async {
                    self.warm_peers.initialized().await;
                    let mut peers = self.warm_peers.candidate_addresses(&info.infohash);
                    let mut retried = false;
                    loop {
                        if peers.is_empty() {
                            // None means all candidate producers finished, not merely a quiet run.
                            peers.extend(run.next_candidate().await);
                        }
                        while let Ok(peer) = run.try_next_candidate() {
                            peers.push(peer);
                        }
                        if !peers.is_empty() || retried {
                            break Some(peers);
                        }
                        // Join the empty generation before replacing it. The manager owns
                        // this opening future through requester cancellation.
                        run.shutdown().await;
                        tokio::time::sleep(EMPTY_DISCOVERY_RETRY_GAP).await;
                        if tokio::time::Instant::now() >= deadline {
                            break None;
                        }
                        retried = true;
                        run = DiscoveryRun::start(&discovery, DiscoveryOptions::default());
                    }
                } => result,
            };
            // The deadline also wins if acquisition becomes ready in the same poll, or
            // synchronous candidate collection crosses expiry before the timer is polled again.
            match acquired {
                Some(peers) if tokio::time::Instant::now() < deadline => {
                    if peers.is_empty() {
                        run.shutdown().await;
                    } else {
                        initial_run = Some(run);
                    }
                    peers
                }
                _ => {
                    run.shutdown().await;
                    return Err(ProviderError::NoPeers(
                        "initial peer discovery timed out".into(),
                    ));
                }
            }
        } else {
            self.bootstrap_peers.to_vec()
        };
        alog!(
            "[ace] discovery stage=first-candidates after_resolution_ms={} count={}",
            resolved_at.elapsed().as_millis(),
            peers.len()
        );
        alog!("[ace] open {id}: discovered {} peer(s)", peers.len());
        if peers.is_empty() {
            return Err(ProviderError::NoPeers(
                "no peers (no trackers/bootstrap)".into(),
            ));
        }

        let (tx, rx) = mpsc::channel::<LiveOutput>(256);
        let peer_count = Arc::new(AtomicU32::new(0));
        let downloaded = Arc::new(AtomicU64::new(0));
        let uploaded = Arc::new(AtomicU64::new(0));
        let peers_served = Arc::new(AtomicU32::new(0));
        let identity = self.identity.clone();
        let stats_peers = peer_count.clone();
        let stats_downloaded = downloaded.clone();
        let stats_uploaded = uploaded.clone();
        let stats_peers_served = peers_served.clone();
        let metrics = LiveMetrics::new(
            stats_downloaded.clone(),
            Arc::new(AtomicU64::new(0)),
            stats_uploaded.clone(),
            stats_peers.clone(),
            stats_peers_served.clone(),
        );
        // The live loop leases its seed store under the infohash; inbound peers it serves are
        // counted by that key's coordinator.
        metrics.set_seed_key(info.infohash);
        let sampler = spawn_sampler(metrics.clone());
        let seed = LiveSeedOptions {
            peer_policy: self.peer_policy.clone(),
            metrics: Some(metrics.clone()),
            registry: self.seed_registry.clone(),
            store_factory: self.store_factory,
            enabled: self.enable_seeding,
            prefetch_pieces: self.prefetch_pieces,
            skip_repeats: self.skip_repeats,
            live_recovery: self.live_recovery,
            warm_peers: self.warm_peers.clone(),
        };
        let announce_info = info.clone();
        let metadata = info.metadata.clone();
        let announce_port = self.announce_peer_port.clone();
        let reachability = Some(self.reachability.clone());
        let private = self.peer_policy.is_private();
        // `OUTPACE_PROXY_MODE=fallback`: candidates were found, but if no peer of this start
        // connects at all within the window (a peer that connected and dropped still counts),
        // switch new dials to the proxy. This start's first connection disarms it; other
        // starts' connections don't. Armed before the worker is spawned so its first connection
        // cannot be missed. The live loop keeps retrying candidates, so this start continues
        // through the proxy without a restart. It holds no strong reference to the session,
        // and does nothing once the session has ended.
        if let Some(window) =
            net::proxy::fallback_connect_window(info.infohash, FALLBACK_CONNECT_WINDOW)
        {
            let session = Arc::downgrade(&peer_count);
            tokio::spawn(async move {
                if window.await && session.strong_count() > 0 {
                    net::proxy::engage_fallback();
                }
            });
        }
        let worker = tokio::spawn(async move {
            // Run the download loop and the periodic seeder self-announce concurrently;
            // whichever ends first (normally `follow_live`, when the consumer drops) tears
            // down the other — no separate lifecycle to manage.
            tokio::select! {
                _ = follow_live(LiveSessionInputs { info, peers, identity, output: tx, counters: LiveCounters { peers: stats_peers, downloaded, uploaded, peers_served }, seed, discovery, reachability, initial_run }) => {},
                _ = async { if private { std::future::pending::<()>().await; } else { announce_seeder_periodically(announce_info, announce_port).await; } } => {},
            }
        });
        let source = AceSource {
            metrics: Some(metrics),
            sampler: Some(sampler),
            worker: Some(worker),
            rx,
            discontinuity: false,
            peers: peer_count,
            downloaded: stats_downloaded,
            uploaded: stats_uploaded,
            peers_served: stats_peers_served,
            metadata,
            resolution: None,
            resolved_at,
        };
        Ok(source)
    }
}
