//! Engine side of a live start: snapshots the session policy for the provider crate and wraps
//! its source in the one startup buffer.
use super::*;
use acestream_provider::live::LiveOpen;

mod broadcast;
pub(super) use broadcast::BroadcastSource;

impl AceProvider {
    // Injected discovery keeps protocol regressions offline.
    #[cfg(test)]
    pub(super) async fn open_resolved(
        &self,
        id: &str,
        info: StreamInfo,
        discovery: PeerDiscovery,
    ) -> Result<Box<dyn TsSource>, ProviderError> {
        self.open_resolved_at(id, info, discovery, Instant::now())
            .await
    }

    pub(super) async fn open_resolved_at(
        &self,
        id: &str,
        info: StreamInfo,
        discovery: PeerDiscovery,
        resolved_at: Instant,
    ) -> Result<Box<dyn TsSource>, ProviderError> {
        // One snapshot for this session; a later policy change reaches only later sessions.
        let policy = self.session_policy();
        let startup_buffer = policy.startup_buffer;
        let bitrate = info.metadata.bitrate;
        let source = LiveOpen {
            peer_policy: &self.peer_policy,
            bootstrap_peers: &self.bootstrap_peers,
            warm_peers: &self.warm_peers,
            identity: &self.identity,
            seed_registry: &self.seed_registry,
            announce_peer_port: &self.announce_peer_port,
            reachability: &self.reachability,
            store_factory: self.store_factory(&info),
            enable_seeding: self.enable_seeding,
            prefetch_pieces: super::prefetch_policy_for(&policy, &info),
            start_target: super::start_target_for(&policy, &info),
            skip_repeats: policy.skip_repeats,
            live_recovery: policy.live_recovery.into(),
        }
        .open(id, info, discovery, resolved_at)
        .await?;
        Ok(StartupBufferedSource::for_live(
            Box::new(source),
            startup_buffer,
            bitrate,
            resolved_at,
        ))
    }
}
