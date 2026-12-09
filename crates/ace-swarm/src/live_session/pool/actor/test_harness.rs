//! Test-only `PoolActor` construction. [`PoolActor::for_test`] fills in the state every
//! actor test shares; each test states what differs with struct-update syntax:
//! `PoolActor { observed_capacity: (1, 0), ..PoolActor::for_test(deps, channels, peers) }`.
use super::*;

/// Counters a test actor reports into, kept by the test to assert on.
#[derive(Default)]
pub(super) struct TestCounters {
    pub(super) downloaded: Arc<AtomicU64>,
    pub(super) uploaded: Arc<AtomicU64>,
    pub(super) peers_served: Arc<AtomicU32>,
    pub(super) peer_count: Arc<AtomicU32>,
}

/// The actor's own channel endpoints: peer events and pool refills.
pub(super) struct TestChannels {
    pub(super) event_tx: mpsc::Sender<PeerEvent>,
    pub(super) event_rx: mpsc::Receiver<PeerEvent>,
    pub(super) pex_tx: mpsc::Sender<PoolRefill>,
    pub(super) refill_rx: mpsc::Receiver<PoolRefill>,
}

impl TestChannels {
    /// The capacities most actor tests use: 128 peer events, 2 refills.
    pub(super) fn new() -> Self {
        Self::with_capacity(128, 2)
    }

    pub(super) fn with_capacity(events: usize, refills: usize) -> Self {
        let (event_tx, event_rx) = mpsc::channel(events);
        let (pex_tx, refill_rx) = mpsc::channel(refills);
        Self {
            event_tx,
            event_rx,
            pex_tx,
            refill_rx,
        }
    }
}

/// Session state the actor borrows. The test owns it, so it can prepare and inspect it
/// around the actor.
pub(super) struct TestDeps<'a> {
    pub(super) info: &'a StreamInfo,
    pub(super) identity: &'a Identity,
    pub(super) seed: &'a SeedConfig,
    pub(super) store: &'a Arc<tokio::sync::Mutex<PieceStore>>,
    pub(super) tx: &'a mpsc::Sender<LiveOutput>,
    pub(super) counters: &'a TestCounters,
    pub(super) candidates: &'a mut SessionCandidates,
    pub(super) discovery_run: &'a mut Option<DiscoveryRun>,
    pub(super) continuity: &'a mut Continuity,
}

impl<'a> PoolActor<'a> {
    /// A steady-state actor over `peers`: no activation, refresh probe, publication or gossip
    /// in flight, no losses, refills closed, an observed capacity of `(2, 0)`, two chunks per
    /// piece, the seed's recovery policy, and the next peer id after the highest in `peers`.
    pub(super) fn for_test(
        deps: TestDeps<'a>,
        channels: TestChannels,
        peers: BTreeMap<u64, PeerRuntime>,
    ) -> Self {
        let TestDeps {
            info,
            identity,
            seed,
            store,
            tx,
            counters,
            candidates,
            discovery_run,
            continuity,
        } = deps;
        let TestChannels {
            event_tx,
            event_rx,
            pex_tx,
            refill_rx,
        } = channels;
        PoolActor {
            output_reservation: None,
            activation: None,
            reciprocal: Default::default(),
            refresh: Default::default(),
            publication: None,
            gossip: None,
            closed_peer_events: BTreeMap::new(),
            observed_retry: Instant::now(),
            observed_capacity: (2, 0),
            refill_closed: true,
            next_peer_id: peers.keys().next_back().map_or(1, |id| id + 1),
            loss_count: 0,
            peers,
            initial_connects: None,
            deferred_initial: Vec::new(),
            learned_pending: HashSet::new(),
            learned_connects: tokio::task::JoinSet::new(),
            inbound: Default::default(),
            pex_tx,
            refill_rx,
            event_rx,
            event_tx,
            _stats_guard: LiveStatsGuard(None),
            live_recovery: seed.live_recovery,
            info,
            identity,
            chunks_per_piece: 2,
            tx,
            downloaded: &counters.downloaded,
            uploaded: &counters.uploaded,
            peers_served: &counters.peers_served,
            seed,
            store,
            candidates,
            peer_count: &counters.peer_count,
            reachability: None,
            discovery_run,
            continuity,
        }
    }
}
