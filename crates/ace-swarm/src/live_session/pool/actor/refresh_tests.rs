//! Issue #601: a full pool replaces lagging upstreams with fresher ones, with bounded churn.
use super::refresh::*;
use super::*;

const PREFETCH: u64 = 20;

fn freshness(next_needed: u64, head: u64) -> Freshness {
    Freshness {
        next_needed,
        head,
        lag: lag_pieces(PREFETCH),
    }
}

fn view(id: u64, max_piece: u64) -> UpstreamView {
    UpstreamView {
        id,
        min_piece: 0,
        max_piece,
        in_flight: 0,
    }
}

#[test]
fn the_lag_threshold_is_a_quarter_of_the_cushion_within_bounds() {
    assert_eq!(lag_pieces(0), 2);
    assert_eq!(lag_pieces(8), 2);
    assert_eq!(lag_pieces(20), 5);
    assert_eq!(lag_pieces(32), 8);
    assert_eq!(lag_pieces(10_000), 64);
}

#[test]
fn the_admission_floor_is_stricter_than_the_eviction_floor_and_never_above_the_head() {
    for head in [0u64, 1, 5, 20, 100, 1000] {
        for behind in [0, 1, 4, 5, 9, 10, 20, 40] {
            let next_needed = (head + 1).saturating_sub(behind);
            for prefetch in [0, 8, 20, 32, 10_000] {
                let f = Freshness {
                    next_needed,
                    head,
                    lag: lag_pieces(prefetch),
                };
                assert!(
                    f.admission_floor() >= f.eviction_floor(),
                    "hysteresis: {f:?}"
                );
                assert!(
                    f.admission_floor() <= head,
                    "a peer at the head is admitted: {f:?}"
                );
            }
        }
    }
    // Cursor far behind the head: the cursor lead decides.
    let f = freshness(80, 100);
    assert_eq!((f.eviction_floor(), f.admission_floor()), (85, 90));
    // Caught up: the gap to the corroborated head decides.
    let f = freshness(101, 100);
    assert_eq!((f.eviction_floor(), f.admission_floor()), (96, 99));
}

#[test]
fn the_victim_is_the_most_lagging_upstream_past_its_tenure_with_a_fresh_peer_covering() {
    let base = Instant::now();
    let now = base + MIN_UPSTREAM_TENURE;
    let f = freshness(80, 100);
    let mut refresh = UpstreamRefresh::starting(base);
    let peers = [view(1, 100), view(2, 84), view(3, 82), view(4, 86)];
    assert_eq!(refresh.lagging_victim(now, f, &peers), Some(3));

    // Within its tenure a peer is left alone; the next lagging one is chosen instead.
    refresh.note_admitted(3, base + Duration::from_secs(5), false, |_| true);
    assert_eq!(refresh.lagging_victim(now, f, &peers), Some(2));

    // No peer that is not lagging covers the cursor: keep everyone.
    let mut refresh = UpstreamRefresh::starting(base);
    let uncovered = [
        UpstreamView {
            min_piece: 81,
            ..view(1, 100)
        },
        view(2, 84),
    ];
    assert_eq!(refresh.lagging_victim(now, f, &uncovered), None);

    // Nobody is lagging.
    assert_eq!(
        refresh.lagging_victim(now, f, &[view(1, 100), view(2, 85)]),
        None
    );
}

#[test]
fn replacements_are_rate_limited_and_back_off_when_no_fresh_peer_arrives() {
    let base = Instant::now();
    let check = Duration::from_secs(1);
    let mut refresh = UpstreamRefresh::starting(base);
    assert!(refresh.due(base, check));
    assert!(!refresh.due(base, check), "one scan per check interval");
    refresh.record_eviction(base);
    assert!(refresh.reserved(base));
    assert!(refresh.gate_applies(base, 3, 4));
    assert!(
        !refresh.gate_applies(base, 2, 4),
        "only the last slot is held"
    );
    let at = |s| base + Duration::from_secs(s);
    assert!(!refresh.due(at(9), check));
    // The reservation ends unfilled: the slot opens and the interval doubles.
    refresh.expire(at(30));
    assert!(!refresh.reserved(at(30)));
    assert!(!refresh.gate_applies(at(30), 3, 4));
    assert!(!refresh.due(at(15), check), "now twice the base interval");
    assert!(refresh.due(at(20), check));

    // A fresh peer filling a reserved slot resets the interval.
    refresh.record_eviction(at(20));
    refresh.note_admitted(9, at(25), true, |_| true);
    assert!(!refresh.reserved(at(25)));
    assert!(refresh.due(at(30), check));
}

/// A synthetic live swarm, driven once per second through the policy above. The live edge
/// advances 0.75 pieces/s. Each peer's window ends `lag` pieces behind the edge and it
/// delivers `rate` milli-pieces per second of the pieces we need, while its window still
/// covers our cursor. Refill dials one candidate per second.
#[derive(Clone, Copy)]
struct SimPeer {
    lag: u64,
    rate: u64,
}

const FRESH: SimPeer = SimPeer { lag: 0, rate: 250 };
const LAGGING: SimPeer = SimPeer { lag: 19, rate: 100 };
const SIM_MAX_ACTIVE: usize = 4;
const EDGE_RATE: u64 = 750;

#[derive(Debug, Default)]
struct Sim {
    evictions: usize,
    last_eviction_at: Option<u64>,
    min_pool: usize,
    final_gap: u64,
    max_gap: u64,
}

fn simulate(swarm: &[SimPeer], initial: &[usize], replace: bool, secs: u64) -> Sim {
    let base = Instant::now();
    let mut refresh = UpstreamRefresh::starting(base);
    let mut edge: u64 = 1_000_000;
    let mut cursor = edge - PREFETCH * 1000;
    let mut head = edge / 1000;
    let mut pool: Vec<(usize, u64)> = initial.iter().map(|&p| (p, p as u64)).collect();
    let mut next_id = swarm.len() as u64;
    let mut cooldown = vec![base; swarm.len()];
    let mut next_candidate = 0;
    let mut sim = Sim {
        min_pool: usize::MAX,
        ..Default::default()
    };
    for t in 1..=secs {
        let now = base + Duration::from_secs(t);
        edge += EDGE_RATE;
        let edge_piece = edge / 1000;
        let max_of = |p: usize| edge_piece.saturating_sub(swarm[p].lag);
        let next = cursor / 1000;
        let served: u64 = pool
            .iter()
            .filter(|&&(p, _)| max_of(p) >= next)
            .map(|&(p, _)| swarm[p].rate)
            .sum();
        let cap = pool.iter().map(|&(p, _)| max_of(p)).max().unwrap_or(0) + 1;
        cursor = (cursor + served).min(cap * 1000).max(cursor);
        let mut edges: Vec<u64> = pool.iter().map(|&(p, _)| max_of(p)).collect();
        edges.sort_unstable();
        if edges.len() >= 2 {
            head = head.max(edges[edges.len() - 2]);
        }
        let next = cursor / 1000;
        let f = Freshness {
            next_needed: next,
            head: head.max(next.saturating_sub(1)),
            lag: lag_pieces(PREFETCH),
        };
        let in_pool = |pool: &[(usize, u64)], c: usize| pool.iter().any(|&(p, _)| p == c);
        if replace {
            refresh.expire(now);
            if pool.len() >= SIM_MAX_ACTIVE && refresh.due(now, Duration::from_secs(1)) {
                let views: Vec<_> = pool.iter().map(|&(p, id)| view(id, max_of(p))).collect();
                let untried = (0..swarm.len()).any(|c| cooldown[c] <= now && !in_pool(&pool, c));
                if let Some(victim) = refresh.lagging_victim(now, f, &views).filter(|_| untried) {
                    let at = pool.iter().position(|&(_, id)| id == victim).unwrap();
                    let (p, _) = pool.remove(at);
                    cooldown[p] = now + LAGGING_PEER_COOLDOWN;
                    refresh.record_eviction(now);
                    sim.evictions += 1;
                    sim.last_eviction_at = Some(t);
                }
            }
        }
        if pool.len() < SIM_MAX_ACTIVE {
            let candidate = (0..swarm.len())
                .map(|i| (next_candidate + i) % swarm.len())
                .find(|&c| cooldown[c] <= now && !in_pool(&pool, c));
            if let Some(c) = candidate {
                next_candidate = c + 1;
                let max = max_of(c);
                let resumable = max >= next || (next > f.head && max >= f.head);
                if !resumable {
                    cooldown[c] = now + Duration::from_secs(8);
                } else if replace
                    && refresh.gate_applies(now, pool.len(), SIM_MAX_ACTIVE)
                    && max < f.admission_floor()
                {
                    cooldown[c] = now + LAGGING_PEER_COOLDOWN;
                } else {
                    pool.push((c, next_id));
                    let ids: Vec<u64> = pool.iter().map(|&(_, id)| id).collect();
                    refresh.note_admitted(next_id, now, max >= f.admission_floor(), |id| {
                        ids.contains(&id)
                    });
                    next_id += 1;
                }
            }
        }
        let gap = edge_piece.saturating_sub(cursor / 1000);
        sim.max_gap = sim.max_gap.max(gap);
        sim.final_gap = gap;
        if t > 5 {
            sim.min_pool = sim.min_pool.min(pool.len());
        }
    }
    sim
}

/// Two fresh and two lagging upstreams, with fresh and lagging candidates interleaved.
fn mixed_swarm() -> Vec<SimPeer> {
    let mut swarm = vec![FRESH, FRESH, LAGGING, LAGGING];
    for i in 0..24 {
        swarm.push(if i % 6 == 5 { FRESH } else { LAGGING });
    }
    swarm
}

#[test]
fn with_fresher_peers_available_the_cursor_keeps_up_with_the_live_edge() {
    let swarm = mixed_swarm();
    let before = simulate(&swarm, &[0, 1, 2, 3], false, 600);
    let after = simulate(&swarm, &[0, 1, 2, 3], true, 600);
    // Without replacement the pool keeps delivering 0.70 pieces/s against a 0.75 edge.
    assert!(
        before.final_gap > PREFETCH + 20,
        "the old policy falls behind: {before:?}"
    );
    assert_eq!(before.evictions, 0);
    // With it, both lagging upstreams are replaced by fresh ones and the cursor catches up.
    assert!(after.final_gap <= 2, "the cursor keeps up: {after:?}");
    assert!(after.max_gap <= PREFETCH + 2, "{after:?}");
    assert_eq!(after.evictions, 2, "{after:?}");
    assert!(after.last_eviction_at.is_some_and(|t| t <= 60), "{after:?}");
    assert!(after.min_pool >= SIM_MAX_ACTIVE - 1, "{after:?}");
}

/// What replacement may cost, in pieces of cursor progress: per eviction, one lagging
/// peer's delivery for the reservation plus the one-second refill step of the model.
fn reservation_cost(evictions: usize) -> u64 {
    (evictions as u64 * LAGGING.rate * (SLOT_RESERVATION.as_secs() + 1)).div_ceil(1000)
}

/// The most replacements the eviction interval allows in `secs`: doubling from 10 s to
/// the 320 s cap takes six, then one per cap.
fn churn_bound(secs: u64) -> usize {
    6 + (secs / MAX_EVICTION_INTERVAL.as_secs()) as usize
}

#[test]
fn without_fresher_peers_churn_is_bounded_and_the_pool_keeps_its_slots() {
    let mut swarm = vec![FRESH, FRESH, LAGGING, LAGGING];
    swarm.extend(std::iter::repeat_n(LAGGING, 24));
    let before = simulate(&swarm, &[0, 1, 2, 3], false, 3600);
    let after = simulate(&swarm, &[0, 1, 2, 3], true, 3600);
    // As the cursor falls behind, the lagging peers' windows cover more of what it needs,
    // so they soon stop counting as lagging.
    assert!(after.evictions <= churn_bound(3600), "{after:?}");
    assert!(
        after.last_eviction_at.is_some_and(|t| t <= 120),
        "{after:?}"
    );
    assert!(after.min_pool >= SIM_MAX_ACTIVE - 1, "{after:?}");
    assert!(
        after.final_gap <= before.final_gap + reservation_cost(after.evictions),
        "before {before:?}, after {after:?}"
    );
}

#[test]
fn a_steady_pool_without_fresher_peers_loses_at_most_its_reservations() {
    // The fresh upstreams exactly hold the cursor's distance to the edge, so the lagging
    // ones stay lagging, and no candidate is fresher: the worst case for churn. Each
    // replacement leaves one slot empty for one reservation; that lets the cursor drift
    // back until the lagging windows cover enough of it, and replacement stops.
    const STEADY: SimPeer = SimPeer { lag: 0, rate: 275 };
    let mut swarm = vec![STEADY, STEADY, LAGGING, LAGGING];
    swarm.extend(std::iter::repeat_n(LAGGING, 24));
    let before = simulate(&swarm, &[0, 1, 2, 3], false, 3600);
    let after = simulate(&swarm, &[0, 1, 2, 3], true, 3600);
    assert_eq!(before.final_gap, PREFETCH, "{before:?}");
    assert!(after.evictions <= churn_bound(3600), "{after:?}");
    assert!(
        after.last_eviction_at.is_some_and(|t| t <= 120),
        "{after:?}"
    );
    assert!(after.min_pool >= SIM_MAX_ACTIVE - 1, "{after:?}");
    assert!(
        after.final_gap <= before.final_gap + reservation_cost(after.evictions),
        "before {before:?}, after {after:?}"
    );
}

#[test]
fn one_fresh_upstream_alone_never_marks_the_others_lagging() {
    // A single fresh window is one peer's claim: the corroborated head stays with the
    // second-highest edge, so nobody is replaced on its word (#560).
    let mut swarm = vec![FRESH, LAGGING, LAGGING, LAGGING];
    swarm.extend(std::iter::repeat_n(FRESH, 8));
    let after = simulate(&swarm, &[0, 1, 2, 3], true, 600);
    assert_eq!(after.evictions, 0, "{after:?}");
}

// --- Actor level -----------------------------------------------------------------------

fn info() -> StreamInfo {
    StreamInfo {
        protection: None,
        infohash: [0; 20],
        piece_length: 4,
        chunk_length: 2,
        trackers: vec![],
        metadata: Default::default(),
        sig_len: 0,
        source_pubkey: vec![],
    }
}

fn window(min_piece: u64, max_piece: u64) -> WireLivePosition {
    WireLivePosition {
        min_piece: min_piece as i64,
        max_piece: max_piece as i64,
        position: -1,
        distance_from_source: 1,
    }
}

fn addr(id: u16) -> SocketAddrV4 {
    SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 0, id as u8), 7000)
}

struct Fixture {
    info: StreamInfo,
    identity: Identity,
    policy: LiveRecoveryConfig,
    seed: SeedConfig,
    store: Arc<tokio::sync::Mutex<PieceStore>>,
    tx: mpsc::Sender<LiveOutput>,
    _output: mpsc::Receiver<LiveOutput>,
    downloaded: Arc<AtomicU64>,
    uploaded: Arc<AtomicU64>,
    served: Arc<AtomicU32>,
    count: Arc<AtomicU32>,
    continuity: Continuity,
    candidates: SessionCandidates,
    discovery: Option<DiscoveryRun>,
    windows: Vec<(u64, u64)>,
}

impl Fixture {
    /// A pool after output, cursor at `cursor`, with one upstream per `(min, max)` window
    /// (ids from 1), and a default `max_active_upstreams` of 4.
    fn new(head: u64, cursor: u64, windows: &[(u64, u64)]) -> Self {
        let info = info();
        let policy = LiveRecoveryConfig::default();
        let (mut continuity, start) = Continuity::fresh(&info, 0, head, PREFETCH, policy);
        assert!(cursor >= start);
        continuity.reasm.skip_to(cursor);
        continuity.emitted = 1;
        for (i, &(min, max)) in windows.iter().enumerate() {
            let id = i as u64 + 1;
            continuity.register_active_peer(id, addr(id as u16), window(min, max));
            continuity.set_peer_unchoked(id, true);
        }
        continuity.refresh_trusted_head();
        let (tx, output) = mpsc::channel(1);
        Self {
            seed: SeedConfig {
                peer_policy: Default::default(),
                metrics: None,
                registry: SeedRegistry::new(),
                store_factory: test_store_factory(4096, None),
                enabled: false,
                prefetch_pieces: PREFETCH,
                live_recovery: policy,
                warm_peers: WarmPeerCache::memory(),
            },
            store: Arc::new(tokio::sync::Mutex::new(PieceStore::new(4, 2, 4096))),
            info,
            identity: Identity::generate(),
            policy,
            tx,
            _output: output,
            downloaded: Default::default(),
            uploaded: Default::default(),
            served: Default::default(),
            count: Default::default(),
            continuity,
            candidates: SessionCandidates::default(),
            discovery: None,
            windows: windows.to_vec(),
        }
    }

    /// The actor, its upstreams admitted `tenure` ago.
    fn actor(&mut self, tenure: Duration) -> PoolActor<'_> {
        let peers = self
            .windows
            .iter()
            .enumerate()
            .map(|(i, &(min, max))| {
                let id = i as u64 + 1;
                let (commands, _) = mpsc::channel(64);
                let peer = PeerRuntime {
                    addr: addr(id as u16),
                    min_piece: min,
                    max_piece: max,
                    unchoked_peer: false,
                    produced_output: true,
                    seen_ids: HashSet::new(),
                    commands,
                    worker: tokio::spawn(std::future::pending()),
                };
                (id, peer)
            })
            .collect::<BTreeMap<_, _>>();
        let (event_tx, event_rx) = mpsc::channel(128);
        let (pex_tx, refill_rx) = mpsc::channel(2);
        PoolActor {
            output_reservation: None,
            activation: None,
            reciprocal: Default::default(),
            refresh: UpstreamRefresh::starting(Instant::now() - tenure),
            publication: None,
            gossip: None,
            closed_peer_events: BTreeMap::new(),
            observed_retry: Instant::now(),
            observed_capacity: (peers.len(), 0),
            refill_closed: true,
            next_peer_id: peers.len() as u64 + 1,
            loss_count: 0,
            peers,
            learned_pending: HashSet::new(),
            learned_connects: tokio::task::JoinSet::new(),
            inbound: Default::default(),
            pex_tx,
            refill_rx,
            event_rx,
            event_tx,
            _stats_guard: LiveStatsGuard(None),
            live_recovery: self.policy,
            info: &self.info,
            identity: &self.identity,
            chunks_per_piece: 2,
            tx: &self.tx,
            downloaded: &self.downloaded,
            uploaded: &self.uploaded,
            peers_served: &self.served,
            seed: &self.seed,
            store: &self.store,
            candidates: &mut self.candidates,
            peer_count: &self.count,
            reachability: None,
            discovery_run: &mut self.discovery,
            continuity: &mut self.continuity,
        }
    }
}

const CANDIDATE: SocketAddrV4 = SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 1, 1), 7000);

/// A dialled candidate at `max_piece`, delivered to the actor as background refill.
async fn refill(actor: &mut PoolActor<'_>, candidate: SocketAddrV4, max_piece: u64) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ours = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let _remote = listener.accept().await.unwrap();
    actor.candidates.learn(candidate, CandidateKind::Pex);
    actor.learned_pending.insert(candidate);
    let upstream = ConnectedUpstream {
        session: PeerSession::new(ours),
        addr: candidate,
        window: window(0, max_piece),
        unchoked: false,
        yourip: None,
    };
    assert!(matches!(
        actor.on_refill(PoolRefill::Learned(upstream)).await,
        WakeOutcome::Continue
    ));
}

#[tokio::test]
async fn a_full_pool_replaces_its_most_lagging_upstream_and_holds_the_slot_for_a_fresh_peer() {
    // Corroborated head 100, cursor 80, lag 5: lagging below 85, admitted from 90.
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84), (0, 82)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    assert_eq!(actor.continuity.trusted_head(), 100);
    let now = Instant::now();
    actor.replace_lagging_upstream(now);
    assert_eq!(
        actor.peers.keys().copied().collect::<Vec<_>>(),
        [1, 2, 3],
        "the upstream with the oldest window end goes"
    );
    assert_eq!(actor.refresh.evictions, 1);
    assert!(actor.refresh.reserved(now));

    // A candidate that could serve the cursor but lags is declined and cooled down.
    let laggard = SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 1, 2), 7000);
    refill(&mut actor, laggard, 86).await;
    assert!(actor.activation.is_none(), "declined for the reserved slot");
    let (_, retry_at) = actor.candidates.failure_snapshot(laggard).unwrap();
    assert!(retry_at >= now + LAGGING_PEER_COOLDOWN - Duration::from_secs(1));
    assert_eq!(
        actor.admission_floor(),
        90,
        "inbound adoption is offered the same floor"
    );

    // A fresh one takes it.
    refill(&mut actor, CANDIDATE, 97).await;
    assert!(actor.activation.is_some(), "a fresh peer is admitted");

    // Even refilled, the next replacement waits for the eviction interval.
    actor.activation = None;
    let (commands, _) = mpsc::channel(64);
    actor.peers.insert(
        9,
        PeerRuntime {
            addr: addr(9),
            min_piece: 0,
            max_piece: 100,
            unchoked_peer: false,
            produced_output: true,
            seen_ids: HashSet::new(),
            commands,
            worker: tokio::spawn(std::future::pending()),
        },
    );
    actor.replace_lagging_upstream(now + Duration::from_secs(5));
    assert_eq!(actor.refresh.evictions, 1, "rate-limited");
    actor.replace_lagging_upstream(now + EVICTION_INTERVAL);
    assert_eq!(actor.refresh.evictions, 2);
    assert!(!actor.peers.contains_key(&3));
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn without_a_replacement_reservation_refill_admits_any_peer_that_can_resume() {
    // Three of four slots used, no eviction made: refill behaves as before #601.
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84)]);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    assert_eq!(actor.admission_floor(), actor.continuity.resume_floor());
    refill(&mut actor, CANDIDATE, 86).await;
    assert!(actor.activation.is_some());
    actor.activation = None;
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn replacement_needs_tenure_output_a_fresh_cover_and_somewhere_to_go() {
    let lagging = [(0, 100), (0, 100), (0, 84), (0, 82)];
    // No candidate to take the slot.
    let mut f = Fixture::new(100, 80, &lagging);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // Within the minimum tenure.
    let mut f = Fixture::new(100, 80, &lagging);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(Duration::from_secs(1));
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // Before the first output.
    let mut f = Fixture::new(100, 80, &lagging);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    f.continuity.emitted = 0;
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // The fresh upstreams do not cover the cursor.
    let mut f = Fixture::new(100, 80, &[(90, 100), (90, 100), (0, 84), (0, 82)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // The pool has a free slot: refill handles it.
    let mut f = Fixture::new(100, 80, &lagging[..3]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 3);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn one_peer_claiming_a_far_head_cannot_get_the_others_replaced() {
    // The far claim is the highest edge; the corroborated head is the second-highest, so
    // the honest upstreams at 100 are not lagging (#560).
    let mut f = Fixture::new(100, 100, &[(0, 1_000_000), (0, 100), (0, 100), (0, 99)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    assert_eq!(actor.continuity.trusted_head(), 100);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[test]
#[ignore = "bounded synthetic measurement; run in release with --ignored --nocapture"]
fn upstream_refresh_measurement() {
    use std::hint::black_box;
    const ITERS: u32 = 200_000;
    let base = Instant::now();
    let now = base + MIN_UPSTREAM_TENURE;
    let check = Duration::from_secs(1);
    for peers in [4usize, 16, 256] {
        // Every other upstream lags, so the scan finds a victim and checks the cover.
        let views: Vec<_> = (0..peers)
            .map(|i| view(i as u64, if i % 2 == 0 { 100 } else { 82 }))
            .collect();
        for trial in 0..=5 {
            let mut refresh = UpstreamRefresh::starting(base);
            let start = Instant::now();
            for _ in 0..ITERS {
                black_box(refresh.lagging_victim(
                    black_box(now),
                    black_box(freshness(80, 100)),
                    black_box(&views),
                ));
            }
            let scan = start.elapsed().as_nanos() as f64 / f64::from(ITERS);
            // The per-turn cost on a full pool between scans: expire, then `due` refuses.
            let mut refresh = UpstreamRefresh::starting(base);
            refresh.due(now, Duration::from_secs(3600));
            let start = Instant::now();
            for _ in 0..ITERS {
                refresh.expire(black_box(now));
                black_box(refresh.due(black_box(now), check));
            }
            let idle = start.elapsed().as_nanos() as f64 / f64::from(ITERS);
            if trial > 0 {
                eprintln!(
                    "upstream_refresh peers={peers} trial={trial}: scan {scan:.1} ns/decision, idle {idle:.2} ns/turn"
                );
            }
        }
    }
}
