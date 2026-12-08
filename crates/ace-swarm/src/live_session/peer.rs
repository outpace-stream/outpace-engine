use super::connect_diagnostics::BasicReplyCause;
use super::continuity::ResumeCursor;
use super::*;

pub(super) fn prefer_window(candidate: &WireLivePosition, current: &WireLivePosition) -> bool {
    let score = |w: &WireLivePosition| (w.max_piece, w.position, -w.distance_from_source);
    score(candidate) > score(current)
}

#[cfg(test)]
pub(super) async fn peer_worker<S>(
    peer_id: u64,
    addr: SocketAddrV4,
    session: PeerSession<S>,
    commands: mpsc::Receiver<PeerCommand>,
    events: mpsc::Sender<PeerEvent>,
    request_floor: Arc<AtomicU64>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let stats = PeerStatsEntry::default().stats().clone();
    peer_worker_with_stats(
        peer_id,
        addr,
        session,
        commands,
        events,
        request_floor,
        stats,
    )
    .await;
}

pub(super) async fn peer_worker_with_stats<S>(
    peer_id: u64,
    addr: SocketAddrV4,
    mut session: PeerSession<S>,
    mut commands: mpsc::Receiver<PeerCommand>,
    events: mpsc::Sender<PeerEvent>,
    request_floor: Arc<AtomicU64>,
    stats: Arc<PeerStats>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    loop {
        tokio::select! {
            command = commands.recv() => {
                match command {
                    Some(PeerCommand::RequestPiece { piece, chunks_per_piece }) => {
                        for chunk in 0..chunks_per_piece {
                            if piece < request_floor.load(Ordering::Relaxed) {
                                break;
                            }
                            if session.send(&chunk_request(piece as u32, chunk)).await.is_err() {
                                let _ = events.send(PeerEvent::Lost { peer_id, addr }).await;
                                return;
                            }
                        }
                    }
                    Some(PeerCommand::Send(msg)) => {
                        if session.send(&msg).await.is_err() {
                            let _ = events.send(PeerEvent::Lost { peer_id, addr }).await;
                            return;
                        }
                        stats.observe_sent(&msg);
                    }
                    Some(PeerCommand::LiveHave(piece)) => {
                        let frame = ace_wire::live_codec::live_have_frame(piece);
                        if session.send_frame(&frame).await.is_err() {
                            let _ = events.send(PeerEvent::Lost { peer_id, addr }).await;
                            return;
                        }
                    }
                    Some(PeerCommand::Stop) | None => return,
                }
            }
            message = session.read_message() => {
                match message {
                    Ok(msg) => {
                        // Relaxed atomics on this peer's own entry: no lookup, lock or
                        // allocation, and no work for the single pool actor.
                        stats.observe_received(&msg);
                        if events.send(PeerEvent::Message { peer_id, addr, msg }).await.is_err() {
                            return;
                        }
                    }
                    Err(_) => {
                        let _ = events.send(PeerEvent::Lost { peer_id, addr }).await;
                        return;
                    }
                }
            }
        }
    }
}

// Bound the entire handshake/window exchange, not just TCP establishment: a silent
// preferred source must not monopolize a reconnect batch for the peer I/O timeout.
#[cfg(test)]
pub(super) async fn connect_upstream(addr: SocketAddrV4, infohash: [u8; 20]) -> PeerConnectAttempt {
    connect_upstream_with_policy(addr, infohash, crate::peer_policy::PeerPolicy::default()).await
}

pub(super) async fn connect_upstream_with_policy(
    addr: SocketAddrV4,
    infohash: [u8; 20],
    policy: crate::peer_policy::PeerPolicy,
) -> PeerConnectAttempt {
    let mut progress = PeerConnectProgress::new();
    let result = match tokio::time::timeout(
        CONNECT_TIMEOUT,
        connect_upstream_inner(addr, infohash, &mut progress, &policy),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => {
            progress.reply_timeout();
            Err(PeerConnectStage::TotalTimeout)
        }
    };
    let timing = progress.finish();
    let outcome = match &result {
        Ok(_) => "connected",
        Err(PeerConnectStage::PolicyDenied) => "policy_denied",
        Err(PeerConnectStage::Tcp) => "tcp",
        Err(PeerConnectStage::Handshake) => "handshake",
        Err(PeerConnectStage::Window) => "window",
        Err(PeerConnectStage::TotalTimeout) => "total_timeout",
    };
    crate::alog!(
        "[ace] upstream attempt: result={outcome} {}",
        timing.summary()
    );
    match result {
        Ok(upstream) => PeerConnectAttempt::Connected(upstream, timing),
        Err(stage) => PeerConnectAttempt::Failed(PeerConnectFailure {
            addr,
            stage,
            timing,
        }),
    }
}

async fn connect_upstream_inner(
    addr: SocketAddrV4,
    infohash: [u8; 20],
    progress: &mut PeerConnectProgress,
    policy: &crate::peer_policy::PeerPolicy,
) -> Result<ConnectedUpstream, PeerConnectStage> {
    crate::alog!("[ace] discovery stage=tcp-attempt");
    let mut session = match tokio::time::timeout(
        CONNECT_TIMEOUT,
        policy.dial_with(addr, crate::proxy::connect_peer),
    )
    .await
    {
        Ok(Ok(session)) => session,
        Ok(Err(crate::peer_policy::PeerDialError::Denied)) => {
            return Err(PeerConnectStage::PolicyDenied)
        }
        Ok(Err(crate::peer_policy::PeerDialError::Transport(_))) | Err(_) => {
            return Err(PeerConnectStage::Tcp);
        }
    };
    progress.advance(ConnectPhase::HandshakeSend);
    crate::alog!("[ace] discovery stage=tcp-connected");
    match session
        .perform_handshake_with_progress_observer(infohash, random_peer_id(), |event| {
            progress.observe_handshake(event);
        })
        .await
    {
        Ok(_) => progress.finish_handshake(BasicReplyCause::Valid),
        Err(error) => {
            progress.finish_handshake(BasicReplyCause::from_error(&error));
            return Err(PeerConnectStage::Handshake);
        }
    }
    progress.advance(ConnectPhase::Window);
    crate::alog!("[ace] discovery stage=bt-handshake");
    let Some((window, yourip, unchoked, client)) = read_peer_window(&mut session).await else {
        return Err(PeerConnectStage::Window);
    };
    // Connection history for `OUTPACE_PROXY_MODE=fallback`; a no-op otherwise.
    crate::proxy::note_live_peer_connected(&infohash);
    Ok(ConnectedUpstream {
        session,
        addr,
        window,
        unchoked,
        yourip,
        client,
    })
}

pub(super) fn pool_refill_candidates(
    peers: &[SocketAddrV4],
    active: &HashSet<SocketAddrV4>,
) -> Vec<SocketAddrV4> {
    peers
        .iter()
        .copied()
        .filter(|addr| !active.contains(addr))
        .collect()
}

pub(super) fn background_discovery_options() -> DiscoveryOptions {
    DiscoveryOptions {
        peer_target: BACKGROUND_DISCOVERY_PEER_TARGET,
        dht_budget: BACKGROUND_DISCOVERY_BUDGET,
    }
}

pub(super) struct InitialConnects {
    pub(super) tasks: tokio::task::JoinSet<PeerConnectAttempt>,
    pub(super) pending: HashMap<tokio::task::Id, (SocketAddrV4, Instant)>,
}

/// Connect eligible peers concurrently, admitting discovery updates into spare slots.
/// Finish an exploration cohort before retrying more explored peers, so fast but
/// unproductive sources cannot repeatedly cancel an untouched alternative. Each address
/// is attempted at most once per round; failed attempts retain their normal cooldown.
#[cfg(test)]
pub(super) async fn connect_pool(
    infohash: [u8; 20],
    candidates: &mut SessionCandidates,
    live_recovery: LiveRecoveryConfig,
    discovery: &mut Option<DiscoveryRun>,
    resume: Option<ResumeCursor>,
) -> Vec<ConnectedUpstream> {
    connect_pool_with_cancel(infohash, candidates, live_recovery, discovery, resume, None)
        .await
        .0
}

pub(super) async fn connect_pool_with_cancel(
    infohash: [u8; 20],
    candidates: &mut SessionCandidates,
    live_recovery: LiveRecoveryConfig,
    discovery: &mut Option<DiscoveryRun>,
    resume: Option<ResumeCursor>,
    output: Option<&mpsc::Sender<LiveOutput>>,
) -> (Vec<ConnectedUpstream>, Option<InitialConnects>) {
    let can_corroborate = resume.is_none() && output.is_some();
    let mut attempted = HashSet::new();
    let mut stats = PeerConnectStats::default();
    loop {
        if output.is_some_and(mpsc::Sender::is_closed) {
            return (Vec::new(), None);
        }
        drain_discovery(discovery, candidates);
        let Some(cohort) = candidates
            .eligible(Instant::now())
            .into_iter()
            .find(|addr| !attempted.contains(addr))
            .map(|addr| candidates.explorations(addr))
        else {
            break;
        };
        let mut set = tokio::task::JoinSet::new();
        let mut pending = HashMap::new();
        let mut connected: Vec<ConnectedUpstream> = Vec::new();
        let mut deadline = None;
        let mut canceled = false;
        loop {
            drain_discovery(discovery, candidates);
            // New, less-explored addresses may join this cohort. Already pending
            // attempts keep their slot and are never restarted by a discovery update.
            for addr in candidates.eligible(Instant::now()) {
                if set.len() + connected.len() >= live_recovery.max_parallel_connect {
                    break;
                }
                if candidates.explorations(addr) <= cohort && attempted.insert(addr) {
                    let attempt =
                        connect_upstream_with_policy(addr, infohash, candidates.policy().clone());
                    #[cfg(test)]
                    let lifetime = worker_ownership::lifetime_probe::capture_connect();
                    #[cfg(test)]
                    let task = set.spawn(async move {
                        let _lifetime = lifetime;
                        attempt.await
                    });
                    #[cfg(not(test))]
                    let task = set.spawn(attempt);
                    if can_corroborate {
                        pending.insert(task.id(), (addr, Instant::now() + CONNECT_TIMEOUT));
                    }
                }
            }
            if set.is_empty() || connected.len() >= live_recovery.max_active_upstreams {
                break;
            }
            tokio::select! {
                _ = async {
                    match output {
                        Some(output) => output.closed().await,
                        None => std::future::pending().await,
                    }
                } => { canceled = true; break; },
                _ = async {
                    match deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => break,
                peer = next_discovery_peer(discovery), if discovery.is_some() => {
                    if let Some(peer) = peer {
                        candidates.learn(peer, CandidateKind::Discovered);
                    }
                }
                joined = set.join_next_with_id() => {
                    match joined {
                        Some(Ok((id, PeerConnectAttempt::Connected(candidate, timing)))) => {
                            pending.remove(&id);
                            stats.record_connected(timing);
                            if resume.is_some_and(|cursor| {
                                !cursor.window_can_resume(&candidate.window)
                            }) {
                                candidates.explored(candidate.addr);
                                candidates.failed(candidate.addr, Instant::now());
                                drop(candidate);
                                continue;
                            }
                            connected.push(candidate);
                            deadline.get_or_insert_with(|| {
                                tokio::time::Instant::now() + UPSTREAM_SELECTION_GRACE
                            });
                        }
                        Some(Ok((id, PeerConnectAttempt::Failed(failure)))) => {
                            pending.remove(&id);
                            candidates.explored(failure.addr);
                            candidates.failed(failure.addr, Instant::now());
                            stats.record_failure(failure);
                        }
                        Some(Err(error)) => {
                            pending.remove(&error.id());
                            stats.record_task_failure();
                        }
                        None => break,
                    }
                }
            }
        }
        let initial_connects = if can_corroborate
            && !canceled
            && connected.len() == 1
            && !set.is_empty()
            && output.is_some_and(|tx| !tx.is_closed())
        {
            Some(InitialConnects {
                tasks: set,
                pending,
            })
        } else {
            // Join unused attempts before returning or starting another cohort.
            set.shutdown().await;
            None
        };
        if canceled {
            return (Vec::new(), None);
        }
        if connected.is_empty() {
            continue;
        }
        connected.sort_by(|a, b| {
            if prefer_window(&a.window, &b.window) {
                std::cmp::Ordering::Less
            } else if prefer_window(&b.window, &a.window) {
                std::cmp::Ordering::Greater
            } else {
                a.addr.cmp(&b.addr)
            }
        });
        connected.truncate(live_recovery.max_active_upstreams);
        if stats.has_observations() {
            crate::alog!("[ace] initial upstream selection: {}", stats.summary());
        }
        return (connected, initial_connects);
    }
    if stats.has_observations() {
        crate::alog!("[ace] no usable upstreams: {}", stats.summary());
    }
    (Vec::new(), None)
}
