use super::*;
mod activation_completion;
#[cfg(test)]
mod activation_tests;
mod admission;
#[cfg(test)]
mod choke_tests;
#[cfg(test)]
mod close_tests;
#[cfg(test)]
mod delivery_tests;
#[cfg(test)]
mod drain_tests;
#[cfg(test)]
mod inbound_tests;
#[cfg(test)]
mod ineligible_tests;
#[cfg(test)]
mod live_have_tests;
#[cfg(test)]
mod live_head_tests;
#[cfg(test)]
mod lost_tests;
mod messages;
#[cfg(test)]
mod output_bench;
#[cfg(test)]
mod output_schedules;
mod pieces;
mod probe;
#[cfg(test)]
mod progress_tests;
mod publication;
mod reciprocal;
#[cfg(test)]
mod referral_tests;
pub(in crate::live_session) mod refresh;
#[cfg(test)]
mod refresh_tests;
#[cfg(test)]
mod repeat_tests;
#[cfg(all(test, target_os = "linux"))]
mod scheduling_bench;
#[cfg(test)]
mod simulator;
#[cfg(test)]
mod test_harness;
use publication::PublicationOperation;

type OutputReservation = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = Result<mpsc::OwnedPermit<LiveOutput>, mpsc::error::SendError<()>>,
            > + Send,
    >,
>;

type ConnectCompletion =
    Option<Result<(SocketAddrV4, Option<PeerConnectFailure>, bool), tokio::task::JoinError>>;

enum PieceOutcome {
    Skip,
    Progress {
        activity: bool,
        output: bool,
        completed: bool,
    },
}

enum PeerEventOutcome {
    Continue { scan_requests: bool },
    End(FollowEnd),
}

enum WakeOutcome {
    Peer(PeerEvent),
    Continue,
    End(FollowEnd),
}

async fn next_refill(
    rx: &mut mpsc::Receiver<PoolRefill>,
    initial_connects: Option<&mut InitialConnects>,
    admit_refill: bool,
) -> PoolWake {
    if let Some(connects) = initial_connects.filter(|connects| !connects.tasks.is_empty()) {
        if admit_refill {
            tokio::select! {
                biased;
                Some(joined) = connects.tasks.join_next_with_id() => PoolWake::InitialConnect(joined),
                refill = rx.recv() => PoolWake::Refill(refill),
            }
        } else {
            match connects.tasks.join_next_with_id().await {
                Some(joined) => PoolWake::InitialConnect(joined),
                None => std::future::pending().await,
            }
        }
    } else {
        PoolWake::Refill(rx.recv().await)
    }
}

// Fields owning resources follow the original locals' reverse declaration order.
// In particular peers retire before connect tasks, channel endpoints, then stats.
pub(super) struct PoolActor<'a> {
    /// One pending send survives unrelated wakes. Only a ready poll takes the
    /// reservation for delivery. Dropping the actor cancels the outstanding wait.
    pub(super) output_reservation: Option<OutputReservation>,
    pub(super) activation: Option<activation::Activation>,
    pub(super) reciprocal: reciprocal::Reciprocal,
    /// Lagging-upstream replacement state (#601).
    pub(super) refresh: refresh::UpstreamRefresh,
    pub(super) publication: Option<PublicationOperation>,
    pub(super) closed_peer_events: BTreeMap<u64, (SocketAddrV4, usize)>,
    pub(super) observed_retry: Instant,
    pub(super) observed_capacity: (usize, usize),
    pub(super) refill_closed: bool,
    pub(super) next_peer_id: u64,
    pub(super) loss_count: usize,
    pub(super) peers: BTreeMap<u64, PeerRuntime>,
    // Drops after peer workers and before connection tasks and channel endpoints.
    pub(super) gossip: Option<pool_support::GossipJob>,
    pub(super) initial_connects: Option<InitialConnects>,
    /// Initial dials that finished while gossip or activation held the refill gate.
    /// The actor owns these transports until admission or teardown. They retain
    /// their order across retries without spawning additional connection tasks.
    pub(super) deferred_initial: Vec<PoolRefill>,
    pub(super) learned_pending: HashSet<SocketAddrV4>,
    pub(super) learned_connects:
        tokio::task::JoinSet<(SocketAddrV4, Option<PeerConnectFailure>, bool)>,
    /// Inbound adoption (#589): registration and the adopted peer, if any.
    pub(super) inbound: inbound::PoolInbound,
    pub(super) pex_tx: mpsc::Sender<PoolRefill>,
    pub(super) refill_rx: mpsc::Receiver<PoolRefill>,
    pub(super) event_rx: mpsc::Receiver<PeerEvent>,
    pub(super) event_tx: mpsc::Sender<PeerEvent>,
    pub(super) _stats_guard: LiveStatsGuard,
    pub(super) live_recovery: LiveRecoveryConfig,
    pub(super) info: &'a StreamInfo,
    pub(super) identity: &'a Identity,
    pub(super) chunks_per_piece: u16,
    pub(super) tx: &'a mpsc::Sender<LiveOutput>,
    pub(super) downloaded: &'a Arc<AtomicU64>,
    pub(super) uploaded: &'a Arc<AtomicU64>,
    pub(super) peers_served: &'a Arc<AtomicU32>,
    pub(super) seed: &'a SeedConfig,
    pub(super) store: &'a Arc<tokio::sync::Mutex<PieceStore>>,
    pub(super) candidates: &'a mut SessionCandidates,
    pub(super) peer_count: &'a Arc<AtomicU32>,
    pub(super) reachability: Option<&'a MonitorReceiver>,
    pub(super) discovery_run: &'a mut Option<DiscoveryRun>,
    pub(super) continuity: &'a mut Continuity,
}

impl PoolActor<'_> {
    pub(super) async fn run(mut self) -> FollowEnd {
        let result = catch_owned_panic(self.follow()).await;
        // Keep the probe's pacing through a rebuild; its socket and permit belong here.
        self.end_probe(Instant::now(), refresh::ProbeOutcome::Abandoned);
        self.continuity.refresh_backoff = self.refresh.backoff();
        // Cancel pending transport work before draining the admitted peers.
        // On an unwind the same cleanup runs before resuming the panic.
        self.activation.take();
        self.gossip.take();
        self.learned_connects.abort_all();
        self.stop_initial_connects().await;
        pool_support::shutdown_peer_pool(&mut self.peers, self.continuity).await;
        while self.learned_connects.join_next().await.is_some() {}
        match result {
            Ok(end) => end,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    async fn follow(&mut self) -> FollowEnd {
        let end = self.run_inner().await;
        if matches!(end, FollowEnd::PeerLost(_)) {
            // Dials still under way end with this pool, such as those to the peers that a full
            // one named a moment before it turned us away (#963).
            self.candidates
                .release_dropped_dials(&self.learned_pending, Instant::now());
        }
        end
    }

    async fn run_inner(&mut self) -> FollowEnd {
        #[cfg(test)]
        if worker_ownership::lifetime_probe::PANIC_POOL
            .try_with(|_| ())
            .is_ok()
        {
            panic!("synthetic admitted pool failure");
        }
        #[cfg(test)]
        let _ = ACTIVATION_PROBE.try_with(|probe| {
            if let Some(candidate) = probe.candidate.borrow_mut().take() {
                self.learned_pending.insert(candidate.addr);
                self.pex_tx
                    .try_send(PoolRefill::ReservedDiscovered(candidate, Instant::now()))
                    .unwrap();
            }
        });
        self.maybe_refill(false);
        // Start progress/retry clocks after initial refill, as in the adapter before extraction.
        if !self.continuity.has_delivery_work() {
            self.continuity.last_progress = self.continuity.output_clock.now(Instant::now());
            self.continuity.first_output = if self.continuity.emitted > 0 {
                FirstOutput::Done
            } else {
                FirstOutput::AwaitCorroboration
            };
        }
        self.continuity.output_budget(Instant::now());
        self.observed_capacity = (self.peers.len(), self.learned_pending.len());
        self.observed_retry = Instant::now();
        let mut scan_requests = true;
        let mut last_request_scan = Instant::now();
        loop {
            #[cfg(test)]
            output_schedules::turn();
            let worker_cleanup_completed = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(self.continuity.workers.poll_retired(cx).is_ready())
            })
            .await;
            if self.tx.is_closed() {
                return FollowEnd::ConsumerGone;
            }
            #[cfg(test)]
            {
                self.reciprocal.turn += 1;
            }
            self.cancel_probe_for_vacancy();
            let completed =
                std::future::poll_fn(|cx| std::task::Poll::Ready(self.poll_activation(cx))).await;
            let activation_completed = completed.is_some();
            if let Some(result) = completed {
                self.finish_activation(result).await;
            }
            self.start_reciprocal();
            let reciprocal_ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(match reciprocal::poll_job(&mut self.reciprocal, cx) {
                    std::task::Poll::Ready(result) => Some(result),
                    std::task::Poll::Pending => None,
                })
            })
            .await;
            let reciprocal_completed = reciprocal_ready.is_some();
            if let Some((id, reply)) = reciprocal_ready {
                #[cfg(test)]
                self.reciprocal.observe(1);
                self.finish_reciprocal(id, reply).await;
            }
            self.start_publication();
            let ready =
                std::future::poll_fn(|cx| std::task::Poll::Ready(self.poll_publication(cx))).await;
            if ready {
                self.start_publication();
            }
            self.start_output();
            let output_ready = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(poll_output(&mut self.output_reservation, cx))
            })
            .await;
            let output_completed = output_ready.is_some();
            if let Some(result) = output_ready {
                if let Some(end) = self.finish_output(result) {
                    return end;
                }
                tokio::task::yield_now().await;
            }
            let mut released_failed_slot = false;
            while let Some(Ok(result)) = self.learned_connects.try_join_next() {
                released_failed_slot |=
                    finish_candidate_connect(result, &mut self.learned_pending, self.candidates);
            }
            let capacity_released = self.peers.len() < self.observed_capacity.0
                || self.learned_pending.len() < self.observed_capacity.1;
            if released_failed_slot || capacity_released {
                self.maybe_refill(false);
            }
            self.observed_capacity = (self.peers.len(), self.learned_pending.len());
            self.collect_finished_initial_dials().await;
            self.admit_deferred_initial().await;
            let now = Instant::now();
            let _stats_work = self
                .continuity
                .advance_stats(self.seed.metrics.is_some(), self.info.metadata.bitrate);
            #[cfg(test)]
            output_schedules::stats(_stats_work);
            publish_live_stats(self.continuity, self.seed.metrics.as_ref(), self.info);
            if self
                .continuity
                .startup_deadline
                .is_some_and(|deadline| now >= deadline)
            {
                self.continuity.startup_deadline = None;
                self.continuity.output_budget(Instant::now());
                self.continuity.last_progress = self.continuity.output_clock.now(now);
                crate::alog!(
                    "[ace] live start: corroboration deadline reached; using best known window without freshness proof"
                );
                let lost =
                    advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece)
                        .await;
                record_pool_losses(self.candidates, &mut self.loss_count, lost);
                // Pieces prefetched during the decision are ready now; start output
                // here rather than waiting a request-check interval for a peer event.
                self.start_output();
            }
            // Re-evaluate the budget after startup scheduling.
            let now = Instant::now();
            let budget = self.continuity.output_budget(now);
            if budget == OutputBudget::Expired {
                let stalled = self.peers.values().map(|p| p.addr).collect::<Vec<_>>();
                crate::alog!(
                    "[ace] upstream pool stale — no live progress for {:?}; reconnecting {} peer(s)",
                    self.live_recovery.stale_upstream_timeout(),
                    stalled.len()
                );
                pool_support::shutdown_current_workers(&mut self.peers, self.continuity).await;
                self.continuity.recovery_event(RecoveryEvent::StaleTeardown);
                return FollowEnd::PoolStale {
                    stalled,
                    lost: self.loss_count,
                };
            }
            // Begin or advance a bounded probe while retaining the lagging upstream.
            self.replace_lagging_upstream(now);
            // Self-heal a single stuck piece well before the whole-pool stale timeout: re-request
            // pieces outstanding past the request timeout (to a faster peer where possible) and
            // skip a piece evicted from every upstream window.
            let newly_lost = retransmit_stalled_requests(
                &mut self.peers,
                self.continuity,
                self.chunks_per_piece,
                now,
            )
            .await;
            record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
            // Workers can drain command slots without an incoming event or a
            // retransmit change. Reconsider deferred requests on scheduling changes
            // or timed sweeps, skipping redundant scans after ordinary non-completing chunks.
            if scan_requests
                || activation_completed
                || ready
                || output_completed
                || released_failed_slot
                || capacity_released
                || now.duration_since(last_request_scan)
                    >= self.live_recovery.request_check_interval()
            {
                let newly_lost =
                    advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece)
                        .await;
                record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
                last_request_scan = now;
            }
            scan_requests = true;
            self.release_departed_inbound();
            self.retire_lone_inbound();
            if self.initial_connects.is_some() && self.continuity.startup_deadline.is_none() {
                self.stop_initial_connects().await;
                self.maybe_refill(false);
            }
            if self.peers.is_empty() && !self.has_work_without_peers() {
                return FollowEnd::PeerLost(self.loss_count);
            }
            self.peer_count
                .store(self.peers.len() as u32, Ordering::Relaxed);
            if let Some(registration) = &self.inbound.registration {
                registration.publish(self.continuity.resume_floor(), self.inbound_room());
            }

            // Wake at least every configured request-check interval for credit
            // admission and retransmit checks, even while no peer sends anything.
            let mut wait = self.live_recovery.request_check_interval();
            if self.peers.len() > 1 {
                wait = wait.min(self.continuity.cursor_hedge_wait(now).unwrap_or(wait));
            }
            if let OutputBudget::Remaining(remaining) = budget {
                wait = wait.min(remaining);
            }
            if let Some(deadline) = self.continuity.startup_deadline {
                wait = wait.min(deadline.saturating_duration_since(now));
            }
            if let Some(probe) = &self.refresh.probe {
                wait = wait.min(probe.deadline.saturating_duration_since(now));
            }
            let retry_deadline = if (self.peers.len() < self.live_recovery.max_active_upstreams
                || self.continuity.startup_deadline.is_some())
                && self.learned_pending.len()
                    + usize::from(self.gossip.is_some())
                    + usize::from(self.activation.is_some())
                    < self.live_recovery.max_parallel_connect
                && self.learned_connects.len() < self.live_recovery.max_parallel_connect
            {
                let active = self
                    .peers
                    .values()
                    .map(|peer| peer.addr)
                    .chain(self.activation.as_ref().map(|job| job.addr))
                    .collect();
                self.candidates.retry_deadline_after(
                    self.observed_retry,
                    &active,
                    &self.learned_pending,
                )
            } else {
                None
            };
            if self.tx.is_closed() {
                return FollowEnd::ConsumerGone;
            }
            let probing_dial = self
                .refresh
                .probe
                .as_ref()
                .is_some_and(|probe| probe.dial.is_some());
            let pending_event = poll_closed_peer_event(
                &self.peers,
                &mut self.event_rx,
                &mut self.closed_peer_events,
            );
            let event_was_polled = pending_event.is_some();
            let admit_refill = self.can_receive_refill();
            let poll_held_initial = !admit_refill
                && (self.gossip.is_some() || self.activation.is_some())
                && self
                    .initial_connects
                    .as_ref()
                    .is_some_and(|connects| !connects.tasks.is_empty());
            let event = match pending_event {
            Some(event) => PoolWake::Peer(Some(event)),
            None if reciprocal_completed => PoolWake::Reciprocal(None),
            None if ready => PoolWake::Publication(None),
            None if output_completed => PoolWake::Stats,
            None => match tokio::time::timeout(wait, async {
                tokio::select! {
                    result = std::future::poll_fn(|cx| poll_output(&mut self.output_reservation, cx).map_or(std::task::Poll::Pending, std::task::Poll::Ready)), if !output_completed && self.output_reservation.is_some() => PoolWake::Output(result),
                    _ = tokio::task::yield_now(), if self.continuity.stats_pending(self.seed.metrics.is_some()) => PoolWake::Stats,
                    result = std::future::poll_fn(|cx| {
                        let result = reciprocal::poll_job(&mut self.reciprocal, cx);
                        #[cfg(test)]
                        if result.is_pending() && self.reciprocal.job.is_some() { self.reciprocal.observe(3); }
                        result
                    }), if !reciprocal_completed => PoolWake::Reciprocal(Some(result)),
                    result = std::future::poll_fn(|cx| self.activation.as_mut().expect("enabled activation").write.as_mut().poll(cx)), if self.activation.is_some() => PoolWake::Activation(result),
                    _ = self.tx.closed() => PoolWake::ConsumerGone,
                    event = std::future::poll_fn(|cx| {
                        if !worker_cleanup_completed && self.continuity.workers.poll_retired(cx).is_ready() {
                            return std::task::Poll::Ready(PoolWake::WorkerCleanup);
                        }
                        let before = self.publication.as_ref().map(publication::PublicationOperation::piece);
                        if publication::poll_operation(&mut self.publication, self.continuity, self.store, cx) {
                            return std::task::Poll::Ready(PoolWake::Publication(publication::stored_piece(before, &self.publication, self.continuity)));
                        }
                        std::task::Poll::Pending
                    }), if self.publication.is_some() || (!worker_cleanup_completed && self.continuity.workers.has_retired()) => event,
                    learned = async { self.gossip.as_mut().expect("enabled gossip").await }, if self.gossip.is_some() => PoolWake::Gossip(learned),
                    event = self.event_rx.recv(), if !self.peers.is_empty() => PoolWake::Peer(event),
                    result = async {
                        self.refresh.probe.as_mut().and_then(|probe| probe.dial.as_mut())
                            .expect("enabled probe dial").future.as_mut().await
                    }, if probing_dial => PoolWake::ProbeCompletion(result),
                    result=self.learned_connects.join_next(), if !self.learned_connects.is_empty()=>PoolWake::ConnectCompletion(result),
                    _ = async {
                        tokio::time::sleep_until(retry_deadline.expect("enabled retry deadline")).await;
                    }, if retry_deadline.is_some() => PoolWake::CandidateRetry,
                    peer=next_discovery_peer(self.discovery_run), if self.discovery_run.is_some()=>PoolWake::Discovery(peer),
                    refill = next_refill(&mut self.refill_rx, self.initial_connects.as_mut(), admit_refill), if admit_refill || poll_held_initial => refill,
                }
            })
            .await
            {
                Ok(event) => event,
                Err(_) => continue, // sweep tick: re-check stale budget and retransmit
            },
        };
            if !event_was_polled && matches!(&event, PoolWake::Peer(Some(_))) {
                for (_, remaining) in self.closed_peer_events.values_mut() {
                    *remaining = remaining.saturating_sub(1);
                }
            }

            let event = match self.on_wake(event).await {
                WakeOutcome::Peer(event) => event,
                WakeOutcome::Continue => continue,
                WakeOutcome::End(end) => return end,
            };

            match self.on_peer_event(event).await {
                PeerEventOutcome::Continue {
                    scan_requests: scan,
                } => {
                    scan_requests = scan;
                }
                PeerEventOutcome::End(end) => return end,
            }
        }
    }

    fn has_work_without_peers(&self) -> bool {
        self.continuity.has_delivery_work()
            || self.activation.is_some()
            || !self.deferred_initial.is_empty()
            || self
                .initial_connects
                .as_ref()
                .is_some_and(|connects| !connects.tasks.is_empty())
    }

    async fn on_wake(&mut self, event: PoolWake) -> WakeOutcome {
        match event {
            PoolWake::Output(result) => {
                if let Some(end) = self.finish_output(result) {
                    return WakeOutcome::End(end);
                }
                tokio::task::yield_now().await;
                WakeOutcome::Continue
            }
            PoolWake::Activation(result) => {
                self.finish_activation(result).await;
                WakeOutcome::Continue
            }
            PoolWake::Reciprocal(result) => {
                if let Some((id, reply)) = result {
                    #[cfg(test)]
                    self.reciprocal.observe(2);
                    self.finish_reciprocal(id, reply).await;
                }
                WakeOutcome::Continue
            }
            PoolWake::Gossip(learned) => {
                self.gossip = None;
                self.candidates.learn_gossip(learned);
                self.admit_deferred_initial().await;
                self.maybe_refill(true);
                WakeOutcome::Continue
            }
            PoolWake::Stats | PoolWake::WorkerCleanup => WakeOutcome::Continue,
            PoolWake::Publication(stored) => {
                if let Some(piece) = stored {
                    #[cfg(test)]
                    self.reciprocal
                        .record_announce(reciprocal::AnnouncePath::Select);
                    self.announce_live_have(piece);
                }
                self.start_publication();
                WakeOutcome::Continue
            }
            PoolWake::ConsumerGone => WakeOutcome::End(FollowEnd::ConsumerGone),
            PoolWake::CandidateRetry => self.on_candidate_retry(),
            PoolWake::ConnectCompletion(result) => self.on_connect_completion(result),
            PoolWake::InitialConnect(result) => self.on_initial_connect(result).await,
            PoolWake::ProbeCompletion(result) => {
                self.finish_probe_dial(result);
                WakeOutcome::Continue
            }
            PoolWake::Discovery(peer) => self.on_discovery(peer),
            PoolWake::Peer(Some(event)) if event.is_current(&self.peers) => {
                WakeOutcome::Peer(event)
            }
            PoolWake::Peer(Some(_)) => WakeOutcome::Continue,
            PoolWake::Peer(None) => {
                pool_support::shutdown_current_workers(&mut self.peers, self.continuity).await;
                if self.has_work_without_peers() {
                    WakeOutcome::Continue
                } else {
                    WakeOutcome::End(FollowEnd::PeerLost(self.loss_count))
                }
            }
            PoolWake::Refill(Some(upstream)) => self.on_refill(upstream).await,
            PoolWake::Refill(None) => {
                self.refill_closed = true;
                WakeOutcome::Continue
            }
        }
    }

    /// Update one pool peer's statistics (#700), if it is still in the pool.
    pub(super) fn peer_stat(&self, peer_id: u64, update: impl FnOnce(&PeerStats)) {
        if let Some(peer) = self.peers.get(&peer_id) {
            update(peer.stats.stats());
        }
    }

    fn start_output(&mut self) {
        if self.output_reservation.is_none() {
            self.continuity.settle_prefetch_floor();
        }
        if self.output_reservation.is_none() && self.continuity.output_demand() {
            self.continuity.output_ceiling.get_or_insert_with(|| {
                self.continuity
                    .reasm
                    .next_needed()
                    .saturating_add(self.live_recovery.max_reasm_pieces_ahead)
            });
            self.continuity.output_clock.begin(Instant::now());
            self.output_reservation = Some(Box::pin(self.tx.clone().reserve_owned()));
        }
    }

    fn finish_output(
        &mut self,
        result: Result<mpsc::OwnedPermit<LiveOutput>, mpsc::error::SendError<()>>,
    ) -> Option<FollowEnd> {
        finish_output_step(
            OutputContext {
                continuity: self.continuity,
                candidates: self.candidates,
                peers: &mut self.peers,
                info: self.info,
                seed: self.seed,
                downloaded: self.downloaded,
                tx: self.tx,
                adopted_inbound: self.inbound.last_addr,
            },
            result,
        )
    }
}

fn poll_output(
    reservation: &mut Option<OutputReservation>,
    cx: &mut std::task::Context<'_>,
) -> Option<Result<mpsc::OwnedPermit<LiveOutput>, mpsc::error::SendError<()>>> {
    let future = reservation.as_mut()?;
    match future.as_mut().poll(cx) {
        std::task::Poll::Pending => {
            #[cfg(test)]
            output_schedules::pending();
            #[cfg(test)]
            let _ = crate::live_session::tests::output_progress::OUTPUT_SEND_PENDING
                .try_with(|seen| seen.notify_one());
            None
        }
        std::task::Poll::Ready(result) => {
            *reservation = None;
            Some(result)
        }
    }
}

struct OutputContext<'a> {
    continuity: &'a mut Continuity,
    candidates: &'a mut SessionCandidates,
    peers: &'a mut BTreeMap<u64, PeerRuntime>,
    info: &'a StreamInfo,
    seed: &'a SeedConfig,
    downloaded: &'a Arc<AtomicU64>,
    tx: &'a mpsc::Sender<LiveOutput>,
    /// The latest adopted inbound peer's ephemeral address, kept out of the warm-peer cache.
    adopted_inbound: Option<SocketAddrV4>,
}

fn finish_output_step(
    context: OutputContext<'_>,
    result: Result<mpsc::OwnedPermit<LiveOutput>, mpsc::error::SendError<()>>,
) -> Option<FollowEnd> {
    let OutputContext {
        continuity,
        candidates,
        peers,
        info,
        seed,
        downloaded,
        tx,
        adopted_inbound,
    } = context;
    let Ok(permit) = result else {
        return Some(FollowEnd::ConsumerGone);
    };
    if tx.is_closed() {
        return Some(FollowEnd::ConsumerGone);
    }
    if continuity.pending_output.is_empty() {
        if !continuity.output_demand() {
            continuity.output_ceiling = None;
            continuity.output_clock.end(Instant::now());
            return None;
        }
        let piece = continuity.reasm.take_ready_piece()?;
        // Another upstream may have completed this piece while a retry is still queued.
        // Stop obsolete chunk requests for everything now behind the cursor.
        continuity
            .request_floor
            .fetch_max(continuity.reasm.next_needed(), Ordering::Relaxed);
        #[cfg(test)]
        output_schedules::prepare();
        continuity.publication.remove(&piece.index);
        let credit = continuity
            .piece_producers
            .remove(&piece.index)
            .flatten()
            .map(|producer| {
                Arc::new(OutputCredit {
                    producer,
                    kind: candidates.kind(producer),
                    inbound: adopted_inbound == Some(producer),
                    credited: std::sync::atomic::AtomicBool::new(false),
                })
            });
        continuity.invalidate_stats();
        if let Some(metrics) = &seed.metrics {
            metrics.received_bytes(piece.bytes.len() as u64);
        }
        #[cfg(test)]
        let preparation_start = Instant::now();
        let segments = continuity.resync_output_credited(&piece.bytes, credit);
        #[cfg(test)]
        output_schedules::prepared_in(preparation_start.elapsed());
        continuity.pending_output.extend(segments);
        continuity.output_piece = Some(piece.index);
        #[cfg(test)]
        output_schedules::retained(continuity);
        if continuity.pending_output.is_empty() {
            // Nothing of this piece is left to send.
            continuity.note_output_sent();
            if continuity.repeats.as_ref().is_some_and(|r| r.skipping()) {
                // The upstreams delivered; the emitter only sent again what already played.
                let now = continuity.output_clock.now(Instant::now());
                continuity.last_progress = now;
                continuity.next_needed_since = now;
            }
            continuity.output_ceiling = None;
            continuity.output_clock.end(Instant::now());
            return None;
        }
    }
    if let Some(output) = continuity.pending_output.pop_front() {
        let len = output.bytes.len() as u64;
        drop(permit.send(output));
        continuity.note_output_sent();
        #[cfg(test)]
        output_schedules::enqueue();
        for credit in continuity.pending_credit.pop_front().unwrap_or_default() {
            if !credit.credited.swap(true, Ordering::Relaxed) {
                candidates.productive(credit.producer);
                for peer in peers
                    .values_mut()
                    .filter(|peer| peer.addr == credit.producer)
                {
                    peer.produced_output = true;
                }
                if info.sig_len > 0
                    && !credit.inbound
                    && acestream_wire::live_auth::signature_len_from_pubkey_der(&info.source_pubkey)
                        == Some(info.sig_len)
                {
                    seed.warm_peers
                        .record_productive(info.infohash, credit.producer, credit.kind);
                }
            }
        }
        if !continuity.authenticated_logged
            && info.sig_len > 0
            && acestream_wire::live_auth::signature_len_from_pubkey_der(&info.source_pubkey)
                == Some(info.sig_len)
        {
            continuity.authenticated_logged = true;
            crate::alog!("[ace] discovery stage=authenticated-contiguous");
        }
        if continuity.emitted == 0 {
            crate::alog!("[ace] discovery stage=first-source-output");
        }
        continuity.first_output = FirstOutput::Done;
        continuity.emitted += len;
        if continuity.emitted >= continuity.next_log {
            crate::alog!(
                "[ace] served {} MiB (head={}, next piece needed={})",
                continuity.emitted >> 20,
                continuity.head,
                continuity.reasm.next_needed()
            );
            continuity.next_log = continuity.emitted + (4 << 20);
        }
        downloaded.fetch_add(len, Ordering::Relaxed);
        continuity.last_progress = continuity.output_clock.now(Instant::now());
        continuity.next_needed_since = continuity.output_clock.now(Instant::now());
    }
    if continuity.pending_output.is_empty() && continuity.reasm.ready_chunks().next().is_none() {
        continuity.output_ceiling = None;
        continuity.output_clock.end(Instant::now());
    }
    None
}

/// Drain only already accepted work, before discovery or any resume mutation.
pub(in crate::live_session) async fn drain_retained(
    c: &mut Continuity,
    candidates: &mut SessionCandidates,
    info: &StreamInfo,
    seed: &SeedConfig,
    store: &Arc<tokio::sync::Mutex<PieceStore>>,
    downloaded: &Arc<AtomicU64>,
    tx: &mpsc::Sender<LiveOutput>,
) -> bool {
    let mut reservation = None;
    let mut publication = None;
    let mut peers = BTreeMap::new();
    while c.has_delivery_work() {
        if tx.is_closed() {
            return false;
        }
        if c.startup_deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            c.startup_deadline = None;
        }
        c.output_budget(Instant::now());
        c.advance_stats(seed.metrics.is_some(), info.metadata.bitrate);
        publish_live_stats(c, seed.metrics.as_ref(), info);
        if reservation.is_none() {
            c.settle_prefetch_floor();
            if !c.has_delivery_work() {
                break;
            }
        }
        publication::start_operation(&mut publication, c, store);
        if reservation.is_none() && c.output_demand() {
            c.output_ceiling.get_or_insert(
                c.reasm
                    .next_needed()
                    .saturating_add(c.live_recovery.max_reasm_pieces_ahead),
            );
            c.output_clock.begin(Instant::now());
            reservation = Some(Box::pin(tx.clone().reserve_owned()) as OutputReservation);
        }
        let corroboration = c.startup_deadline;
        let stats_pending = c.stats_pending(seed.metrics.is_some());
        tokio::select! {
            _ = tx.closed() => return false,
            _ = tokio::task::yield_now(), if stats_pending => {},
            _ = async {
                if let Some(deadline) = corroboration {
                    tokio::time::sleep(deadline.saturating_duration_since(Instant::now())).await;
                } else { std::future::pending::<()>().await; }
            } => {},
            result = std::future::poll_fn(|cx| {
                if publication::poll_operation(&mut publication, c, store, cx) {
                    return std::task::Poll::Ready(None);
                }
                match poll_output(&mut reservation, cx) {
                    Some(result) => std::task::Poll::Ready(Some(result)),
                    None => std::task::Poll::Pending,
                }
            }) => {
                if let Some(result) = result {
                    if finish_output_step(OutputContext { continuity: c, candidates, peers: &mut peers, info, seed, downloaded, tx, adopted_inbound: None }, result).is_some() { return false; }
                }
            }
        }
        tokio::task::yield_now().await;
    }
    // The last send above ran after this turn's publication: publish the final delivery
    // cursor now, since the reconnect wait that follows publishes nothing.
    publish_live_stats(c, seed.metrics.as_ref(), info);
    true
}
