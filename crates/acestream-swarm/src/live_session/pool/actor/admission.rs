//! Initial dials, candidate refill and inbound handback before activation.

use super::*;

/// Drop a refill the pool does not take. A declined inbound peer goes back to the listener
/// task, which serves it with the seeder (#589); any other transport just closes.
fn decline(inbound: Option<inbound::InboundReturn>, upstream: ConnectedUpstream) -> WakeOutcome {
    if let Some(back) = inbound {
        back.decline(upstream);
    }
    WakeOutcome::Continue
}

impl PoolActor<'_> {
    /// Take initial dials that have already finished. Callers observe them before the
    /// startup deadline is cleared, so a dial that connected during the window is not
    /// dropped when the set is shut down.
    pub(super) async fn collect_finished_initial_dials(&mut self) {
        loop {
            let joined = self
                .initial_connects
                .as_mut()
                .and_then(|connects| connects.tasks.try_join_next_with_id());
            let Some(joined) = joined else {
                break;
            };
            self.on_initial_connect(joined).await;
        }
    }

    pub(super) async fn admit_deferred_initial(&mut self) {
        let pending = std::mem::take(&mut self.deferred_initial);
        let mut waiting = Vec::new();
        for refill in pending {
            if self.activation.is_some() || self.gossip.is_some() {
                waiting.push(refill);
                continue;
            }
            self.on_refill(refill).await;
        }
        if !waiting.is_empty() {
            waiting.append(&mut self.deferred_initial);
            self.deferred_initial = waiting;
        }
    }

    pub(super) async fn stop_initial_connects(&mut self) {
        if let Some(mut connects) = self.initial_connects.take() {
            connects.tasks.shutdown().await;
            for (addr, _) in connects.pending.into_values() {
                self.learned_pending.remove(&addr);
            }
        }
    }

    /// The adopted inbound peer's id, while it is still an active upstream.
    pub(super) fn adopted_inbound(&self) -> Option<u64> {
        self.inbound
            .adopted
            .map(|(id, _)| id)
            .filter(|id| self.peers.contains_key(id))
    }

    /// Whether this pool takes an inbound peer now (#589). Only after output exists: before
    /// the first byte a fresher window moves the head and counts as start corroboration
    /// (#170, #521), which an unsolicited peer must never do. Then only while no inbound peer
    /// is adopted, nothing is being activated, and a slot is free, so an inbound peer never
    /// displaces an upstream we dialled.
    pub(super) fn inbound_room(&self) -> bool {
        self.continuity.emitted > 0
            && self.continuity.startup_deadline.is_none()
            && self.activation.is_none()
            && self.adopted_inbound().is_none()
            && self.peers.len() < self.live_recovery.max_active_upstreams
    }

    /// Start the cooldown of an adopted inbound peer the pool dropped (stale, lost or
    /// replaced) since the last turn.
    pub(super) fn release_departed_inbound(&mut self) {
        if self.inbound.adopted.is_some() && self.adopted_inbound().is_none() {
            self.inbound.release();
        }
    }

    /// An adopted inbound peer never keeps a pool going on its own: alone it is the only
    /// evidence of the live edge, which a peer that chose to dial us must not be. Close it,
    /// so the pool reconnects through discovery as it would with no peers.
    pub(super) fn retire_lone_inbound(&mut self) {
        let Some(id) = self.adopted_inbound() else {
            return;
        };
        if self.peers.len() > 1 {
            return;
        }
        if let Some(addr) = drop_peer_runtime(id, &mut self.peers, self.continuity) {
            crate::alog!(
                "[ace] {}: adopted inbound peer is the last upstream; closing it",
                self.seed.peer_policy.log_endpoint(addr)
            );
        }
        self.inbound.release();
    }

    // Retry wakes and rejected/stale refill receipts deliberately bypass active capacity.
    pub(super) fn maybe_refill(&mut self, exceptional: bool) {
        if self.peers.len() < self.live_recovery.max_active_upstreams
            || self.continuity.startup_deadline.is_some()
            || (exceptional && self.refresh.probe.is_none())
        {
            spawn_candidate_connects(self.connect_inputs());
        }
    }

    pub(super) fn connect_inputs(&mut self) -> CandidateConnectInputs<'_> {
        CandidateConnectInputs {
            held: self.activation.as_ref().map(|job| job.addr),
            candidates: self.candidates,
            peers: &self.peers,
            infohash: self.info.infohash,
            // A held gossip or activation socket still consumes a transport slot.
            max_parallel: self.live_recovery.max_parallel_connect.saturating_sub(
                usize::from(self.gossip.is_some()) + usize::from(self.activation.is_some()),
            ),
            tx: &self.pex_tx,
            tasks: &mut self.learned_connects,
            pending: &mut self.learned_pending,
            include_discovered: true,
        }
    }

    pub(super) fn on_candidate_retry(&mut self) -> WakeOutcome {
        self.observed_retry = Instant::now();
        self.maybe_refill(true);
        WakeOutcome::Continue
    }

    pub(super) fn on_connect_completion(&mut self, result: ConnectCompletion) -> WakeOutcome {
        if let Some(Ok(result)) = result {
            if finish_candidate_connect(result, &mut self.learned_pending, self.candidates) {
                self.maybe_refill(false);
            }
        }
        WakeOutcome::Continue
    }

    pub(super) async fn on_initial_connect(
        &mut self,
        result: InitialConnectCompletion,
    ) -> WakeOutcome {
        let id = match &result {
            Ok((id, _)) => *id,
            Err(error) => error.id(),
        };
        let (addr, retry_at) = self
            .initial_connects
            .as_mut()
            .and_then(|connects| connects.pending.remove(&id))
            .expect("each initial dial owns a reserved refill slot");
        let failure = match result {
            Ok((_, PeerConnectAttempt::Connected(upstream, _))) => {
                let now = Instant::now();
                // The deadline is cleared only after finished dials have been collected.
                // A dial that connected during the window stays eligible on that turn.
                if self.continuity.startup_deadline.is_none() {
                    self.learned_pending.remove(&addr);
                    return WakeOutcome::Continue;
                }
                self.candidates.attempting(addr, retry_at);
                let refill = if self.candidates.kind(addr) == CandidateKind::Discovered {
                    PoolRefill::ReservedDiscovered(upstream, now)
                } else {
                    PoolRefill::Learned(upstream, now)
                };
                if self.activation.is_some() || self.gossip.is_some() {
                    self.deferred_initial.push(refill);
                    return WakeOutcome::Continue;
                }
                return self.on_refill(refill).await;
            }
            Ok((_, PeerConnectAttempt::Failed(failure))) => Some(failure),
            Err(_) => None,
        };
        finish_candidate_connect(
            (addr, failure, false),
            &mut self.learned_pending,
            self.candidates,
        );
        self.maybe_refill(false);
        WakeOutcome::Continue
    }

    pub(super) fn on_discovery(&mut self, peer: Option<SocketAddrV4>) -> WakeOutcome {
        if let Some(peer) = peer {
            self.candidates.learn(peer, CandidateKind::Discovered);
        }
        self.maybe_refill(false);
        WakeOutcome::Continue
    }

    pub(super) async fn on_refill(&mut self, upstream: PoolRefill) -> WakeOutcome {
        let received_at = match &upstream {
            PoolRefill::ReservedDiscovered(_, at) | PoolRefill::Learned(_, at) => Some(*at),
            PoolRefill::Inbound(_) => None,
        };
        let Some((upstream, inbound)) =
            receive_pool_refill(upstream, &mut self.learned_pending, self.candidates)
        else {
            // An offer the listener already took back used no refill opportunity of ours.
            if received_at.is_some() {
                self.maybe_refill(true);
            }
            return WakeOutcome::Continue;
        };
        if self.refresh.probe.is_some()
            && self.peers.len() >= self.live_recovery.max_active_upstreams
        {
            if let Some(received_at) = received_at {
                self.on_probe_receipt(upstream, received_at, false);
                return WakeOutcome::Continue;
            }
            return decline(inbound, upstream);
        }
        // An inbound peer's source port is ephemeral: never learn it as a dial candidate.
        if inbound.is_none() {
            self.candidates
                .learn(upstream.addr, CandidateKind::Discovered);
        } else if !self.candidates.policy().permits(upstream.addr)
            || !self.inbound_room()
            || self
                .inbound
                .registration
                .as_ref()
                .is_some_and(|registration| registration.cooling(*upstream.addr.ip()))
            // One host, one pool connection: a second socket from a peer's address could
            // otherwise add a vote for its own claimed edge (#560).
            || self
                .peers
                .values()
                .any(|p| p.addr.ip() == upstream.addr.ip())
        {
            // The listener's hint was stale; nothing has been written to the peer yet.
            return decline(inbound, upstream);
        }
        if self.peers.values().any(|p| p.addr == upstream.addr) {
            return decline(inbound, upstream);
        }
        if !self.continuity.window_can_resume(&upstream.window) {
            if inbound.is_some() {
                // The floor moved after the listener checked it. The peer dialled us to
                // download, so the seeder serves it rather than the connection closing (#571).
                crate::alog!(
                    "[ace] {}: inbound window max={} now below pool floor {}; returning to seeder",
                    self.seed.peer_policy.log_endpoint(upstream.addr),
                    upstream.window.max_piece,
                    self.continuity.resume_floor()
                );
                return decline(inbound, upstream);
            }
            crate::alog!(
                "[ace] {}: background refill stale window min={} max={} cannot cover next needed piece {}; dropping",
                self.seed.peer_policy.log_endpoint(upstream.addr),
                upstream.window.min_piece,
                upstream.window.max_piece,
                self.continuity.reasm.next_needed()
            );
            self.candidates.explored(upstream.addr);
            self.candidates.failed(upstream.addr, Instant::now());
            let now = Instant::now();
            let output_remaining = match self.continuity.output_budget(now) {
                OutputBudget::Remaining(remaining) => Some(remaining),
                OutputBudget::Expired => Some(Duration::ZERO),
                OutputBudget::Suspended => None,
            };
            let gossip_budget = self
                .continuity
                .startup_deadline
                .map(|deadline| deadline.saturating_duration_since(now))
                .or(output_remaining)
                .unwrap_or(STALE_GOSSIP_BUDGET)
                .min(STALE_GOSSIP_BUDGET);
            debug_assert!(self.gossip.is_none());
            self.gossip = Some(pool_support::stale_gossip_job_with_policy(
                upstream,
                self.identity,
                tokio::time::Instant::now() + gossip_budget,
                self.candidates.policy(),
            ));
            return WakeOutcome::Continue;
        }
        let active = self.peers.values().map(|peer| peer.addr).collect();
        if self
            .candidates
            .exploration_cohort(Instant::now(), &active, &self.learned_pending)
            .is_some_and(|cohort| self.candidates.explorations(upstream.addr) > cohort)
        {
            // Preserve the opportunity of a less-explored peer still connecting
            // or queued. Dropping this older transport consumes no new opportunity.
            return decline(inbound, upstream);
        }
        // Only a peer we dialled is independent evidence of the live edge.
        let corroborates = inbound.is_none()
            && self.continuity.startup_deadline.is_some()
            && upstream.window.max_piece.max(0) as u64 >= self.continuity.request_head();
        if corroborates
            && self.peers.len() >= self.live_recovery.max_active_upstreams
            && upstream.window.max_piece.max(0) as u64 == self.continuity.request_head()
        {
            // Independent matching evidence is enough to start. Keep the sole
            // healthy provisional transport rather than churn it for capacity.
            self.continuity.startup_deadline = None;
            self.continuity.output_budget(Instant::now());
            self.continuity.last_progress = self.continuity.output_clock.now(Instant::now());
            crate::alog!(
                "[ace] live start: matching independent window confirmed; retaining current upstream"
            );
            let lost =
                advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece)
                    .await;
            record_pool_losses(self.candidates, &mut self.loss_count, lost);
            return WakeOutcome::Continue;
        }
        let replacement = if self.peers.len() >= self.live_recovery.max_active_upstreams {
            if !corroborates {
                return decline(inbound, upstream);
            }
            self.peers
                .iter()
                .min_by_key(|(_, peer)| peer.max_piece)
                .map(|(&id, _)| id)
        } else {
            None
        };
        if inbound.is_none() {
            self.candidates
                .learn(upstream.addr, CandidateKind::Discovered);
        }
        let peer_id = self.next_peer_id;
        self.next_peer_id += 1;
        // Once output exists, the claim joins the trusted head only after admission,
        // alongside the other peers' edges (#560). An inbound claim never moves anything
        // before then: its only vote is the one it casts once admitted.
        if inbound.is_none() {
            self.continuity
                .note_candidate_claim(upstream.window.max_piece.max(0) as u64);
            self.continuity
                .skip_far_behind_live(self.continuity.output_clock.now(Instant::now()));
        }
        // The activation writes our handshake: from here the listener lets go of an inbound
        // peer, and any later decline closes it.
        let is_inbound = inbound.is_some();
        drop(inbound);
        self.activation = Some(activation::Activation {
            addr: upstream.addr,
            peer_id,
            replacement,
            probe: false,
            inbound: is_inbound,
            write: activation::prepare_with_policy(
                activation::Start {
                    cursor: self.continuity.reasm.next_needed(),
                    head: self.continuity.trusted_head(),
                },
                upstream,
                self.identity,
                self.reachability,
                self.candidates.policy(),
                self.continuity.workers.admission(),
            ),
        });
        WakeOutcome::Continue
    }
}
