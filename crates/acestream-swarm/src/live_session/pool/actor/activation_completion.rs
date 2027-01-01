//! Finish the one pending activation before releasing the refill gate.

use super::*;

impl PoolActor<'_> {
    pub(super) fn poll_activation(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> Option<activation::WriteResult> {
        match self.activation.as_mut()?.write.as_mut().poll(cx) {
            std::task::Poll::Ready(result) => Some(result),
            std::task::Poll::Pending => None,
        }
    }

    pub(super) async fn finish_activation(&mut self, result: activation::WriteResult) {
        let job = self.activation.take().expect("completed activation");
        if self.tx.is_closed() {
            return;
        }
        if job.probe {
            self.finish_probe_activation(job, result).await;
            self.admit_deferred_initial().await;
            return;
        }
        let peer_id = job.peer_id;
        let replacement = job.replacement;
        let inbound = job.inbound;
        let now = Instant::now();
        // A declined inbound peer has our handshake already, so it is closed, not served.
        let mut declined = None;
        let result = result.map(
            |activation::Prepared {
                 upstream, permit, ..
             }| {
                let active = self.peers.values().map(|peer| peer.addr).collect();
                let corroborates = !inbound
                    && self.continuity.startup_deadline.is_some()
                    && upstream.window.max_piece.max(0) as u64 >= self.continuity.request_head();
                let eligible = self.continuity.window_can_resume(&upstream.window)
                    && !self.peers.values().any(|peer| peer.addr == upstream.addr)
                    && !self
                        .candidates
                        .exploration_cohort(Instant::now(), &active, &self.learned_pending)
                        .is_some_and(|cohort| self.candidates.explorations(upstream.addr) > cohort);
                if !eligible {
                    declined = Some(upstream.addr);
                    return None;
                }
                let candidate_max = upstream.window.max_piece.max(0) as u64;
                let full = self.peers.len() == self.live_recovery.max_active_upstreams;
                if full
                    && corroborates
                    && candidate_max == self.continuity.request_head()
                    && replacement
                        .and_then(|id| self.peers.get(&id))
                        .is_some_and(|peer| peer.max_piece == candidate_max)
                {
                    // The provisional caught up while writes were Pending. Preserve
                    // the existing matching-window corroboration/retention policy.
                    self.continuity.startup_deadline = None;
                    self.continuity.output_budget(Instant::now());
                    self.continuity.last_progress =
                        self.continuity.output_clock.now(Instant::now());
                    declined = Some(upstream.addr);
                    return None;
                }
                let valid = match replacement {
                    None => self.peers.len() < self.live_recovery.max_active_upstreams,
                    Some(id) => {
                        full && corroborates
                            && self
                                .peers
                                .get(&id)
                                .is_some_and(|peer| peer.max_piece < candidate_max)
                    }
                };
                if !valid {
                    declined = Some(upstream.addr);
                    return None;
                }
                let runtime = commit_upstream_peer(
                    ActivationInputs {
                        peer_id,
                        upstream,
                        start: 0,
                        identity: self.identity,
                        continuity: self.continuity,
                        event_tx: &self.event_tx,
                        reachability: self.reachability,
                        replacing: replacement.map(|id| (&mut self.peers, id)),
                    },
                    permit,
                    None,
                );
                Some((runtime, corroborates))
            },
        );
        if let (true, Some(addr)) = (inbound, declined) {
            crate::alog!(
                "[ace] {}: inbound peer no longer eligible after activation; closing",
                self.seed.peer_policy.log_endpoint(addr)
            );
        }
        match result {
            Ok(Some(((runtime, replaced), corroborates))) => {
                let addr = runtime.addr;

                if let Some(replaced) = replaced {
                    // Already admitted once: no extra exploration or physical-loss
                    // event for retiring a provisional, nonproducing transport.
                    self.candidates.failed(replaced, Instant::now());
                }
                if corroborates {
                    self.continuity.startup_deadline = None;
                    self.continuity.output_budget(Instant::now());
                    self.continuity.last_progress =
                        self.continuity.output_clock.now(Instant::now());
                    crate::alog!(
                        "[ace] live start: independent upstream window confirmed; starting at best known head"
                    );
                }
                self.candidates.admitted(runtime.addr);
                crate::alog!(
                    "[ace] {addr}: added to active upstream pool ({} peer(s))",
                    self.peers.len() + 1,
                    addr = self.seed.peer_policy.log_endpoint(addr)
                );
                if inbound {
                    self.inbound.adopted = Some((peer_id, addr));
                    self.inbound.last_addr = Some(addr);
                    runtime
                        .stats
                        .stats()
                        .set_origin(PeerDirection::Inbound, PeerSource::Incoming);
                } else {
                    runtime
                        .stats
                        .stats()
                        .set_origin(PeerDirection::Outbound, self.candidates.peer_source(addr));
                }
                self.peers.insert(peer_id, runtime);
                self.refresh
                    .note_admitted(peer_id, now, |id| self.peers.contains_key(&id));
                self.peer_count
                    .store(self.peers.len() as u32, Ordering::Relaxed);
                let newly_lost =
                    advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece)
                        .await;
                record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
            }
            Ok(None) => (),
            Err(addr) => {
                record_activation_failure(
                    self.candidates,
                    &mut self.loss_count,
                    addr,
                    Instant::now(),
                );
            }
        }
        // Reservation consumption may have been observed on an earlier busy
        // turn. Completion itself releases the held transport slot.
        self.maybe_refill(false);
        self.admit_deferred_initial().await;
    }
}
