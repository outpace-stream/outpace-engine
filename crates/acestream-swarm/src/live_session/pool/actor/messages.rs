//! Dispatch peer events, referrals and changes to the runtime window.

use super::*;
use crate::live_session::support::read_live_piece;

impl PoolActor<'_> {
    pub(super) async fn on_peer_event(&mut self, event: PeerEvent) -> PeerEventOutcome {
        let (peer_id, addr, msg) = match event {
            PeerEvent::Lost {
                peer_id, reason, ..
            } => {
                return self.on_peer_loss(peer_id, reason).await;
            }
            PeerEvent::Message { peer_id, addr, msg } => (peer_id, addr, msg),
        };

        self.on_message(peer_id, addr, msg).await
    }

    async fn on_peer_loss(&mut self, peer_id: u64, reason: PeerLossReason) -> PeerEventOutcome {
        let held = self.activation.as_ref().map(|job| job.addr);
        let deferred = &self.learned_pending;
        if handle_pool_peer_loss_with(
            peer_id,
            reason,
            &mut self.peers,
            self.continuity,
            self.chunks_per_piece,
            self.candidates,
            &mut self.loss_count,
            self.peer_count,
            |addr| held == Some(addr) || deferred.contains(&addr),
        )
        .await
            && !self.has_work_without_peers()
        {
            if reason == PeerLossReason::TurnedAway {
                // A full peer sends its list a moment before it turns us away, so the dials to
                // the peers it named have only just started, and they end with this pool. Let
                // the rebuild dial them at once.
                let now = Instant::now();
                for &addr in &self.learned_pending {
                    self.candidates.release_attempt(addr, now);
                }
            }
            return PeerEventOutcome::End(FollowEnd::PeerLost(self.loss_count));
        }
        PeerEventOutcome::Continue {
            scan_requests: true,
        }
    }

    pub(super) async fn on_interested(&mut self, peer_id: u64) {
        let should_unchoke = if self.seed.enabled {
            self.peers
                .get_mut(&peer_id)
                .map(|peer| {
                    let first = !peer.unchoked_peer;
                    peer.unchoked_peer = true;
                    peer.stats.stats().set_am_unchoked(true);
                    first
                })
                .unwrap_or(false)
        } else {
            false
        };
        // A full queue drops the Unchoke; forget it so their next Interested
        // retries. A closed worker's loss is accounted by its terminal event.
        if should_unchoke
            && send_peer_command(
                peer_id,
                PeerMessage::Unchoke,
                &mut self.peers,
                self.continuity,
            )
            .await
                == PeerSend::Dropped
        {
            if let Some(peer) = self.peers.get_mut(&peer_id) {
                peer.unchoked_peer = false;
                peer.stats.stats().set_am_unchoked(false);
            }
        }
    }

    pub(super) fn on_peer_exchange(&mut self, addr: SocketAddrV4, payload: &[u8]) {
        let advertised = acestream_wire::peer_exchange::parse_peer_exchange_detailed(payload);
        let windows: std::collections::HashMap<_, _> = advertised
            .iter()
            .filter_map(|peer| peer.window.map(|window| (peer.addr, window)))
            .collect();
        let ranked = acestream_wire::peer_exchange::rank_by_window_coverage(
            &advertised,
            self.continuity.reasm.next_needed(),
        );
        let mut learned = false;
        for candidate in ranked {
            if referral_allowed(addr, candidate) {
                learned |= self.candidates.learn_with_window(
                    candidate,
                    CandidateKind::Pex,
                    windows.get(&candidate).copied(),
                );
            }
        }
        if learned {
            self.maybe_refill(false);
        }
    }

    pub(super) fn on_source_announce(&mut self, addr: SocketAddrV4, payload: &[u8]) {
        if let Some(source) = acestream_wire::peer_exchange::parse_peer_announce(payload) {
            if !referral_allowed(addr, source) {
                return;
            }
            if self.candidates.learn(source, CandidateKind::Source) {
                crate::alog!(
                    "[ace] source-node announce from {addr}: retained {source}",
                    addr = self.seed.peer_policy.log_endpoint(addr),
                    source = self.seed.peer_policy.log_endpoint(source)
                );
                self.maybe_refill(false);
            }
        }
    }

    async fn on_runtime_window(&mut self, peer_id: u64, min_piece: u64, max_piece: u64) -> bool {
        // Only a higher head can make new pieces requestable. The periodic eviction
        // check sees lower-bound changes immediately through ActivePeers.
        if !update_runtime_window(
            &mut self.peers,
            self.continuity,
            peer_id,
            min_piece,
            max_piece,
        ) {
            return false;
        }
        self.schedule_requests().await;
        true
    }

    /// Live HAVE: the peer's window reaches `piece`, and a `LOST` for that piece is over.
    async fn on_have(&mut self, peer_id: u64, piece: u64) -> bool {
        let regained = self.continuity.active_peers.note_have(peer_id, piece);
        if let Some(min_piece) = regained {
            self.set_min_piece(peer_id, min_piece);
        }
        let advanced = self.on_runtime_window(peer_id, 0, piece).await;
        if regained.is_some() && !advanced {
            self.schedule_requests().await;
        }
        advanced
    }

    /// Live `LOST` (#962): the peer does not have `piece`, because it evicted it or because we
    /// asked for a piece it lacks. Only that piece stops being requested from this peer, and a
    /// request it holds for the piece moves to another peer now, not at the request timeout.
    /// Returns whether a request was released.
    async fn on_lost(&mut self, peer_id: u64, addr: SocketAddrV4, piece: u64) -> bool {
        let cursor = self.continuity.reasm.next_needed();
        let peers = &mut self.continuity.active_peers;
        if let Some(min_piece) = peers.note_lost(peer_id, piece, cursor) {
            self.set_min_piece(peer_id, min_piece);
        }
        let released = self.continuity.release_lost_request(peer_id, addr, piece);
        if released {
            self.schedule_requests().await;
        }
        released
    }

    fn set_min_piece(&mut self, peer_id: u64, min_piece: u64) {
        if let Some(peer) = self.peers.get_mut(&peer_id) {
            peer.min_piece = min_piece;
            peer.stats.stats().set_min_piece(min_piece);
        }
    }

    async fn schedule_requests(&mut self) {
        let newly_lost =
            advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece).await;
        record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
    }

    pub(super) async fn on_message(
        &mut self,
        peer_id: u64,
        addr: SocketAddrV4,
        msg: PeerMessage,
    ) -> PeerEventOutcome {
        let mut made_activity = false;
        let mut made_output = false;
        let mut scan_requests = true;
        let bounds = match &msg {
            PeerMessage::Unknown {
                id: live_id::LOST, ..
            } => None,
            PeerMessage::Extended { payload, .. } | PeerMessage::Unknown { payload, .. } => {
                observe_live_window(self.continuity, peer_id, payload)
            }
            _ => None,
        };
        if let Some((min, max)) = bounds {
            // A full advertised window (#700); HAVE-only advances are counted by the worker.
            self.peer_stat(peer_id, |stats| stats.set_window(min, max));
        }
        match msg {
            PeerMessage::Unchoke => {
                // Repeating it changes nothing: the requests went out when it first came.
                if self.continuity.set_peer_unchoked(peer_id, true) {
                    crate::alog!(
                        "[ace] {addr}: UNCHOKE -> scheduling from piece {} toward head {}",
                        self.continuity.reasm.next_needed(),
                        self.continuity.request_head(),
                        addr = self.seed.peer_policy.log_endpoint(addr)
                    );
                    let newly_lost = advance_pool_requests(
                        &mut self.peers,
                        self.continuity,
                        self.chunks_per_piece,
                    )
                    .await;
                    record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
                    made_activity = true;
                }
            }
            PeerMessage::Choke => {
                // Queued requests are dropped. Free pieces this peer alone held so
                // another unchoked peer can fetch them now, not at the request
                // timeout (#764). A #561 solo piece stays reserved for its owner.
                self.continuity.set_peer_unchoked(peer_id, false);
                if self.continuity.release_choked_requests(peer_id, addr) {
                    crate::alog!(
                        "[ace] {addr}: CHOKE -> rescheduling in-flight pieces from {}",
                        self.continuity.reasm.next_needed(),
                        addr = self.seed.peer_policy.log_endpoint(addr)
                    );
                    let newly_lost = advance_pool_requests(
                        &mut self.peers,
                        self.continuity,
                        self.chunks_per_piece,
                    )
                    .await;
                    record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
                }
            }
            PeerMessage::Have(p) => {
                let old_head = self.continuity.request_head();
                if let Some(min) = self
                    .continuity
                    .active_peers
                    .note_have(peer_id, u64::from(p))
                {
                    self.set_min_piece(peer_id, min);
                }
                update_runtime_window(&mut self.peers, self.continuity, peer_id, 0, u64::from(p));
                made_activity |= self.continuity.request_head() > old_head;
                let newly_lost =
                    advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece)
                        .await;
                record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
            }
            ref m @ PeerMessage::Piece { .. } => match self.on_piece(peer_id, addr, m).await {
                PieceOutcome::Skip => {
                    return PeerEventOutcome::Continue {
                        scan_requests: false,
                    };
                }
                PieceOutcome::Progress {
                    activity,
                    output,
                    completed,
                } => {
                    made_activity = activity;
                    made_output = output;
                    scan_requests = completed || output;
                }
            },
            PeerMessage::Interested => self.on_interested(peer_id).await,
            PeerMessage::Unknown {
                id: live_id::REQUEST | live_id::HP_REQUEST,
                payload,
            } if self.seed.enabled => {
                self.queue_reciprocal(peer_id, &payload);
            }
            PeerMessage::Unknown {
                id: live_id::HAVE,
                ref payload,
            } if payload.len() == 8 => {
                if let Some(piece) = read_live_piece(payload) {
                    made_activity = self.on_have(peer_id, piece).await;
                }
            }
            PeerMessage::Unknown {
                id: live_id::LOST,
                ref payload,
            } => {
                // Says what the peer cannot send: never progress, and without a released
                // request there is nothing new to schedule.
                scan_requests = match read_live_piece(payload) {
                    Some(piece) => self.on_lost(peer_id, addr, piece).await,
                    None => false,
                };
            }
            PeerMessage::Unknown {
                id: live_id::PEERS,
                ref payload,
            } => self.on_peer_exchange(addr, payload),
            PeerMessage::Unknown {
                id: live_id::BROADCAST,
                ref payload,
            } => self.on_source_announce(addr, payload),
            // No slot for us there, and the connection would only linger about 10 s (#963).
            // Whatever a hostile peer means by it, it loses only this connection.
            PeerMessage::Unknown {
                id: live_id::CLOSE, ..
            } => {
                // Boxed: the loss path is rare and would enlarge the future of every message.
                let loss = self.on_peer_loss(peer_id, PeerLossReason::TurnedAway);
                return Box::pin(loss).await;
            }
            // Explicit no-ops so they don't spam the "unhandled msg" log: status we don't act
            // on, and a bandwidth probe that we deliberately leave unanswered (note 79).
            PeerMessage::Unknown {
                id: live_id::MYINFO | live_id::PING,
                ..
            } => {}
            PeerMessage::Extended { ref payload, .. }
            | PeerMessage::Unknown { ref payload, .. } => {
                if let Some(max_piece) = bounds
                    .map(|(_, max)| max)
                    .or_else(|| read_window_max(payload))
                {
                    let old_head = self.continuity.request_head();
                    let min_piece = bounds.map_or(0, |(min, _)| min);
                    if let PeerMessage::Unknown { id, .. } = msg {
                        if max_piece > old_head {
                            crate::alog!(
                                "[ace] {addr}: live window update (msg id={id}) head {old_head} -> {max_piece}",
                                addr = self.seed.peer_policy.log_endpoint(addr)
                            );
                        }
                    }
                    made_activity = self.on_runtime_window(peer_id, min_piece, max_piece).await;
                } else if let PeerMessage::Unknown { id, .. } = msg {
                    let should_log = self
                        .peers
                        .get_mut(&peer_id)
                        .map(|peer| peer.seen_ids.insert(id))
                        .unwrap_or(false);
                    if should_log {
                        crate::alog!(
                            "[ace] {addr}: unhandled msg id={id} ({} bytes) {}",
                            payload.len(),
                            self.seed.peer_policy.log_payload(payload),
                            addr = self.seed.peer_policy.log_endpoint(addr)
                        );
                    }
                }
            }
            _ => {}
        }
        if self.peers.is_empty() && !self.has_work_without_peers() {
            return PeerEventOutcome::End(FollowEnd::PeerLost(self.loss_count));
        }
        if should_refresh_stale_deadline(self.continuity.emitted, made_output, made_activity) {
            self.continuity.last_progress = self.continuity.output_clock.now(Instant::now());
        }
        if made_output {
            if let Some(peer) = self.peers.get_mut(&peer_id) {
                peer.produced_output = true;
            }
            self.candidates.productive(addr);
            // Contiguous output means the playback cursor advanced: reset the per-piece
            // eviction-skip timer so it only fires when the cursor is genuinely stuck.
            self.continuity.next_needed_since = self.continuity.output_clock.now(Instant::now());
        }
        PeerEventOutcome::Continue { scan_requests }
    }
}
