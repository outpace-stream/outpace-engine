//! Process borrowed live chunks and attribute failed piece verification.

use super::*;

impl PoolActor<'_> {
    pub(super) async fn on_piece(
        &mut self,
        peer_id: u64,
        addr: SocketAddrV4,
        m: &PeerMessage,
    ) -> PieceOutcome {
        let mut made_activity = false;
        let made_output = false;
        let mut piece_completed = false;

        if let Some(lc) = LiveChunk::borrow_from_message(m) {
            let received_at = self.continuity.output_clock.now(Instant::now());
            self.continuity.active_peers.note_received(
                peer_id,
                &self.continuity.scheduler,
                received_at.0.into_std(),
            );
            self.continuity.skip_far_behind_live(received_at);
            let piece = lc.piece as u64;
            if self
                .continuity
                .output_ceiling
                .is_some_and(|ceiling| piece >= ceiling)
                || piece < self.continuity.reasm.next_needed()
            {
                return PieceOutcome::Skip;
            }
            // A piece refetched alone after a signature failure (#561) takes chunks only
            // from its owner, so a second failure is attributable to that peer.
            if !self.continuity.solo.is_empty()
                && !self.continuity.solo.accepts(piece, peer_id, addr)
            {
                return PieceOutcome::Skip;
            }
            let outcome = match self.continuity.reasm.add_live_chunk_with_progress(
                piece,
                lc.chunk,
                self.info.chunk_length,
                lc.piece_header,
                lc.data,
            ) {
                Ok(outcome) => outcome,
                Err(e) => {
                    // Boxed so that this rare path does not grow the future of every chunk.
                    Box::pin(self.on_rejected_block(peer_id, addr, piece, e)).await;
                    return PieceOutcome::Skip;
                }
            };
            if outcome.completed {
                if !self.continuity.solo.is_empty() {
                    self.continuity.solo.complete(piece);
                }
                if !self.continuity.stats_scan.pending() {
                    self.continuity.invalidate_stats();
                }
                if let Some(done) = self.continuity.reasm.completed_live_piece(piece) {
                    if matches!(
                        done.acceptance,
                        acestream_wire::reassembly::LiveAcceptance::SourceVerified
                            | acestream_wire::reassembly::LiveAcceptance::UnsignedAssemblyAccepted
                    ) {
                        if !self.continuity.resumed_pieces.remove(&piece)
                            && self.continuity.hedged_cursor != Some(piece)
                            && self.continuity.single_source(piece, addr)
                        {
                            if let Some(&started) = self.continuity.requested_at.get(&piece) {
                                if let Some(delivery_ms) =
                                    self.continuity.active_peers.note_delivery(
                                        peer_id,
                                        piece,
                                        received_at.duration_since(started),
                                    )
                                {
                                    self.peer_stat(peer_id, |stats| {
                                        stats.set_delivery_ms(u64::from(delivery_ms))
                                    });
                                }
                            }
                        }
                        self.continuity
                            .publication
                            .entry(piece)
                            .or_insert(PublicationStatus::Needed);
                    }
                }
            }
            if outcome.contributed {
                // Only an offset the piece did not hold before is progress: a repeat adds no
                // bytes, and the chunk-count bookkeeping below is cleared as it fills.
                if outcome.fresh {
                    // Such bytes show that the peer serves us, even if a choke or a timeout
                    // has taken the request back since.
                    self.continuity.active_peers.note_answered(peer_id);
                    self.peer_stat(peer_id, |stats| stats.set_unanswered_timeouts(0));
                    // Late or unsolicited bytes may still help assembly, but only
                    // a holder can demonstrate progress on an outstanding request.
                    if self.continuity.active_peers.has_in_flight(peer_id, piece) {
                        self.continuity.note_peer_chunk(peer_id, piece, received_at);
                    }
                    if !self.continuity.solo.is_empty() {
                        self.continuity.solo.touch(piece, received_at);
                    }
                }
                self.continuity
                    .piece_producers
                    .entry(piece)
                    .and_modify(|producer| {
                        if *producer != Some(addr) {
                            *producer = None;
                        }
                    })
                    .or_insert(Some(addr));
            }
            // Request receipt/activity accounting is independent of durable byte
            // provenance; retain its existing behavior for completed-piece no-ops.
            let piece_done =
                outcome.completed || self.continuity.reasm.ready_piece(piece).is_some();
            if outcome.contributed && !outcome.completed {
                self.continuity
                    .note_chunk(piece, lc.chunk, self.chunks_per_piece);
            } else if piece_done {
                // Every held piece completes in the scheduler, including one that is not
                // eligible for publication (#602): publication rejects that one on its own,
                // and a held piece must never be downloaded again.
                self.continuity.received_chunks.remove(&piece);
                self.continuity.complete_scheduled(piece, true);
                self.continuity.active_peers.settle_through(peer_id, piece);
                // The other holders still send this piece: a `Cancel` to them belongs here.
                self.continuity.active_peers.complete_everywhere(piece);
                self.continuity.requested_at.remove(&piece);
            }
            made_activity = true;
            #[cfg(test)]
            if let Some(observer) = &self.continuity.contribution_observer {
                let _ = observer.send((piece, addr));
            }
            self.start_publication();
            if piece_done {
                piece_completed = true;
                let newly_lost =
                    advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece)
                        .await;
                record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
            }
        }
        PieceOutcome::Progress {
            activity: made_activity,
            output: made_output,
            completed: piece_completed,
        }
    }

    /// Handle a block that did not verify or could not be assembled.
    async fn on_rejected_block(
        &mut self,
        peer_id: u64,
        addr: SocketAddrV4,
        piece: u64,
        e: acestream_wire::WireError,
    ) {
        let signature_rejected = e == acestream_wire::WireError::SignatureRejected;
        if signature_rejected {
            self.continuity
                .recovery_event(RecoveryEvent::SignatureReject);
        }
        // A malformed block, or a completed piece whose live-source signature
        // didn't verify (#10): drop it rather than emit unauthenticated bytes.
        // The piece stays incomplete, so it's re-requested from the pool.
        crate::alog!(
            "[ace] {addr}: dropped piece {piece} block: {e:?}",
            addr = self.seed.peer_policy.log_endpoint(addr)
        );
        // A block refused before it wrote anything (a bad offset or length) leaves
        // the piece as it was. Its offsets are what tells a new chunk from a repeat,
        // so keep them: dropping them would make the same valid prefix new again
        // after every bad block. The outstanding request stays and times out as
        // usual. A piece whose assembly failed no longer holds a partial and is
        // released below.
        if !signature_rejected && self.continuity.reasm.has_partial(piece) {
            return;
        }
        // Read the evidence before the piece's bookkeeping is released.
        let solo_owner = signature_rejected
            && !self.continuity.solo.is_empty()
            && self.continuity.solo.owned_by(piece, peer_id, addr);
        let single_source = signature_rejected && self.continuity.single_source(piece, addr);
        self.continuity.release_rejected_piece(piece);
        if signature_rejected {
            self.attribute_signature_failure(peer_id, addr, piece, solo_owner, single_source)
                .await;
        }
        let newly_lost =
            advance_pool_requests(&mut self.peers, self.continuity, self.chunks_per_piece).await;
        record_pool_losses(self.candidates, &mut self.loss_count, newly_lost);
    }

    /// A completed piece failed its source signature (#561). The piece goes solo, so
    /// the next peer fetches all of it alone. Only a failed solo fetch proves its owner
    /// bad: that peer is disconnected and kept out of selection. A first failure, from
    /// one peer or several, penalises nobody, so a lone transiently wrong upstream is
    /// retried rather than banned.
    async fn attribute_signature_failure(
        &mut self,
        peer_id: u64,
        addr: SocketAddrV4,
        piece: u64,
        solo_owner: bool,
        single_source: bool,
    ) {
        let log_addr = self.seed.peer_policy.log_endpoint(addr);
        if !self.continuity.solo.mark(piece) {
            crate::alog!("[ace] piece {piece}: solo refetch tracker full; retrying from the pool");
        }
        if !solo_owner {
            if single_source {
                crate::alog!(
                    "[ace] {log_addr}: piece {piece} failed source signature; penalising none on a first failure, refetching from one peer"
                );
            } else {
                crate::alog!(
                    "[ace] piece {piece}: failed source signature with blocks from several peers; penalising none, refetching from one peer"
                );
            }
            return;
        }
        crate::alog!(
            "[ace] {log_addr}: solo fetch of piece {piece} failed source signature; disconnecting and avoiding it for {:?}",
            reconnect::REJECTED_PEER_COOLDOWN
        );
        // The ordinary loss path also refreshes stale source transports when the
        // last producer goes; an empty pool ends after this message is handled.
        let held = self.activation.as_ref().map(|job| job.addr);
        let deferred = &self.learned_pending;
        handle_pool_peer_loss_with(
            peer_id,
            PeerLossReason::SignatureRejected,
            &mut self.peers,
            self.continuity,
            self.chunks_per_piece,
            self.candidates,
            &mut self.loss_count,
            self.peer_count,
            |addr| held == Some(addr) || deferred.contains(&addr),
        )
        .await;
        self.candidates.rejected(addr, Instant::now());
    }
}
