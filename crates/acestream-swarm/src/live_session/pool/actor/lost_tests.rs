//! Issue #962: live id 10 is `LOST(piece)`. Only that piece stops being requested from the
//! peer that said it, and a request held for the piece moves to another peer at once.
use super::super::super::EffectiveInstant;
use super::choke_tests::{addr, take_requests, with_window};
use super::*;

fn frame(id: u8, piece: u64) -> PeerMessage {
    PeerMessage::Unknown {
        id,
        payload: [[0; 4], (piece as u32).to_be_bytes()].concat(),
    }
}

async fn lost(actor: &mut PoolActor<'_>, peer: u64, piece: u64) {
    let message = frame(live_id::LOST, piece);
    actor.on_message(peer, addr(peer as u8), message).await;
}

async fn have(actor: &mut PoolActor<'_>, peer: u64, piece: u64) {
    let message = frame(live_id::HAVE, piece);
    actor.on_message(peer, addr(peer as u8), message).await;
}

async fn unchoke(actor: &mut PoolActor<'_>, peer: u64) {
    actor
        .on_message(peer, addr(peer as u8), PeerMessage::Unchoke)
        .await;
}

fn window(actor: &PoolActor<'_>, peer: u64) -> (u64, u64) {
    let runtime = &actor.peers[&peer];
    (runtime.min_piece, runtime.max_piece)
}

#[tokio::test]
async fn a_lost_reply_moves_the_request_to_another_peer_at_once() {
    with_window(2, 3, async |actor, requests| {
        let (first, rest) = requests.split_at_mut(1);
        let (owner, other) = (&mut first[0], &mut rest[0]);
        unchoke(actor, 1).await;
        assert_eq!(take_requests(owner), [0, 1, 2, 3]);
        unchoke(actor, 2).await;
        assert!(take_requests(other).is_empty());

        // Near the head, while the peer still serves the older pieces.
        lost(actor, 1, 2).await;
        assert_eq!(take_requests(other), [2]);
        assert!(take_requests(owner).is_empty());
        assert_eq!(window(actor, 1), (0, 3), "the window did not move");
        for piece in [0, 1, 3] {
            assert!(actor.continuity.active_peers.has_in_flight(1, piece));
        }

        // One chunk request each, so the same answer arrives again. It changes nothing.
        for _ in 0..3 {
            lost(actor, 1, 2).await;
        }
        assert!(take_requests(owner).is_empty() && take_requests(other).is_empty());
        assert!(actor.continuity.active_peers.has_in_flight(2, 2));

        // Nobody has it: no peer is asked again, and the piece stays wanted.
        lost(actor, 2, 2).await;
        advance_pool_requests(&mut actor.peers, actor.continuity, 2).await;
        assert!(take_requests(owner).is_empty() && take_requests(other).is_empty());
        assert!(!actor.continuity.scheduler.is_requested(2));
        assert!(!actor.continuity.requested_at.contains_key(&2));

        // A peer that gets the piece later is asked for it.
        have(actor, 1, 2).await;
        assert_eq!(take_requests(owner), [2]);
        assert_eq!(actor.loss_count, 0);
    })
    .await;
}

/// Peer 1 let its request time out and keeps the slot, peer 2 took the retry and lacks the
/// piece. The old slot is no live request, so peer 3 is asked at once.
#[tokio::test]
async fn a_lost_retry_moves_on_although_a_silent_peer_keeps_its_slot() {
    with_window(3, 0, async |actor, requests| {
        unchoke(actor, 1).await;
        assert_eq!(take_requests(&mut requests[0]), [0]);
        unchoke(actor, 2).await;
        let timeout = actor.live_recovery.request_timeout();
        let started = actor.continuity.requested_at[&0].0;
        let now = started + timeout;
        actor.continuity.hedged_cursor = Some(0);
        actor.continuity.cursor_hedges = Continuity::MAX_CURSOR_HEDGES;
        retransmit_stalled_requests(&mut actor.peers, actor.continuity, 2, now).await;
        assert_eq!(take_requests(&mut requests[1]), [0], "the retry");
        unchoke(actor, 3).await;
        assert!(actor.continuity.active_peers.has_in_flight(1, 0));

        // From the silent peer it changes nothing: peer 2 still has a live request.
        let mut silent = actor.continuity.active_peers.clone();
        silent.cancel_assignment(1, 0);
        assert!(silent.has_live_request(0));

        lost(actor, 2, 0).await;
        assert_eq!(take_requests(&mut requests[2]), [0]);
        assert!(take_requests(&mut requests[0]).is_empty());

        // Now only the silent peer is left: it is asked again as a last resort.
        lost(actor, 3, 0).await;
        assert_eq!(take_requests(&mut requests[0]), [0]);
        assert!(actor.continuity.active_peers.has_live_request(0));
    })
    .await;
}

/// A hedge is a second live request, so losing one of the two asks nobody else.
#[tokio::test]
async fn a_lost_reply_leaves_a_hedged_piece_with_its_other_peer() {
    with_window(3, 0, async |actor, requests| {
        unchoke(actor, 1).await;
        assert_eq!(take_requests(&mut requests[0]), [0]);
        for peer in [2, 3] {
            unchoke(actor, peer).await;
        }
        let Continuity {
            active_peers,
            scheduler,
            ..
        } = &mut *actor.continuity;
        assert!(active_peers.claim(2, 0, scheduler));
        lost(actor, 2, 0).await;
        for requests in requests {
            assert!(take_requests(requests).is_empty());
        }
        assert!(actor.continuity.requested_at.contains_key(&0));
    })
    .await;
}

#[tokio::test]
async fn chunks_received_before_the_lost_are_kept_for_the_next_peer() {
    with_window(2, 0, async |actor, requests| {
        unchoke(actor, 1).await;
        unchoke(actor, 2).await;
        assert_eq!(take_requests(&mut requests[0]), [0]);
        actor.continuity.reasm.add_block(0, 0, &[1, 2]).unwrap();
        lost(actor, 1, 0).await;
        let command = requests[1].try_recv().unwrap();
        assert!(
            matches!(&command, PeerCommand::RequestChunks { piece: 0, chunks } if *chunks == [1]),
            "{command:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn evictions_move_the_window_and_unasked_pieces_do_not_disturb_requests() {
    with_window(1, 5, async |actor, requests| {
        actor.peers[&1].stats.stats().set_window(0, 5);
        // Nobody asked for anything yet.
        lost(actor, 1, 0).await;
        lost(actor, 1, 4).await;
        assert_eq!(window(actor, 1), (1, 5));
        assert_eq!(
            actor.peers[&1]
                .stats
                .stats()
                .snapshot(std::time::Instant::now(), false)
                .window,
            Some((1, 5)),
            "the status shows the same window"
        );
        unchoke(actor, 1).await;
        assert_eq!(take_requests(&mut requests[0]), [1, 2, 3, 5]);
        // Ahead of the window, behind it, and malformed.
        let before = actor.continuity.scheduler.in_flight_count();
        lost(actor, 1, 900).await;
        lost(actor, 1, 0).await;
        let short = PeerMessage::Unknown {
            id: live_id::LOST,
            payload: 1_u32.to_be_bytes().to_vec(),
        };
        actor.on_message(1, addr(1), short).await;
        assert_eq!(window(actor, 1), (1, 5));
        assert_eq!(actor.continuity.scheduler.in_flight_count(), before);
        // A later HAVE for the piece ahead still counts.
        have(actor, 1, 6).await;
        assert_eq!(take_requests(&mut requests[0]), [6]);
    })
    .await;
}

#[tokio::test]
async fn lost_for_everything_asks_for_each_piece_once_and_is_not_progress() {
    with_window(1, 8, async |actor, requests| {
        unchoke(actor, 1).await;
        let mut asked = take_requests(&mut requests[0]);
        let mut next = 0;
        while next < asked.len() {
            let piece = asked[next];
            next += 1;
            let PeerEventOutcome::Continue { .. } = actor
                .on_message(1, addr(1), frame(live_id::LOST, piece))
                .await
            else {
                panic!("the connection stays");
            };
            // The peer also claims to have it again after every refusal.
            for _ in 0..4 {
                have(actor, 1, piece).await;
                let again = take_requests(&mut requests[0]);
                if !again.is_empty() {
                    asked.extend(again);
                    lost(actor, 1, piece).await;
                    asked.extend(take_requests(&mut requests[0]));
                }
            }
            assert!(asked.len() <= 18, "{asked:?}");
        }
        for piece in 0..=8 {
            let times = asked.iter().filter(|&&p| p == piece).count();
            assert!((1..=2).contains(&times), "{piece} asked {times} times");
        }
        // No request is left, and a further LOST does not ask for another scan.
        let outcome = actor.on_message(1, addr(1), frame(live_id::LOST, 3)).await;
        assert!(matches!(
            outcome,
            PeerEventOutcome::Continue {
                scan_requests: false
            }
        ));
    })
    .await;
}

#[tokio::test]
async fn a_solo_owner_without_the_piece_hands_it_over_without_mixing_bytes() {
    with_window(2, 0, async |actor, requests| {
        let (first, rest) = requests.split_at_mut(1);
        let (owner, other) = (&mut first[0], &mut rest[0]);
        unchoke(actor, 1).await;
        unchoke(actor, 2).await;
        assert_eq!(take_requests(owner), [0]);
        let now = EffectiveInstant(Instant::now());
        assert!(actor.continuity.solo.mark(0));
        actor.continuity.solo.assign(0, 1, addr(1), now);
        actor.continuity.reasm.add_block(0, 0, &[1, 2]).unwrap();

        // Someone who does not own the refetch cannot end it.
        lost(actor, 2, 0).await;
        assert!(actor.continuity.solo.owned_by(0, 1, addr(1)));
        assert!(take_requests(owner).is_empty() && take_requests(other).is_empty());
        have(actor, 2, 0).await;
        assert!(take_requests(other).is_empty(), "the piece has its owner");

        lost(actor, 1, 0).await;
        assert!(actor.continuity.solo.owned_by(0, 2, addr(2)));
        assert_eq!(actor.continuity.reasm.partial_blocks(0), 0);
        let command = other.try_recv().unwrap();
        assert!(
            matches!(command, PeerCommand::RequestPiece { piece: 0, .. }),
            "the new owner fetches the whole piece: {command:?}"
        );
        assert!(take_requests(owner).is_empty());
    })
    .await;
}

/// Serve the one queued reciprocal request and return what the peer is sent.
async fn answer(
    actor: &mut PoolActor<'_>,
    sent: &mut mpsc::Receiver<PeerCommand>,
    piece: u32,
) -> Option<PeerMessage> {
    let request = acestream_wire::live_codec::chunk_request(piece, 0);
    actor.on_message(1, addr(1), request).await;
    actor.start_reciprocal();
    let (id, reply) = actor.reciprocal.job.take().expect("a queued request").await;
    actor.finish_reciprocal(id, reply).await;
    match sent.try_recv() {
        Ok(PeerCommand::Send(message)) => Some(message),
        Ok(other) => panic!("unexpected command: {other:?}"),
        Err(_) => None,
    }
}

#[tokio::test]
async fn a_pool_peer_we_serve_back_is_told_which_pieces_we_evicted() {
    with_window(1, 0, async |actor, requests| {
        let sent = &mut requests[0];
        assert_eq!(answer(actor, sent, 7).await, None, "still choked");
        actor.on_message(1, addr(1), PeerMessage::Interested).await;
        assert!(matches!(
            sent.try_recv(),
            Ok(PeerCommand::Send(PeerMessage::Unchoke))
        ));
        assert_eq!(answer(actor, sent, 7).await, None, "7 may still arrive");
        {
            let mut store = actor.store.lock().await;
            while !store.has_passed(7) {
                let next = store.window().map_or(7, |(_, max)| max + 1);
                store.put_chunk(next, 0, &[1, 2]);
            }
        }
        let lost = acestream_wire::live_codec::live_lost(7);
        assert_eq!(answer(actor, sent, 7).await, Some(lost));
        assert_eq!(actor.uploaded.load(Ordering::Relaxed), 0);
        assert_eq!(
            actor.peers_served.load(Ordering::Relaxed),
            0,
            "nothing was served"
        );
    })
    .await;
}
