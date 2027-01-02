//! Issue #963: live id 13 is CLOSE, "no slot here". The pool leaves that peer at once, uses
//! the list it sent before, and nobody else is affected. Id 14 is served like a request.
use super::choke_tests::{addr, take_requests, with_window};
use super::referral_tests::pex_payload;
use super::*;

pub(super) fn close(payload: &[u8]) -> PeerMessage {
    PeerMessage::Unknown {
        id: live_id::CLOSE,
        payload: payload.to_vec(),
    }
}

/// CLOSE as the worker of peer 1 reports it.
fn close_event(payload: &[u8]) -> PeerEvent {
    PeerEvent::Message {
        peer_id: 1,
        addr: addr(1),
        msg: close(payload),
    }
}

#[tokio::test]
async fn a_close_frees_the_slot_and_moves_the_requests_at_once() {
    with_window(2, 1, async |actor, requests| {
        for peer in [1, 2] {
            actor
                .candidates
                .learn(addr(peer as u8), CandidateKind::Source);
            actor
                .on_message(peer, addr(peer as u8), PeerMessage::Unchoke)
                .await;
        }
        assert_eq!(take_requests(&mut requests[0]), [0, 1]);
        assert!(take_requests(&mut requests[1]).is_empty());

        let outcome = actor.on_peer_event(close_event(&[])).await;
        assert!(matches!(outcome, PeerEventOutcome::Continue { .. }));
        assert!(!actor.peers.contains_key(&1), "the slot is free");
        assert_eq!(take_requests(&mut requests[1]), [0, 1]);
        assert_eq!(actor.loss_count, 1);
        let now = Instant::now();
        assert!(!actor.candidates.eligible(now).contains(&addr(1)));
        assert!(
            actor.candidates.eligible(now).contains(&addr(2)),
            "only the sender backs off"
        );

        // What its worker had still queued is for a peer that is gone.
        assert!(!close_event(&[]).is_current(&actor.peers));
    })
    .await;
}

#[tokio::test]
async fn a_hostile_close_costs_only_its_own_connection() {
    // Any payload, and as often as it likes: an unexpected one means the same.
    for payload in [vec![], vec![0], vec![0xff; 64 * 1024]] {
        with_window(2, 1, async |actor, requests| {
            actor.on_message(2, addr(2), PeerMessage::Unchoke).await;
            assert_eq!(take_requests(&mut requests[1]), [0, 1]);
            for _ in 0..100 {
                // As the run loop does, drop events of a peer that is gone.
                let event = close_event(&payload);
                if !event.is_current(&actor.peers) {
                    continue;
                }
                let outcome = actor.on_peer_event(event).await;
                assert!(matches!(outcome, PeerEventOutcome::Continue { .. }));
            }
            assert_eq!(actor.peers.keys().collect::<Vec<_>>(), [&2]);
            assert_eq!(actor.loss_count, 1, "counted once");
            assert!(actor.continuity.active_peers.has_in_flight(2, 0));
            assert!(take_requests(&mut requests[1]).is_empty());
        })
        .await;
    }
}

#[tokio::test]
async fn the_peers_a_lone_full_source_named_are_dialled_at_once() {
    with_window(1, 0, async |actor, _requests| {
        let named = SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 9);
        actor.candidates.learn(addr(1), CandidateKind::Source);
        let list = PeerMessage::Unknown {
            id: live_id::PEERS,
            payload: pex_payload(&[named]),
        };
        actor.on_message(1, addr(1), list).await;
        assert!(
            actor.learned_pending.contains(&named),
            "a dial is under way"
        );
        assert!(!actor.candidates.eligible(Instant::now()).contains(&named));

        assert!(actor.event_tx.try_send(close_event(&[])).is_ok());
        assert!(matches!(actor.follow().await, FollowEnd::PeerLost(1)));
        // The dial ends with the pool, so the rebuild must be free to start it again.
        assert_eq!(actor.candidates.eligible(Instant::now()), [named]);
        actor.learned_connects.shutdown().await;
    })
    .await;
}

#[tokio::test]
async fn a_high_priority_request_follows_the_rules_of_a_request() {
    with_window(1, 0, async |actor, requests| {
        let sent = &mut requests[0];
        actor
            .store
            .lock()
            .await
            .put_chunk_with_header(7, 0, [1; 8], &[8, 9]);
        let mut answers = Vec::new();
        for id in [live_id::REQUEST, live_id::HP_REQUEST] {
            let PeerMessage::Unknown { payload, .. } =
                acestream_wire::live_codec::chunk_request(7, 0)
            else {
                unreachable!()
            };
            // Too short to name a chunk.
            let short = payload[..9].to_vec();
            let message = PeerMessage::Unknown { id, payload: short };
            actor.on_message(1, addr(1), message).await;
            actor.start_reciprocal();
            assert!(actor.reciprocal.job.is_none());

            actor
                .on_message(1, addr(1), PeerMessage::Unknown { id, payload })
                .await;
            actor.start_reciprocal();
            let (peer, reply) = actor.reciprocal.job.take().expect("a queued request").await;
            actor.finish_reciprocal(peer, reply).await;
            let Ok(PeerCommand::Send(answer)) = sent.try_recv() else {
                panic!("no answer to id {id}");
            };
            assert!(matches!(answer, PeerMessage::Piece { .. }));
            answers.push(answer);
        }
        assert_eq!(answers[0], answers[1]);
    })
    .await;
}

/// A full peer never unchokes us. That must not add the 45 s hold of a peer that stayed silent.
#[tokio::test]
async fn a_close_wait_is_the_same_with_another_peer_to_dial() {
    with_window(2, 0, async |actor, _requests| {
        for host in [1, 2, 3] {
            actor.candidates.learn(addr(host), CandidateKind::Pex);
        }
        let before = Instant::now();
        actor.on_peer_event(close_event(&[])).await;
        let (_, retry_at) = actor.candidates.failure_snapshot(addr(1)).unwrap();
        let wait = retry_at.duration_since(before);
        assert!(
            (Duration::from_secs(4)..Duration::from_secs(5)).contains(&wait),
            "{wait:?}"
        );
    })
    .await;
}

/// CLOSE while output is still on its way: the pool ends later, and elsewhere.
#[tokio::test]
async fn named_peers_are_released_when_the_pool_outlives_its_last_peer() {
    // Accepts, but never answers, so the dial stays under way.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let std::net::SocketAddr::V4(named) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    with_window(1, 0, async |actor, _requests| {
        actor.candidates.learn(addr(1), CandidateKind::Source);
        actor.continuity.pending_output.push_back(LiveOutput {
            bytes: vec![1].into(),
            discontinuity: false,
        });
        let tx = actor.tx.clone();
        let full = tx.reserve_many(8).await.unwrap();
        let events = actor.event_tx.clone();
        let list = PeerMessage::Unknown {
            id: live_id::PEERS,
            payload: pex_payload(&[named]),
        };
        let listed = PeerEvent::Message {
            peer_id: 1,
            addr: addr(1),
            msg: list,
        };
        for event in [listed, close_event(&[])] {
            assert!(events.send(event).await.is_ok());
        }
        let (end, ()) = tokio::join!(actor.follow(), async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            drop(full);
        });
        assert!(matches!(end, FollowEnd::PeerLost(1)));
        assert_eq!(actor.candidates.eligible(Instant::now()), [named]);
        actor.learned_connects.shutdown().await;
    })
    .await;
}
