//! Explicit synthetic benchmark of a coordinated inbound serve loop: request decode, reply
//! preparation, wire encoding and the in-memory transport, as one peer connection sees them.
use super::test_support::ServeDuplex;
use super::*;
use std::time::Instant;

const CHUNK: usize = 16 * 1024;
/// Requests in flight before reading their replies, kept under the duplex capacity.
const BATCH: usize = 8;

#[tokio::test(flavor = "current_thread")]
#[ignore = "bounded synthetic serve-loop benchmark; run explicitly in release mode"]
async fn inbound_serve_loop_measurement() {
    let mut request = 3_u32.to_be_bytes().to_vec();
    request.extend_from_slice(&7_u32.to_be_bytes());
    request.extend_from_slice(&[0, 0]);
    for trial in 0..=5 {
        let store = Arc::new(Mutex::new(PieceStore::new(
            (CHUNK * 2) as u64,
            CHUNK as u64,
            (CHUNK * 2) as u64,
        )));
        PieceStore::shared_put_complete_piece(&store, 7, [9; 8], &vec![17; CHUNK * 2])
            .await
            .unwrap();
        let (client, serve) = ServeDuplex {
            capacity: (CHUNK + 64) * BATCH * 2,
            coordinator: Some(ServeCoordinator::new(4)),
            ..ServeDuplex::live(store)
        }
        .open();
        let task = tokio::spawn(serve);
        let mut peer = PeerSession::new(client);
        let _ = peer.read_message().await.unwrap(); // signed handshake
        peer.send(&PeerMessage::Interested).await.unwrap();
        while peer.read_message().await.unwrap() != PeerMessage::Unchoke {}

        let count = 200_000;
        let start = Instant::now();
        for _ in 0..count / BATCH {
            for _ in 0..BATCH {
                peer.send(&PeerMessage::Unknown {
                    id: live_id::REQUEST,
                    payload: request.clone(),
                })
                .await
                .unwrap();
            }
            let mut replies = 0;
            while replies < BATCH {
                if let PeerMessage::Piece { block, .. } = peer.read_message().await.unwrap() {
                    assert!(block.len() >= CHUNK);
                    replies += 1;
                }
            }
        }
        let seconds = start.elapsed().as_secs_f64();
        task.abort();
        if trial != 0 {
            println!(
                "{{\"bench\":\"inbound_serve_loop\",\"trial\":{trial},\"requests\":{count},\"payload_bytes\":{CHUNK},\"seconds\":{seconds:.9},\"requests_per_sec\":{:.0}}}",
                count as f64 / seconds
            );
        }
    }
}
