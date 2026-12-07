use super::test_support::ServeDuplex;
use super::*;

#[tokio::test]
async fn choked_peer_id6_and_bt_request_are_unanswered() {
    let store = Arc::new(Mutex::new(PieceStore::new(8, 4, 1024)));
    store.lock().await.put_chunk(7, 0, b"data");
    let coordinator = ServeCoordinator::new(0);
    let (client, serve) = ServeDuplex {
        capacity: 4096,
        coordinator: Some(coordinator),
        ..ServeDuplex::live(store)
    }
    .open();
    let task = tokio::spawn(serve);
    let mut peer = PeerSession::new(client).with_timeout(std::time::Duration::from_millis(100));
    let _ = peer.read_message().await.unwrap(); // signed handshake
    let mut id6 = 0u32.to_be_bytes().to_vec();
    id6.extend_from_slice(&7u32.to_be_bytes());
    id6.extend_from_slice(&0u16.to_be_bytes());
    peer.send(&PeerMessage::Unknown {
        id: 6,
        payload: id6,
    })
    .await
    .unwrap();
    peer.send(&PeerMessage::Request {
        index: 7,
        begin: 0,
        length: 4,
    })
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(80), peer.read_message())
            .await
            .is_err()
    );
    task.abort();
}

#[tokio::test]
async fn legacy_serve_unchokes_only_after_first_interested() {
    let (client, serve) = ServeDuplex {
        capacity: 4096,
        ..ServeDuplex::new(None)
    }
    .open();
    let task = tokio::spawn(serve);
    let mut peer = PeerSession::new(client).with_timeout(std::time::Duration::from_millis(250));
    let _ = peer.read_message().await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), peer.read_message())
            .await
            .is_err()
    );
    peer.send(&PeerMessage::Interested).await.unwrap();
    assert_eq!(peer.read_message().await.unwrap(), PeerMessage::Unchoke);
    task.abort();
}

#[tokio::test]
async fn coordinated_serve_tracks_the_peer_its_client_and_sent_bytes() {
    let store = Arc::new(Mutex::new(PieceStore::new(8, 4, 1024)));
    store.lock().await.put_chunk(7, 0, b"data");
    let coordinator = ServeCoordinator::new(4);
    let (client, serve) = ServeDuplex {
        capacity: 4096,
        peer_ip: [192, 0, 2, 20],
        coordinator: Some(coordinator.clone()),
        ..ServeDuplex::live(store)
    }
    .open();
    let task = tokio::spawn(serve);
    let mut peer = PeerSession::new(client).with_timeout(std::time::Duration::from_millis(500));
    let _ = peer.read_message().await.unwrap(); // signed handshake
    peer.send(&PeerMessage::Extended {
        ext_id: 0,
        payload: b"d8:platformi2e1:vi3020000ee".to_vec(),
    })
    .await
    .unwrap();
    peer.send(&PeerMessage::Interested).await.unwrap();
    // Skip the live bitfield until the coordinator unchokes us.
    while peer.read_message().await.unwrap() != PeerMessage::Unchoke {}
    let mut id6 = 0u32.to_be_bytes().to_vec();
    id6.extend_from_slice(&7u32.to_be_bytes());
    id6.extend_from_slice(&0u16.to_be_bytes());
    peer.send(&PeerMessage::Unknown {
        id: 6,
        payload: id6,
    })
    .await
    .unwrap();
    loop {
        if let PeerMessage::Piece { .. } = peer.read_message().await.unwrap() {
            break;
        }
    }

    let served = coordinator.served_peers();
    assert_eq!(served.len(), 1);
    assert_eq!(served[0].ip, Some([192, 0, 2, 20]));
    assert_eq!(served[0].client.version, Some(3_020_000));
    assert_eq!(served[0].client.platform, Some(2));
    assert!(served[0].interested && served[0].unchoked);
    assert_eq!(served[0].uploaded, 4, "the chunk's media bytes");

    task.abort();
    let _ = task.await;
    assert_eq!(
        coordinator.served_count(),
        0,
        "a closed connection is dropped"
    );
}
