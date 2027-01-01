use super::*;

#[tokio::test]
async fn vod_source_trims_received_pieces_to_the_requested_byte_range() {
    // Three whole "pieces" of 4 bytes arrive in order. The source is opened for a range that
    // starts 2 bytes into the first covering piece and spans 5 bytes total, so it must drop
    // the leading 2 bytes and stop after 5 emitted bytes — never leaking bytes outside the
    // range even though the covering pieces carry more.
    let (tx, rx) = mpsc::channel::<Bytes>(4);
    tx.send(Bytes::from_static(b"AAAA")).await.unwrap();
    tx.send(Bytes::from_static(b"BBBB")).await.unwrap();
    tx.send(Bytes::from_static(b"CCCC")).await.unwrap();
    drop(tx);
    let mut src = VodSource {
        prefix: VecDeque::new(),
        rx,
        skip: 2,
        remaining: 5,
        emit_len: 5,
    };
    assert_eq!(src.content_length(), 5);
    let mut got = Vec::new();
    while let Some(chunk) = src.next().await {
        got.extend_from_slice(&chunk);
    }
    assert_eq!(&got, b"AABBB");
}

#[tokio::test]
async fn vod_source_emits_cached_prefix_before_downloaded_suffix() {
    // First covering piece "AAAA" is cached (prefix); the suffix "BBBB","CCCC" streams in.
    // The range starts 2 bytes into the first piece and spans 5 bytes, so trimming must apply
    // uniformly across the prefix/stream boundary: "AA" + "BBB".
    let (tx, rx) = mpsc::channel::<Bytes>(4);
    tx.send(Bytes::from_static(b"BBBB")).await.unwrap();
    tx.send(Bytes::from_static(b"CCCC")).await.unwrap();
    drop(tx);
    let mut src = VodSource {
        prefix: VecDeque::from(vec![Bytes::from_static(b"AAAA")]),
        rx,
        skip: 2,
        remaining: 5,
        emit_len: 5,
    };
    let mut got = Vec::new();
    while let Some(chunk) = src.next().await {
        got.extend_from_slice(&chunk);
    }
    assert_eq!(&got, b"AABBB");
}
