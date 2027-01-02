use std::path::Path;

type Target = (&'static str, fn(&[u8]));

#[test]
fn replay_committed_synthetic_inputs() {
    let targets: [Target; 7] = [
        ("lists", fuzz_invariants::lists),
        ("metadata", fuzz_invariants::metadata),
        ("peer_frames", fuzz_invariants::peer_frames),
        ("peer_extensions", fuzz_invariants::peer_extensions),
        ("media_resync", fuzz_invariants::media_resync),
        ("tvbus_messages", fuzz_invariants::tvbus_messages),
        ("tvbus_datagrams", fuzz_invariants::tvbus_datagrams),
    ];
    for (name, target) in targets {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("corpus")
            .join(name);
        let mut seeds: Vec<_> = std::fs::read_dir(root)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        seeds.sort_by_key(|seed| seed.file_name());
        assert!(seeds.len() >= 4);
        for seed in seeds {
            assert!(seed.file_type().unwrap().is_file());
            let data = std::fs::read(seed.path()).unwrap();
            assert!(data.len() <= fuzz_invariants::MAX_INPUT);
            target(&data);
        }
    }
}

#[test]
fn positive_controls_reach_accepted_paths() {
    for input in [
        include_str!("../corpus/lists/m3u"),
        include_str!("../corpus/lists/w3u"),
        include_str!("../corpus/lists/text"),
        include_str!("../corpus/lists/csv"),
    ] {
        assert_eq!(lists::parse(input).unwrap().channels.len(), 1);
    }
    use acestream_wire::bencode::Bencode;
    use acestream_wire::message::PeerMessage;
    use media::audio::LiveAudioSelection;
    use media::mpegts::TS_PACKET_LEN;
    let metadata = include_bytes!("../corpus/metadata/single-piece");
    assert!(acestream_wire::metainfo::decode_metainfo(metadata).is_ok());
    assert!(Bencode::parse(metadata).is_ok());
    let multi = include_bytes!("../corpus/metadata/multi-file");
    assert!(acestream_wire::metainfo::decode_metainfo(multi)
        .unwrap()
        .files
        .is_some());
    assert_eq!(
        PeerMessage::decode(&[0, 0, 0, 1, 2]).unwrap(),
        Some((PeerMessage::Interested, 5))
    );
    let message = include_bytes!("../corpus/peer_extensions/metadata-data");
    assert!(acestream_wire::ut_metadata::MetadataMessage::parse(message).is_some());
    let peers = include_bytes!("../corpus/peer_extensions/peer-windows");
    assert!(!acestream_wire::peer_exchange::parse_peer_exchange_detailed(peers).is_empty());
    let session = include_bytes!("../corpus/tvbus_messages/session");
    let mut at = 0;
    while let Ok(Some(len)) = tvbus::wire::message_len(&session[at..]) {
        assert!(tvbus::wire::parse(&session[at..at + len]).is_ok());
        at += len;
    }
    assert_eq!(at, session.len());
    let requests = include_bytes!("../corpus/tvbus_messages/requests");
    let mut at = 0;
    while let Ok(Some(len)) = tvbus::wire::message_len(&requests[at..]) {
        let message = tvbus::wire::parse(&requests[at..at + len]).unwrap();
        assert!(!matches!(message, tvbus::wire::Message::Other(_)));
        at += len;
    }
    assert_eq!(at, requests.len());
    let fed = |data| {
        let fed = tvbus::testing::feed_datagrams(data);
        (fed.messages, fed.accepted)
    };
    let datagrams = include_bytes!("../corpus/tvbus_datagrams/enet-data");
    assert_eq!(fed(datagrams), (4, 0));
    let datagrams = include_bytes!("../corpus/tvbus_datagrams/enet-inbound");
    assert_eq!(fed(datagrams), (1, 1));
    let datagrams = include_bytes!("../corpus/tvbus_datagrams/kcp-data");
    assert_eq!(fed(datagrams), (4, 0));
    let datagrams = include_bytes!("../corpus/tvbus_datagrams/kcp-inbound");
    assert_eq!(fed(datagrams), (1, 1));
    let address = include_str!("../corpus/tvbus_messages/address");
    assert!(address.parse::<tvbus::Address>().is_ok());
    let ts = include_bytes!("../corpus/media_resync/aligned-packets");
    let output = media::mpegts::TsResync::new().push(ts);
    assert!(!output.is_empty() && media::mpegts::is_aligned(&output));
    let mut audio = LiveAudioSelection::default();
    let aac_ts = include_bytes!("../corpus/media_resync/aac-only");
    assert!(aac_ts.as_chunks::<TS_PACKET_LEN>().0.iter().any(|&packet| {
        audio
            .observe(packet)
            .packet
            .is_some_and(|packet| audio.is_adts_access_point(&packet))
    }));
}

/// The invariant that only video is renumbered means nothing without other packets in reach.
#[test]
fn a_renumbered_join_is_followed_by_sound() {
    use media::mpegts::{ts_pid, TsResync, TS_PACKET_LEN};
    let data = include_bytes!("../corpus/media_resync/emitter-repeat-repacketized-with-sound");
    let report = TsResync::new().push_report(data);
    let mut filter = media::repeat::RepeatFilter::new().with_weak_proof();
    let output = filter.push(report, std::time::Instant::now());
    let &[(from, add)] = output.renumbered.as_slice() else {
        panic!("{:?}", output.renumbered);
    };
    assert_ne!(add, 0);
    let packets = output.bytes[from..].as_chunks::<TS_PACKET_LEN>().0;
    assert!(packets.iter().any(|packet| ts_pid(packet) == 0x101));
}

#[test]
fn replay_mpeg2_gate_fixture() {
    let mpeg2 = include_bytes!("../../../tests/vectors/media/mpeg2-keyframes.ts");
    fuzz_invariants::media_resync(mpeg2);
}
