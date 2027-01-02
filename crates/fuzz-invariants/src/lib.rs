//! Offline invariants over production protocol and media parsers.
//! The same functions replay committed seeds under `cargo test` and run under libFuzzer
//! from `fuzz/` (see `docs/testing/fuzzing.md`).

use acestream_wire::bencode::Bencode;
use acestream_wire::handshake::{Handshake, HandshakeProtocol};
use acestream_wire::message::PeerMessage;
use acestream_wire::metainfo::decode_metainfo;
use acestream_wire::peer_exchange::{
    parse_peer_announce, parse_peer_exchange, parse_peer_exchange_detailed, rank_by_window_coverage,
};
use acestream_wire::ut_metadata::{self, MetadataMessage};
use media::audio::{AudioCodec, LayoutDecision, LiveAudioSelection};
use media::mpegts::{self, KeyframeGate, SelectedPcrClock, TsResync, TS_PACKET_LEN};
use media::repeat::RepeatFilter;

pub const MAX_INPUT: usize = 16 * 1024;

pub fn metadata(data: &[u8]) {
    if data.len() > MAX_INPUT {
        return;
    }
    if let Ok((value, consumed)) = Bencode::parse_prefix(data) {
        assert!(consumed > 0 && consumed <= data.len());
        assert_eq!(Bencode::parse(&data[..consumed]), Ok(value.clone()));
        let encoded = value.encode();
        assert!(encoded.len() <= data.len());
        assert_eq!(Bencode::parse(&encoded), Ok(value));
        assert_eq!(Bencode::parse(data).is_ok(), consumed == data.len());
    }
    if let Ok(value) = decode_metainfo(data) {
        assert!(value.piece_length > 0 && value.piece_length <= 8 * 1024 * 1024);
        assert!(value.piece_length.is_multiple_of(16_384));
        assert!(value.total_length > 0);
        assert_eq!(
            value.piece_hashes.len() as u64,
            value.total_length.div_ceil(value.piece_length)
        );
        assert!(value.piece_hashes.len() <= data.len() / 20);
        assert!(value.trackers.len() <= 128);
        if let Some(files) = &value.files {
            assert!(!files.is_empty() && files.len() <= acestream_wire::metainfo::MAX_FILES);
            let mut offset = 0u64;
            for file in files {
                assert_eq!(file.offset, offset);
                assert!(!file.path.is_empty());
                offset += file.length;
            }
            assert_eq!(offset, value.total_length);
        }
        // Never allocate from advertised geometry or fetch any tracker.
        assert_eq!(decode_metainfo(data), Ok(value));
    }
}

/// TVBus peer messages. The length prefix is untrusted, and every borrowed part must stay
/// inside the message it came from.
pub fn tvbus_messages(data: &[u8]) {
    use tvbus::wire::{self, Message};
    if data.len() > MAX_INPUT {
        return;
    }
    let mut rest = data;
    while let Ok(Some(len)) = wire::message_len(rest) {
        assert!(len >= 4);
        let Some((message, tail)) = rest.split_at_checked(len) else {
            break;
        };
        rest = tail;
        // A message is never accepted before its last byte.
        assert!(wire::parse(&message[..len - 1]).is_err());
        let parsed = wire::parse(message);
        match parsed {
            Ok(Message::First { size, media, .. }) => assert!(media.len() <= size as usize),
            Ok(Message::More { media, .. }) => assert_eq!(media.len(), len - 12),
            Ok(Message::Peers(peers)) => assert_eq!(peers.iter().count(), (len - 14) / 28),
            Ok(Message::Map(map)) => {
                let blocks = map.blocks().count();
                assert!(blocks == (len - 34) * 4 && blocks <= wire::MAX_WINDOW);
            }
            // A few bytes must not ask for more blocks than they have bits.
            Ok(Message::BlocksWanted(wanted)) => {
                let blocks: Vec<_> = wanted.blocks().collect();
                assert!(blocks.len() <= ((len - 12) * 8).min(wire::MAX_WINDOW));
                assert!(blocks.is_sorted());
            }
            Ok(Message::StreamHeader { body, .. }) => assert_eq!(body.len(), len - 4),
            _ => {}
        }
        let mut scrambled = message.to_vec();
        wire::scramble(&mut scrambled, data[0]);
        assert_eq!(scrambled[..2], message[..2]);
        wire::scramble(&mut scrambled, data[0]);
        assert_eq!(wire::parse(&scrambled), parsed);
    }
    if let Ok(text) = std::str::from_utf8(data) {
        let _ = text.parse::<tvbus::Address>();
    }
}

/// The TVBus datagram transports, with one connection established. The function itself holds
/// the invariants, because the state machines are private to the crate.
pub fn tvbus_datagrams(data: &[u8]) {
    if data.len() <= MAX_INPUT {
        tvbus::testing::feed_datagrams(data);
    }
}

pub fn peer_frames(data: &[u8]) {
    if data.len() > MAX_INPUT {
        return;
    }
    if let Ok(Some((message, consumed))) = PeerMessage::decode(data) {
        assert!((4..=data.len()).contains(&consumed));
        let encoded = message.encode();
        assert_eq!(encoded, data[..consumed]);
        assert_eq!(PeerMessage::decode(&encoded), Ok(Some((message, consumed))));
        // An otherwise-valid frame must not be emitted before its last byte.
        assert_eq!(PeerMessage::decode(&data[..consumed - 1]), Ok(None));
    }
    for protocol in [HandshakeProtocol::AceStream, HandshakeProtocol::BitTorrent] {
        if let Ok(handshake) = Handshake::decode_with_protocol(data, protocol) {
            let encoded = handshake.encode_with_protocol(protocol);
            assert!(encoded.len() <= data.len());
            assert_eq!(encoded, data[..encoded.len()]);
            assert_eq!(
                Handshake::decode_with_protocol(&encoded, protocol),
                Ok(handshake)
            );
        }
    }
}

pub fn peer_extensions(data: &[u8]) {
    if data.len() > MAX_INPUT {
        return;
    }
    if let Some(message) = MetadataMessage::parse(data) {
        let (control, consumed) = Bencode::parse_prefix(data).unwrap();
        match message {
            MetadataMessage::Request { piece } => {
                let encoded = ut_metadata::request_piece(piece);
                assert_eq!(
                    MetadataMessage::parse(&encoded),
                    Some(MetadataMessage::Request { piece })
                );
            }
            MetadataMessage::Data {
                piece,
                total_size,
                data: payload,
            } => {
                assert_eq!(payload, data[consumed..]);
                assert_eq!(control.get(b"piece").and_then(Bencode::as_int), Some(piece));
                if let Some(total) = total_size {
                    let encoded = ut_metadata::data_piece(piece, total, &payload);
                    assert_eq!(
                        MetadataMessage::parse(&encoded),
                        Some(MetadataMessage::Data {
                            piece,
                            total_size,
                            data: payload,
                        })
                    );
                }
            }
            MetadataMessage::Reject { piece } => {
                assert_eq!(control.get(b"piece").and_then(Bencode::as_int), Some(piece));
            }
        }
    }
    let peers = parse_peer_exchange_detailed(data);
    assert!(peers.len() <= data.len() / 17);
    assert_eq!(
        parse_peer_exchange(data),
        peers.iter().map(|peer| peer.addr).collect::<Vec<_>>()
    );
    for peer in &peers {
        assert!(!peer.addr.ip().is_unspecified() && peer.addr.port() != 0);
        if let Some(window) = peer.window {
            assert!(window.min > 0 && window.min <= window.max && window.max < u32::MAX as u64);
            assert!(window.covers(window.min) && window.covers(window.max));
        }
    }
    let cursor = data
        .get(..4)
        .map(|bytes| u32::from_be_bytes(bytes.try_into().unwrap()))
        .unwrap_or(0) as u64;
    let ranked = rank_by_window_coverage(&peers, cursor);
    let expected: Vec<_> = [0, 1, 2]
        .into_iter()
        .flat_map(|rank| {
            peers
                .iter()
                .filter(move |peer| {
                    let actual = match peer.window {
                        Some(window) if window.covers(cursor) => 0,
                        None => 1,
                        Some(_) => 2,
                    };
                    actual == rank
                })
                .map(|peer| peer.addr)
        })
        .collect();
    assert_eq!(ranked, expected);
    if let Some(peer) = parse_peer_announce(data) {
        assert!(!peer.ip().is_unspecified() && peer.port() != 0);
    }
}

fn resync(data: &[u8], chunk_size: usize) -> Vec<u8> {
    let mut parser = TsResync::new();
    let mut output = Vec::new();
    let mut discarded = 0;
    for chunk in data.chunks(chunk_size) {
        let report = parser.push_report(chunk);
        assert!(report.bytes.is_empty() || mpegts::is_aligned(&report.bytes));
        assert_eq!(
            report
                .boundaries
                .iter()
                .map(|boundary| boundary.discarded_bytes)
                .sum::<usize>(),
            report.discarded_bytes
        );
        let mut last = 0;
        for boundary in report.boundaries {
            assert!(boundary.output_offset >= last && boundary.output_offset <= report.bytes.len());
            assert!(boundary.output_offset.is_multiple_of(TS_PACKET_LEN));
            assert!(boundary.discarded_bytes > 0);
            last = boundary.output_offset;
        }
        discarded += report.discarded_bytes;
        output.extend(report.bytes);
        assert!(output.len() + discarded <= data.len());
    }
    output
}

fn gate(data: &[u8], chunk_size: usize) -> Vec<u8> {
    let mut gate = KeyframeGate::with_max_scan_packets(8);
    let mut output = Vec::new();
    for piece in data.chunks(chunk_size) {
        let bytes = gate.push(piece);
        assert!(bytes.is_empty() || mpegts::is_aligned(&bytes));
        output.extend(bytes);
    }
    // At most one PAT/PMT prefix is inserted by an untitled gate.
    assert!(output.len() <= data.len() + 2 * TS_PACKET_LEN);
    output
}

/// Whether a PES packet of a video stream starts in `packet`.
fn starts_video(packet: &[u8]) -> bool {
    let payload = match packet[3] & 0x30 {
        0x10 => 4,
        0x30 => 5 + usize::from(packet[4]),
        _ => return false,
    };
    packet[1] & 0x40 != 0 && matches!(packet.get(payload..), Some([0, 0, 1, 0xe0..=0xef, ..]))
}

/// Whatever the packets say, the filter only removes whole runs of them: what it keeps is in
/// order, accounted for, and nothing disappears unless it reports a repeat.
fn repeats(data: &[u8], chunk_size: usize, jump: Option<usize>) {
    let (mut parser, mut filter) = (TsResync::new(), RepeatFilter::new().with_weak_proof());
    let now = std::time::Instant::now();
    let mut pending = Vec::new();
    let mut video_pids = std::collections::BTreeSet::new();
    let mut renumbered_pid = None;
    for (index, chunk) in data.chunks(chunk_size).enumerate() {
        if jump == Some(index) {
            // A piece skip: alignment starts again and held data is gone.
            parser = TsResync::new();
            filter.reset();
            pending.clear();
        }
        let report = parser.push_report(chunk);
        pending.extend_from_slice(&report.bytes);
        video_pids.extend(
            report
                .bytes
                .as_chunks::<TS_PACKET_LEN>()
                .0
                .iter()
                .filter(|packet| starts_video(packet.as_slice()))
                .map(|packet| mpegts::ts_pid(packet)),
        );
        let was_skipping = filter.skipping();
        let output = filter.push(report, now);
        assert!(output.consumed <= pending.len());
        let (mut last, mut kept) = (0, Vec::new());
        for range in &output.selected {
            assert!(range.start >= last && range.end <= output.consumed);
            assert!(range.start.is_multiple_of(TS_PACKET_LEN));
            kept.extend_from_slice(&pending[range.clone()]);
            last = range.end;
        }
        for &(at, sent) in &output.trimmed {
            // Only the start of the payload is gone, and the rest is where it was.
            let (had, has) = (&mut kept[at..][..TS_PACKET_LEN], &output.bytes[at..]);
            assert!(at.is_multiple_of(TS_PACKET_LEN) && sent < TS_PACKET_LEN);
            assert_eq!(mpegts::ts_pid(had), mpegts::ts_pid(has));
            assert!(had[3] & 0x20 == 0 || usize::from(had[4]) + 5 <= sent);
            assert_eq!(had[sent..], has[sent..TS_PACKET_LEN]);
            had.copy_from_slice(&has[..TS_PACKET_LEN]);
        }
        // Nothing but the continuity counters of one video stream, and all by the same number.
        for (i, &(from, add)) in output.renumbered.iter().enumerate() {
            let to = output
                .renumbered
                .get(i + 1)
                .map_or(kept.len(), |next| next.0);
            assert!(from <= to && from.is_multiple_of(TS_PACKET_LEN) && add < 16);
            for at in (from..to).step_by(TS_PACKET_LEN) {
                if kept[at + 3] != output.bytes[at + 3] {
                    let pid = mpegts::ts_pid(&kept[at..]);
                    assert!(video_pids.contains(&pid));
                    assert_eq!(*renumbered_pid.get_or_insert(pid), pid);
                    let renumbered = kept[at + 3].wrapping_add(add) & 0x0f;
                    kept[at + 3] = kept[at + 3] & 0xf0 | renumbered;
                }
            }
        }
        for &at in &output.marked {
            assert!(at.is_multiple_of(TS_PACKET_LEN));
            kept[at + 5] |= 0x80;
        }
        assert_eq!(kept, output.bytes);
        if let Some(at) = output.rejoined {
            assert!(jump.is_some_and(|jump| index >= jump));
            assert!(at <= kept.len() && at.is_multiple_of(TS_PACKET_LEN));
        }
        let mut last = 0;
        for boundary in &output.boundaries {
            assert!(boundary.output_offset >= last && boundary.output_offset <= kept.len());
            assert!(boundary.output_offset.is_multiple_of(TS_PACKET_LEN));
            last = boundary.output_offset;
        }
        let skipped = was_skipping || filter.skipping() || !output.skipped.is_empty();
        assert!(skipped || kept.len() == output.consumed);
        pending.drain(..output.consumed);
    }
}

pub fn media_resync(data: &[u8]) {
    if data.len() > MAX_INPUT {
        return;
    }
    let whole = resync(data, MAX_INPUT);
    // Packet cuts, a one-byte prefix and arbitrary short chunks model read boundaries.
    let chunk_size = 1 + usize::from(data.first().copied().unwrap_or(0));
    assert_eq!(whole, resync(data, chunk_size));
    assert_eq!(whole, resync(data, TS_PACKET_LEN));
    repeats(data, MAX_INPUT, None);
    repeats(data, chunk_size, None);
    repeats(data, TS_PACKET_LEN, None);
    repeats(
        data,
        TS_PACKET_LEN,
        Some(usize::from(data.last().copied().unwrap_or(0))),
    );
    let mut clock = SelectedPcrClock::new();
    let mut selection = LiveAudioSelection::default();
    for packet in data.as_chunks::<TS_PACKET_LEN>().0 {
        let timing = mpegts::ts_timing(packet);
        assert!(timing.pid < 8192);
        assert!(timing.pcr.is_none_or(|value| value < (1 << 33)));
        clock.observe(timing);
        if timing.discontinuity {
            selection.reset();
        }
        if let Some(packet) = selection
            .observe(*packet)
            .packet
            .filter(|packet| selection.is_adts_access_point(packet))
        {
            assert_eq!(selection.tables().count(), 2);
            assert_eq!(packet[1] & 0xc0, 0x40);
            assert_ne!(packet[3] & 0x10, 0);
        }
        if let LayoutDecision::Supported(layout) = selection.layout() {
            assert_ne!(layout.video_pid, layout.pmt_pid);
            if let Some(audio) = layout.audio {
                assert_ne!(audio.pid, layout.video_pid);
                assert_ne!(audio.pid, layout.pmt_pid);
                assert_ne!(audio.codec, AudioCodec::Dts);
            }
        }
    }
    if let Some(elapsed) = clock.elapsed() {
        assert!(elapsed.as_secs() < (1 << 32) / 90_000 + 1);
    }
    if !whole.is_empty() {
        assert_eq!(gate(&whole, MAX_INPUT), gate(&whole, chunk_size));
        let parts = media::hls::segment(&whole, 1 + chunk_size % 16).unwrap();
        assert!(parts.iter().all(|part| mpegts::is_aligned(part)));
        assert_eq!(parts.concat(), whole);
    }
}

pub fn lists(data: &[u8]) {
    if data.len() > MAX_INPUT {
        return;
    }
    let Ok(input) = std::str::from_utf8(data) else {
        return;
    };
    if let Ok(parsed) = ::lists::parse(input) {
        assert!(parsed.channels.len() <= ::lists::MAX_ROWS);
        for c in &parsed.channels {
            assert!(c.id.bytes().all(|b| b.is_ascii_alphanumeric()));
            assert!(matches!(c.network.as_str(), "ace" | "tvbus"));
        }
        let output = ::lists::playlist("http://localhost", &parsed.channels);
        assert_eq!(output.lines().count(), 1 + 2 * parsed.channels.len());
        assert_eq!(::lists::parse(input).unwrap(), parsed);
    }
}
