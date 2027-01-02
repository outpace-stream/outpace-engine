use super::*;
use crate::config::HlsConfig;

fn pkg() -> Arc<HlsPackager> {
    HlsPackager::new(
        HlsConfig {
            segment_packets: 6,
            window_segments: 3,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        None,
    )
}

fn packets(n: usize) -> Vec<u8> {
    let mut v = vec![0u8; n * TS_PACKET];
    for k in 0..n {
        v[k * TS_PACKET] = 0x47;
        v[k * TS_PACKET + 3] = 0x10;
    }
    v
}

fn timed_pkg(duration_ms: u64) -> Arc<HlsPackager> {
    HlsPackager::new(
        HlsConfig {
            segment_packets: 100,
            window_segments: 6,
            segment_duration_ms: duration_ms,
            ..HlsConfig::default()
        },
        None,
    )
}

fn random_access_packet(marker: u8) -> Vec<u8> {
    let mut packet = packets(1);
    packet[1] = 0x40 | ((VIDEO_PID >> 8) as u8 & 0x1f);
    packet[2] = VIDEO_PID as u8;
    packet[3] = 0x30;
    packet[4] = 1;
    packet[5] = 0x40;
    packet[6] = marker;
    packet
}

fn with_pid(mut packet: Vec<u8>, pid: u16) -> Vec<u8> {
    packet[1] = (packet[1] & 0xe0) | ((pid >> 8) as u8 & 0x1f);
    packet[2] = pid as u8;
    packet
}

fn psi(pid: u16, section: &[u8]) -> Vec<u8> {
    let mut packet = vec![0xff; TS_PACKET];
    packet[0] = 0x47;
    packet[1] = 0x40 | ((pid >> 8) as u8 & 0x1f);
    packet[2] = pid as u8;
    packet[3] = 0x10;
    packet[4] = 0;
    packet[5..5 + section.len()].copy_from_slice(section);
    packet
}

fn pat(pmt_pid: u16) -> Vec<u8> {
    let section_length = 5 + 4 + 4;
    let mut section = vec![0x00, 0xb0, section_length as u8, 0x00, 0x01, 0xc1, 0, 0];
    section.extend_from_slice(&[
        0x00,
        0x01,
        0xe0 | ((pmt_pid >> 8) as u8 & 0x1f),
        pmt_pid as u8,
    ]);
    section.extend_from_slice(&[0; 4]);
    psi(0, &section)
}

fn pmt(pmt_pid: u16, video_pid: u16) -> Vec<u8> {
    let section_length = 5 + 4 + 5 + 4;
    let mut section = vec![0x02, 0xb0, section_length as u8, 0x00, 0x01, 0xc1, 0, 0];
    section.extend_from_slice(&[
        0xe0 | ((video_pid >> 8) as u8 & 0x1f),
        video_pid as u8,
        0xf0,
        0,
        0x1b,
        0xe0 | ((video_pid >> 8) as u8 & 0x1f),
        video_pid as u8,
        0xf0,
        0,
    ]);
    section.extend_from_slice(&[0; 4]);
    psi(pmt_pid, &section)
}

fn pcr_packet(pid: u16, pcr: u64, random_access: bool, discontinuity: bool, marker: u8) -> Vec<u8> {
    let mut packet = vec![0xff; TS_PACKET];
    packet[0] = 0x47;
    packet[1] = 0x40 | ((pid >> 8) as u8 & 0x1f);
    packet[2] = pid as u8;
    packet[3] = 0x30;
    packet[4] = 7;
    packet[5] = 0x10 | if random_access { 0x40 } else { 0 } | if discontinuity { 0x80 } else { 0 };
    packet[6] = (pcr >> 25) as u8;
    packet[7] = (pcr >> 17) as u8;
    packet[8] = (pcr >> 9) as u8;
    packet[9] = (pcr >> 1) as u8;
    packet[10] = ((pcr & 1) << 7) as u8 | 0x7e;
    packet[11] = 0;
    packet[12] = marker;
    packet
}

fn video_access_packet(pid: u16, pcr: u64) -> Vec<u8> {
    pcr_packet(pid, pcr, true, false, (pcr / 90_000) as u8)
}

fn mpeg2_pes_packet(pcr: u64, picture_type: u8) -> Vec<u8> {
    let mut packet = pcr_packet(VIDEO_PID, pcr, false, false, 0);
    let pes = [
        0,
        0,
        1,
        0xe0,
        0,
        0,
        0x80,
        0,
        0,
        0,
        0,
        1,
        0,
        0,
        ((picture_type & 7) << 3),
        0x55,
        0x66,
    ];
    packet[1] |= 0x40; // PUSI
    packet[12..12 + pes.len()].copy_from_slice(&pes);
    packet
}

fn mpeg2_b3_packet(pcr: u64) -> Vec<u8> {
    let mut packet = mpeg2_pes_packet(pcr, 1);
    packet[21..25].copy_from_slice(&[0, 0, 1, 0xb3]);
    packet
}

fn clean_pkg(segment_packets: usize) -> Arc<HlsPackager> {
    HlsPackager::new(
        HlsConfig {
            segment_packets,
            window_segments: 4,
            segment_duration_ms: 1000,
            startup_segments: 1,
            ..HlsConfig::default()
        },
        None,
    )
}

const PMT_PID: u16 = 0x0100;
const VIDEO_PID: u16 = 0x0101;
const AUDIO_PID: u16 = 0x0102;

fn feed_one_clean_segment(p: &HlsPackager) {
    feed_clean_run(p, 0, 1);
}

fn feed_clean_run(p: &HlsPackager, start_pcr: u64, segment_count: usize) {
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, start_pcr));
    for i in 1..=segment_count {
        p.feed(&video_access_packet(
            VIDEO_PID,
            start_pcr + i as u64 * 108_000,
        ));
    }
}

fn valid_crc(mut packet: Vec<u8>) -> Vec<u8> {
    let end = 5 + 3 + (((packet[6] & 15) as usize) << 8 | packet[7] as usize);
    let crc = media::mpegts::mpeg_crc32(&packet[5..end - 4]);
    packet[end - 4..end].copy_from_slice(&crc.to_be_bytes());
    packet
}

fn audio_pmt(types: &[u8], pcr_pid: u16) -> Vec<u8> {
    let mut section = vec![
        2,
        0xb0,
        0,
        0,
        1,
        0xc1,
        0,
        0,
        0xe0 | (pcr_pid >> 8) as u8,
        pcr_pid as u8,
        0xf0,
        0,
        0x1b,
        0xe1,
        1,
        0xf0,
        0,
    ];
    for (i, ty) in types.iter().enumerate() {
        section.extend_from_slice(&[*ty, 0xe1, 2 + i as u8, 0xf0, 0]);
    }
    section.extend_from_slice(&[0; 4]);
    section[2] = (section.len() - 3) as u8;
    valid_crc(psi(PMT_PID, &section))
}

#[test]
fn aac_only_live_hls_starts_and_retains_a_bounded_window() {
    // A synthesized 440 Hz tone encoded as ADTS AAC, with recurring PAT, PMT and PCR.
    let input = include_bytes!("../../../../tests/vectors/media/aac-only.ts");
    let config = HlsConfig {
        segment_duration_ms: 500,
        segment_packets: 96,
        window_segments: 3,
        startup_segments: 2,
        ..HlsConfig::default()
    };
    let p = HlsPackager::new(config, None);
    for chunk in input.chunks(1024) {
        p.feed(chunk);
    }

    assert!(p.is_ready(), "AAC-only input should complete startup");
    let playlist = p.playlist_with_segment_prefix("segment/");
    assert_eq!(playlist.matches("#EXTINF:").count(), config.window_segments);
    assert!(!playlist.contains("#EXT-X-ENDLIST"));

    let st = p.state.lock().unwrap();
    assert!(st.media_seq > 0, "old segments should be evicted");
    assert_eq!(st.segments.len(), config.window_segments);
    assert!(st.cur.len() <= p.max_segment_bytes);
    for segment in &st.segments {
        assert!(segment.bytes.len() <= p.max_segment_bytes);
        let (packets, tail) = segment.bytes.as_chunks::<TS_PACKET>();
        assert!(tail.is_empty());
        assert_eq!(
            packets[..3]
                .iter()
                .map(|pkt| ts_pid(pkt))
                .collect::<Vec<_>>(),
            [0, 0x1000, 0x100]
        );
        assert_ne!(packets[2][1] & 0x40, 0, "segment starts at an AAC PES");
        assert!(packets.iter().any(|packet| ts_timing(packet).pcr.is_some()));
    }
}

#[test]
fn aac_only_ceiling_uses_pes_lookahead_and_video_remap_waits_for_keyframe() {
    let p = clean_pkg(3);
    let aac_pes = |pcr| {
        let mut packet = pcr_packet(AUDIO_PID, pcr, false, false, 0);
        packet[12..16].copy_from_slice(&[0, 0, 1, 0xc0]);
        packet
    };
    let mut aac_only_pmt = pmt(PMT_PID, AUDIO_PID);
    aac_only_pmt[17] = 0x0f; // replace the sole stream type with ADTS AAC
    p.feed(&valid_crc(pat(PMT_PID)));
    p.feed(&valid_crc(aac_only_pmt));
    p.feed(&aac_pes(0));
    p.feed(&aac_pes(90_000));
    assert_eq!(
        p.segment(0).expect("first AAC segment").len(),
        3 * TS_PACKET
    );

    p.feed(&audio_pmt(&[0x0f], AUDIO_PID));
    p.feed(&aac_pes(180_000));
    p.feed(&aac_pes(270_000));
    assert!(p.state.lock().unwrap().awaiting_access_point);
    assert!(p.segment(1).is_none());

    p.feed(&random_access_packet(1));
    assert!(!p.state.lock().unwrap().awaiting_access_point);
    let st = p.state.lock().unwrap();
    assert_eq!(ts_pid(&st.cur[2 * TS_PACKET..]), VIDEO_PID);
}

#[test]
fn live_hls_prefers_first_adts_and_removes_competing_audio() {
    for types in [&[0x03, 0x0f, 0x0f][..], &[0x0f, 0x04, 0x11][..]] {
        let p = timed_pkg(1000);
        p.feed(&valid_crc(pat(PMT_PID)));
        p.feed(&audio_pmt(types, VIDEO_PID));
        p.feed(&video_access_packet(VIDEO_PID, 0));
        for i in 0..3 {
            p.feed(&with_pid(packets(1), AUDIO_PID + i));
        }
        p.feed(&audio_pmt(types, VIDEO_PID));
        p.feed(&video_access_packet(VIDEO_PID, 108_000));
        let seg = p.segment(0).unwrap();
        let selected = AUDIO_PID + types.iter().position(|ty| *ty == 0x0f).unwrap() as u16;
        for i in 0..3 {
            assert_eq!(
                seg.as_chunks::<TS_PACKET>()
                    .0
                    .iter()
                    .map(|packet| packet.as_slice())
                    .any(|pkt| ts_pid(pkt) == AUDIO_PID + i),
                AUDIO_PID + i == selected,
                "competing audio leaked"
            );
        }
        for pkt in seg
            .as_chunks::<TS_PACKET>()
            .0
            .iter()
            .map(|packet| packet.as_slice())
            .filter(|pkt| ts_pid(pkt) == PMT_PID)
        {
            let end = 8 + pkt[7] as usize;
            assert_eq!(media::mpegts::mpeg_crc32(&pkt[5..end]), 0);
            assert_eq!(pkt[7], 23); // fixed PMT + video + one audio + CRC
        }
    }
}

/// The AAC copy worker opens a generation from its selector's (rewritten) tables and then
/// publishes one packet per source packet. Model both ways of publishing over three AAC
/// tracks and two GOPs, and return each segment's PIDs.
fn copy_path_segments(forward_selector_output: bool) -> Vec<Vec<u16>> {
    use media::audio::LiveAudioSelection;
    let raw_pat: [u8; TS_PACKET] = valid_crc(pat(PMT_PID)).try_into().unwrap();
    let raw_pmt: [u8; TS_PACKET] = audio_pmt(&[0x0f, 0x0f, 0x0f], VIDEO_PID)
        .try_into()
        .unwrap();
    let mut selector = LiveAudioSelection::default();
    selector.observe(raw_pat);
    selector.observe(raw_pmt);
    let p = timed_pkg(1000);
    for table in selector.tables() {
        p.feed(table);
    }
    let mut publish = |packet: Vec<u8>| {
        let packet: [u8; TS_PACKET] = packet.try_into().unwrap();
        let selected = selector.observe(packet);
        if forward_selector_output {
            if let Some(output) = crate::hls_audio::copy_output(selected) {
                p.feed(&output);
            }
        } else {
            p.feed(&packet); // what the copy path used to publish
        }
    };
    publish(video_access_packet(VIDEO_PID, 0));
    for gop in 1..=3u64 {
        for track in 0..3 {
            publish(with_pid(packets(1), AUDIO_PID + track));
        }
        publish(raw_pmt.to_vec()); // ordinary PSI repetition
        publish(video_access_packet(VIDEO_PID, gop * 108_000));
    }
    let mut segments = Vec::new();
    while let Some(seg) = p.segment(segments.len() as u64) {
        segments.push(
            seg.as_chunks::<TS_PACKET>()
                .0
                .iter()
                .map(|k| ts_pid(k))
                .collect(),
        );
    }
    segments
}

#[test]
fn aac_copy_path_keeps_every_gop_and_only_the_selected_audio() {
    let fixed = copy_path_segments(true);
    let raw = copy_path_segments(false);
    assert_eq!(fixed.len(), 3, "one segment per completed GOP: {fixed:?}");
    assert!(
        raw.len() < fixed.len(),
        "raw PSI repetition after a rewritten opening discards a run: {raw:?}"
    );
    for segment in &fixed {
        assert!(
            segment.contains(&AUDIO_PID),
            "selected track missing: {fixed:?}"
        );
        assert!(
            !segment.contains(&(AUDIO_PID + 1)) && !segment.contains(&(AUDIO_PID + 2)),
            "unselected audio leaked: {fixed:?}"
        );
    }
}

#[test]
fn live_hls_without_adts_preserves_audio_and_tables() {
    let p = timed_pkg(1000);
    let table = audio_pmt(&[0x03, 0x11, 0x06], VIDEO_PID);
    p.feed(&valid_crc(pat(PMT_PID)));
    p.feed(&table);
    p.feed(&video_access_packet(VIDEO_PID, 0));
    for i in 0..3 {
        p.feed(&with_pid(packets(1), AUDIO_PID + i));
    }
    p.feed(&video_access_packet(VIDEO_PID, 108_000));
    let seg = p.segment(0).unwrap();
    assert_eq!(&seg[TS_PACKET..2 * TS_PACKET], &table);
    for i in 0..3 {
        assert!(seg
            .as_chunks::<TS_PACKET>()
            .0
            .iter()
            .map(|packet| packet.as_slice())
            .any(|pkt| ts_pid(pkt) == AUDIO_PID + i));
    }
}

#[test]
fn live_hls_retains_removed_audio_pcr_without_pes_and_uses_declared_clock() {
    let p = timed_pkg(1000);
    p.feed(&valid_crc(pat(PMT_PID)));
    p.feed(&audio_pmt(&[0x03, 0x0f], AUDIO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 900_000));
    p.feed(&pcr_packet(AUDIO_PID, 0, false, false, 0x55));
    p.feed(&pcr_packet(AUDIO_PID, 108_000, false, false, 0x56));
    p.feed(&video_access_packet(VIDEO_PID, 1)); // unrelated backwards clock
    let seg = p.segment(0).expect("declared audio PCR controls boundary");
    let clock = seg
        .as_chunks::<TS_PACKET>()
        .0
        .iter()
        .map(|packet| packet.as_slice())
        .find(|pkt| ts_pid(pkt) == AUDIO_PID)
        .unwrap();
    assert_eq!(clock[3] & 0x30, 0x20);
    assert_eq!(clock[4], 183);
    assert_eq!(clock[1] & 0x40, 0);
    assert!(clock[12..].iter().all(|byte| *byte == 0xff));
}

#[test]
fn live_hls_pat_transport_switch_requires_fresh_prefix_and_discontinuity() {
    let p = timed_pkg(1000);
    let old_pat = valid_crc(pat(PMT_PID));
    p.feed(&old_pat);
    p.feed(&audio_pmt(&[3, 15], VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 0));
    p.feed(&with_pid(packets(1), 777));
    let mut version_repeat = old_pat.clone();
    version_repeat[10] = 0xc7;
    p.feed(&valid_crc(version_repeat.clone()));
    assert!(!p.state.lock().unwrap().awaiting_access_point);
    let mut switched = version_repeat;
    switched[9] = 2;
    let switched = valid_crc(switched);
    p.feed(&switched);
    {
        let st = p.state.lock().unwrap();
        assert!(st.awaiting_access_point);
        assert!(st.access.table_prefix().is_none());
    }
    p.feed(&video_access_packet(VIDEO_PID, 108_000));
    assert!(p.segment(0).is_none()); // no old PMT may unlock the new transport
    let fresh = audio_pmt(&[3, 0x11], VIDEO_PID);
    p.feed(&fresh);
    p.feed(&video_access_packet(VIDEO_PID, 216_000));
    let audio = with_pid(packets(1), AUDIO_PID);
    p.feed(&audio);
    p.feed(&video_access_packet(VIDEO_PID, 324_000));
    let segment = p.segment(0).unwrap();
    assert_eq!(&segment[..TS_PACKET], switched.as_slice());
    assert_eq!(&segment[TS_PACKET..TS_PACKET * 2], fresh.as_slice());
    assert!(segment
        .as_chunks::<TS_PACKET>()
        .0
        .iter()
        .map(|packet| packet.as_slice())
        .any(|pkt| pkt == audio));
    assert!(!segment
        .as_chunks::<TS_PACKET>()
        .0
        .iter()
        .map(|packet| packet.as_slice())
        .any(|pkt| ts_pid(pkt) == 777));
    assert!(p.playlist("synthetic").contains("#EXT-X-DISCONTINUITY"));
}

#[test]
fn live_hls_losing_adts_restores_original_prefix_and_marks_fresh_run() {
    let p = timed_pkg(1000);
    let pat = valid_crc(pat(PMT_PID));
    p.feed(&pat);
    p.feed(&audio_pmt(&[3, 15], VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 0));
    p.feed(&with_pid(packets(1), 777));
    let mut plain = audio_pmt(&[3, 0x11, 6], VIDEO_PID);
    plain[10] = 0xc1 | (17 << 1);
    let plain = valid_crc(plain);
    let mut original = vec![0xff; TS_PACKET];
    original[..4].copy_from_slice(&plain[..4]);
    original[3] = 0x39;
    original[4] = 2;
    original[5] = 0;
    original[7..].copy_from_slice(&plain[4..TS_PACKET - 3]);
    p.feed(&original);
    p.feed(&video_access_packet(VIDEO_PID, 108_000));
    p.feed(&original); // upstream repetition must remain unchanged too
    for i in 0..3 {
        p.feed(&with_pid(packets(1), AUDIO_PID + i));
    }
    p.feed(&video_access_packet(VIDEO_PID, 216_000));
    let segment = p.segment(0).unwrap();
    assert_eq!(&segment[..TS_PACKET], pat.as_slice());
    assert_eq!(&segment[TS_PACKET..TS_PACKET * 2], original.as_slice());
    let pmts: Vec<_> = segment
        .as_chunks::<TS_PACKET>()
        .0
        .iter()
        .map(|packet| packet.as_slice())
        .filter(|pkt| ts_pid(pkt) == PMT_PID)
        .collect();
    assert_eq!(pmts.len(), 2);
    assert!(pmts.iter().all(|pkt| *pkt == original));
    for i in 0..3 {
        assert!(segment
            .as_chunks::<TS_PACKET>()
            .0
            .iter()
            .map(|packet| packet.as_slice())
            .any(|pkt| ts_pid(pkt) == AUDIO_PID + i));
    }
    assert!(!segment
        .as_chunks::<TS_PACKET>()
        .0
        .iter()
        .map(|packet| packet.as_slice())
        .any(|pkt| ts_pid(pkt) == 777));
    assert!(p.playlist("synthetic").contains("#EXT-X-DISCONTINUITY"));
}

#[test]
fn live_hls_table_change_discards_unfinished_run() {
    let p = timed_pkg(1000);
    p.feed(&valid_crc(pat(PMT_PID)));
    p.feed(&audio_pmt(&[0x03, 0x0f], VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 0));
    p.feed(&with_pid(packets(1), 777));
    p.feed(&audio_pmt(&[0x0f, 0x03], VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 108_000));
    p.feed(&video_access_packet(VIDEO_PID, 216_000));
    let seg = p.segment(0).unwrap();
    assert!(!seg
        .as_chunks::<TS_PACKET>()
        .0
        .iter()
        .map(|packet| packet.as_slice())
        .any(|pkt| ts_pid(pkt) == 777));
    assert!(p.playlist("synthetic").contains("#EXT-X-DISCONTINUITY"));
}

#[test]
fn live_hls_late_validated_selection_discards_old_audio_and_cached_tables() {
    let p = timed_pkg(1000);
    p.feed(&pat(PMT_PID)); // legacy non-validated video metadata
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 0));
    p.feed(&with_pid(packets(1), AUDIO_PID));
    p.feed(&valid_crc(pat(PMT_PID)));
    p.feed(&audio_pmt(&[3, 15], VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 108_000));
    p.feed(&video_access_packet(VIDEO_PID, 216_000));
    let seg = p.segment(0).unwrap();
    assert!(!seg
        .as_chunks::<TS_PACKET>()
        .0
        .iter()
        .map(|packet| packet.as_slice())
        .any(|pkt| ts_pid(pkt) == AUDIO_PID));
    assert!(p.playlist("synthetic").contains("#EXT-X-DISCONTINUITY"));
}

#[test]
fn live_hls_selection_filters_ceiling_lookahead_and_counts_prefix_pmt_continuity() {
    let p = clean_pkg(4);
    let table = audio_pmt(&[3, 15], VIDEO_PID);
    p.feed(&valid_crc(pat(PMT_PID)));
    p.feed(&table);
    p.feed(&video_access_packet(VIDEO_PID, 0));
    p.feed(&table); // fills ceiling with a repeated PMT
    p.feed(&with_pid(packets(1), AUDIO_PID)); // must not force a ceiling cut
    p.feed(&video_access_packet(VIDEO_PID, 108_000));
    p.feed(&table);
    p.feed(&video_access_packet(VIDEO_PID, 216_000));
    let mut counters = Vec::new();
    for seq in 0..2 {
        let seg = p.segment(seq).unwrap();
        assert!(seg.len() <= 4 * TS_PACKET);
        assert!(!seg
            .as_chunks::<TS_PACKET>()
            .0
            .iter()
            .map(|packet| packet.as_slice())
            .any(|pkt| ts_pid(pkt) == AUDIO_PID));
        for pkt in seg
            .as_chunks::<TS_PACKET>()
            .0
            .iter()
            .map(|packet| packet.as_slice())
            .filter(|pkt| ts_pid(pkt) == PMT_PID)
        {
            counters.push(pkt[3] & 15);
            assert_eq!(media::mpegts::mpeg_crc32(&pkt[5..8 + pkt[7] as usize]), 0);
        }
    }
    assert_eq!(counters, vec![0, 1, 2, 3]);
}

#[test]
fn live_hls_gap_and_lag_clear_selection_and_partial_source_packet() {
    for lag in [false, true] {
        let p = timed_pkg(1000);
        p.feed(&valid_crc(pat(PMT_PID)));
        p.feed(&audio_pmt(&[3, 15], VIDEO_PID));
        p.feed(&video_access_packet(VIDEO_PID, 0));
        p.feed(&audio_pmt(&[3, 15], VIDEO_PID)[..37]);
        if lag {
            p.receiver_lag();
        } else {
            p.discontinuity();
        }
        p.feed(&valid_crc(pat(PMT_PID)));
        p.feed(&audio_pmt(&[0x11, 3], VIDEO_PID)); // no ADTS: old filter must be gone
        p.feed(&video_access_packet(VIDEO_PID, 900_000));
        p.feed(&with_pid(packets(1), AUDIO_PID));
        p.feed(&video_access_packet(VIDEO_PID, 1_008_000));
        let seg = p.segment(0).unwrap();
        assert!(seg
            .as_chunks::<TS_PACKET>()
            .0
            .iter()
            .map(|packet| packet.as_slice())
            .any(|pkt| ts_pid(pkt) == AUDIO_PID));
        assert!(p.playlist("synthetic").contains("#EXT-X-DISCONTINUITY"));
    }
}

#[test]
fn live_hls_excluded_audio_discontinuity_is_processed_before_filtering() {
    let p = timed_pkg(1000);
    p.feed(&valid_crc(pat(PMT_PID)));
    p.feed(&audio_pmt(&[3, 15], VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 0));
    p.feed(&with_pid(packets(1), 777));
    p.feed(&pcr_packet(AUDIO_PID, 0, false, true, 0));
    p.feed(&valid_crc(pat(PMT_PID)));
    p.feed(&audio_pmt(&[3, 15], VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 900_000));
    p.feed(&video_access_packet(VIDEO_PID, 1_008_000));
    let seg = p.segment(0).unwrap();
    assert!(!seg
        .as_chunks::<TS_PACKET>()
        .0
        .iter()
        .map(|packet| packet.as_slice())
        .any(|pkt| ts_pid(pkt) == 777));
    assert!(p.playlist("synthetic").contains("#EXT-X-DISCONTINUITY"));
}

#[test]
fn clean_first_segment_discards_partial_gop_and_starts_with_tables_and_video_access() {
    let p = clean_pkg(12);
    let partial_gop_packet = with_pid(packets(1), VIDEO_PID);
    let pat = pat(PMT_PID);
    let pmt = pmt(PMT_PID, VIDEO_PID);
    let first_access = video_access_packet(VIDEO_PID, 0);

    p.feed(&partial_gop_packet);
    p.feed(&pat);
    p.feed(&pmt);
    p.feed(&first_access);
    p.feed(&pcr_packet(VIDEO_PID, 45_000, false, false, 7));
    p.feed(&video_access_packet(VIDEO_PID, 108_000));

    let segment = p.segment(0).expect("first clean segment");
    assert_eq!(&segment[..TS_PACKET], &pat);
    assert_eq!(&segment[TS_PACKET..TS_PACKET * 2], &pmt);
    assert_eq!(&segment[TS_PACKET * 2..TS_PACKET * 3], &first_access);
    assert!(!segment
        .windows(TS_PACKET)
        .any(|packet| packet == partial_gop_packet));
}

#[test]
fn clean_subsequent_segment_repeats_tables_and_ignores_non_video_random_access() {
    let p = clean_pkg(12);
    let pat = pat(PMT_PID);
    let pmt = pmt(PMT_PID, VIDEO_PID);
    let non_video_access = pcr_packet(AUDIO_PID, 108_000, true, false, 8);
    let second_access = video_access_packet(VIDEO_PID, 216_000);

    p.feed(&pat);
    p.feed(&pmt);
    p.feed(&video_access_packet(VIDEO_PID, 0));
    p.feed(&pcr_packet(VIDEO_PID, 108_000, false, false, 7));
    p.feed(&non_video_access);
    p.feed(&second_access);
    p.feed(&pcr_packet(VIDEO_PID, 270_000, false, false, 9));
    p.feed(&video_access_packet(VIDEO_PID, 324_000));

    let first = p.segment(0).expect("first clean segment");
    assert!(first
        .as_chunks::<TS_PACKET>()
        .0
        .iter()
        .map(|packet| packet.as_slice())
        .any(|packet| packet == non_video_access));
    let second = p.segment(1).expect("second clean segment");
    assert_eq!(&second[..TS_PACKET], &pat);
    assert_eq!(&second[TS_PACKET..TS_PACKET * 2], &pmt);
    assert_eq!(&second[TS_PACKET * 2..TS_PACKET * 3], &second_access);
}

#[test]
fn clean_discontinuity_requires_fresh_tables_before_restarting() {
    let p = clean_pkg(12);
    let stale_access = video_access_packet(VIDEO_PID, 0);
    let fresh_pat = pat(PMT_PID);
    let fresh_pmt = pmt(PMT_PID, VIDEO_PID);
    let fresh_access = video_access_packet(VIDEO_PID, 90_000);

    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 0));
    p.discontinuity();
    p.feed(&stale_access);
    p.feed(&fresh_pat);
    p.feed(&fresh_pmt);
    p.feed(&fresh_access);
    p.feed(&video_access_packet(VIDEO_PID, 198_000));

    let segment = p.segment(0).expect("first post-gap clean segment");
    assert_eq!(&segment[..TS_PACKET], &fresh_pat);
    assert_eq!(&segment[TS_PACKET..TS_PACKET * 2], &fresh_pmt);
    assert_eq!(&segment[TS_PACKET * 2..TS_PACKET * 3], &fresh_access);
    assert!(!segment
        .as_chunks::<TS_PACKET>()
        .0
        .iter()
        .map(|packet| packet.as_slice())
        .any(|packet| packet == stale_access));
}

#[test]
fn source_event_then_marked_resumed_access_starts_the_post_gap_segment() {
    let p = clean_pkg(12);
    let fresh_pat = pat(PMT_PID);
    let fresh_pmt = pmt(PMT_PID, VIDEO_PID);
    let marked_access = pcr_packet(VIDEO_PID, 900_000, true, true, 7);

    feed_one_clean_segment(&p);
    p.discontinuity();
    p.feed(&fresh_pat);
    p.feed(&fresh_pmt);
    p.feed(&marked_access);
    p.feed(&video_access_packet(VIDEO_PID, 1_008_000));

    let segment = p.segment(1).expect(
            "the source event and its in-band marker describe one boundary, so the marked access point must be consumed",
        );
    assert_eq!(&segment[..TS_PACKET], &fresh_pat);
    assert_eq!(&segment[TS_PACKET..TS_PACKET * 2], &fresh_pmt);
    assert_eq!(&segment[TS_PACKET * 2..TS_PACKET * 3], &marked_access);
    assert_eq!(
        p.playlist("event-marker")
            .matches("#EXT-X-DISCONTINUITY\n")
            .count(),
        1
    );
}

#[test]
fn unmarked_resumed_access_closes_source_marker_dedup_window() {
    let p = clean_pkg(12);
    let first_pat = pat(PMT_PID);
    let first_pmt = pmt(PMT_PID, VIDEO_PID);
    let unmarked_resume = video_access_packet(VIDEO_PID, 900_000);
    let genuine_marker = pcr_packet(VIDEO_PID, 2_000_000, true, true, 8);
    let second_pat = pat(PMT_PID);
    let second_pmt = pmt(PMT_PID, VIDEO_PID);
    let post_marker_access = video_access_packet(VIDEO_PID, 2_100_000);

    feed_one_clean_segment(&p);
    p.discontinuity();
    p.feed(&first_pat);
    p.feed(&first_pmt);
    p.feed(&unmarked_resume);
    p.feed(&video_access_packet(VIDEO_PID, 1_008_000));

    p.feed(&genuine_marker);
    p.feed(&second_pat);
    p.feed(&second_pmt);
    p.feed(&post_marker_access);
    p.feed(&video_access_packet(VIDEO_PID, 2_208_000));

    let segment = p
        .segment(2)
        .expect("the later genuine marker must start another clean segment");
    assert_eq!(&segment[..TS_PACKET], &second_pat);
    assert_eq!(&segment[TS_PACKET..TS_PACKET * 2], &second_pmt);
    assert_eq!(&segment[TS_PACKET * 2..TS_PACKET * 3], &post_marker_access);
    assert!(!segment
        .as_chunks::<TS_PACKET>()
        .0
        .iter()
        .map(|packet| packet.as_slice())
        .any(|packet| packet == genuine_marker));
    assert_eq!(
        p.playlist("unmarked-resume")
            .matches("#EXT-X-DISCONTINUITY\n")
            .count(),
        2
    );
}

#[test]
fn clean_hard_ceiling_discards_incomplete_run_and_restarts_at_next_access_point() {
    let p = clean_pkg(5);
    let pat = pat(PMT_PID);
    let pmt = pmt(PMT_PID, VIDEO_PID);

    p.feed(&pat);
    p.feed(&pmt);
    p.feed(&video_access_packet(VIDEO_PID, 0));
    p.feed(&pcr_packet(VIDEO_PID, 9_000, false, false, 1));
    p.feed(&pcr_packet(VIDEO_PID, 18_000, false, false, 2));
    p.feed(&pcr_packet(VIDEO_PID, 27_000, false, false, 3));

    assert!(p.segment(0).is_none());
    assert!(p.state.lock().unwrap().cur.is_empty());

    let restarted_access = video_access_packet(VIDEO_PID, 108_000);
    p.feed(&restarted_access);
    p.feed(&video_access_packet(VIDEO_PID, 216_000));

    let segment = p.segment(0).expect("clean segment after ceiling reset");
    assert_eq!(segment.len(), 3 * TS_PACKET);
    assert_eq!(&segment[..TS_PACKET], &pat);
    assert_eq!(&segment[TS_PACKET..TS_PACKET * 2], &pmt);
    assert_eq!(&segment[TS_PACKET * 2..], &restarted_access);
    assert!(p.playlist("ceiling").contains("#EXT-X-DISCONTINUITY"));
    let st = p.state.lock().unwrap();
    assert!(st.cur.len() <= p.max_segment_bytes);
    assert!(st
        .segments
        .iter()
        .all(|segment| segment.bytes.len() <= p.max_segment_bytes));
}

#[test]
fn hard_ceiling_before_target_cuts_at_last_buffered_access_point() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 13,
            segment_duration_ms: 5000,
            startup_segments: 2,
            ..HlsConfig::default()
        },
        None,
    );
    let history_bytes = 16 * 1024;
    p.state.lock().unwrap().history = HistoryStore::new(
        HlsHistoryConfig {
            max_seconds: 60,
            max_bytes: history_bytes,
            global_max_bytes: history_bytes,
        },
        HistoryBudget::new(history_bytes),
    );

    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    // Keyframes arrive once a second. Each ceiling hit falls between keyframes with
    // two usable boundaries buffered, well before the five-second target.
    let packets: Vec<_> = (0..20)
        .map(|i| pcr_packet(VIDEO_PID, i * 22_500, i % 4 == 0, false, i as u8))
        .collect();
    for packet in &packets {
        p.feed(packet);
    }

    let playlist = p.playlist_snapshot("/segments", false).unwrap();
    assert_eq!(playlist.matches("#EXTINF:2.000,").count(), 2);
    assert!(!playlist.contains("#EXT-X-DISCONTINUITY"));
    for (seq, expected_media) in packets[..16].as_chunks::<8>().0.iter().enumerate() {
        let segment = p.segment(seq as u64).unwrap();
        assert!(segment.len() <= p.max_segment_bytes);
        assert_eq!(segment[2 * TS_PACKET..], expected_media.concat());
    }
    let replay = p.prepare_history(Duration::from_secs(1)).unwrap();
    assert_eq!(replay.first_seq, 1);
    assert_eq!(
        p.history_segment(&replay, 1).unwrap(),
        p.segment(1).unwrap()
    );
    assert!(p.state.lock().unwrap().cur.len() <= p.max_segment_bytes);
}

#[test]
fn early_ceiling_preserves_lookahead_access_point_without_pcr_for_the_next_cut() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 8,
            segment_duration_ms: 5000,
            startup_segments: 1,
            ..HlsConfig::default()
        },
        None,
    );
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    let mut packets: Vec<_> = (0..=10)
        .map(|i| {
            pcr_packet(
                VIDEO_PID,
                i * 22_500,
                matches!(i, 0 | 4 | 6),
                false,
                i as u8,
            )
        })
        .collect();
    // Packet 6 is the first ceiling's lookahead. Its access point uses packet 5's PCR.
    packets[6][5] &= !0x10;
    for packet in &packets {
        p.feed(packet);
    }

    assert_eq!(
        p.segment(0).unwrap()[2 * TS_PACKET..],
        packets[..4].concat()
    );
    assert_eq!(
        p.segment(1).unwrap()[2 * TS_PACKET..],
        packets[4..6].concat()
    );
    let playlist = p.playlist_snapshot("/segments", false).unwrap();
    assert!(playlist.contains("#EXTINF:1.000,"));
    assert!(playlist.contains("#EXTINF:0.250,"));
}

#[test]
fn hard_ceiling_emits_oversized_segment_instead_of_stalling_on_peaky_gop() {
    // A peaky / long-GOP stream can fill the byte ceiling after a full target duration has
    // elapsed but before the next keyframe arrives. Discarding the run there stalls the
    // playlist (the #137 4K-HEVC bug); instead the packager emits the ceiling-full segment
    // and continues. The forced cut is not a transport discontinuity, so no
    // #EXT-X-DISCONTINUITY is introduced.
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 5,
            window_segments: 4,
            segment_duration_ms: 100,
            ..HlsConfig::default()
        },
        None,
    );
    let pat = pat(PMT_PID);
    let pmt = pmt(PMT_PID, VIDEO_PID);
    p.feed(&pat);
    p.feed(&pmt);
    p.feed(&video_access_packet(VIDEO_PID, 0));
    p.feed(&pcr_packet(VIDEO_PID, 45_000, false, false, 1));
    p.feed(&pcr_packet(VIDEO_PID, 90_000, false, false, 2));
    // Ceiling is full; this packet arrives past the target duration with no keyframe.
    p.feed(&pcr_packet(VIDEO_PID, 135_000, false, false, 3));

    let segment = p
        .segment(0)
        .expect("ceiling-full segment is emitted, not discarded");
    assert_eq!(segment.len(), 5 * TS_PACKET);
    assert_eq!(&segment[..TS_PACKET], &pat);
    assert_eq!(&segment[TS_PACKET..TS_PACKET * 2], &pmt);
    assert!(!p.playlist("peaky").contains("#EXT-X-DISCONTINUITY"));
}

#[test]
fn history_seek_never_starts_at_a_forced_mid_gop_continuation() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 5,
            window_segments: 4,
            segment_duration_ms: 100,
            ..HlsConfig::default()
        },
        None,
    );
    let budget = HistoryBudget::new(8192);
    p.state.lock().unwrap().history = HistoryStore::new(
        HlsHistoryConfig {
            max_seconds: 600,
            max_bytes: 8192,
            global_max_bytes: 8192,
        },
        budget.clone(),
    );
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 0));
    // Fill the ceiling and keep going without another keyframe: each later segment is a
    // forced continuation that starts mid-GOP.
    for i in 1..7 {
        p.feed(&pcr_packet(VIDEO_PID, i * 45_000, false, false, i as u8));
    }
    let view = p.prepare_history(Duration::from_millis(100)).unwrap();
    assert_eq!(view.first_seq, 0, "a seek rewinds to the decodable entry");
    assert_eq!(view.last_seq, 1);
    assert_eq!(p.history_segment(&view, 0).unwrap(), p.segment(0).unwrap());
    let replay = p.history_playlist(&view, "/replay").unwrap();
    assert!(replay.contains("/replay/0.ts\n") && replay.contains("/replay/1.ts\n"));
    assert!(replay.ends_with("#EXT-X-ENDLIST\n"));

    // Lose the only independent entry under the byte budget. The retained continuations
    // still play live, but none of them may become a replay start.
    for i in 7..60 {
        p.feed(&pcr_packet(VIDEO_PID, i * 45_000, false, false, i as u8));
    }
    let status = p.history_status();
    assert!(status.first_seq.unwrap() > 0);
    assert_eq!(status.seekable_start_ms, None);
    assert!(status.retained_bytes <= 8192 && budget.used() == status.retained_bytes);
    assert_eq!(
        p.prepare_history(Duration::from_millis(100)),
        Err(HlsHistoryError::Unavailable)
    );
    assert_eq!(p.history_segment(&view, 0), Err(HlsHistoryError::Gone));
    drop(p);
    assert_eq!(
        budget.used(),
        0,
        "dropping the packager releases its history"
    );
}

#[test]
fn history_is_disabled_by_default_and_retains_nothing() {
    let p = clean_pkg(5);
    feed_clean_run(&p, 0, 3);
    let status = p.history_status();
    assert!(!status.enabled);
    assert_eq!(status.retained_bytes, 0);
    assert_eq!(
        p.prepare_history(Duration::from_secs(1)),
        Err(HlsHistoryError::Disabled)
    );
}

#[test]
fn video_with_neither_idr_nor_random_access_flag_segments_at_its_i_pictures() {
    // PES header, then delimiter, SPS and a non-IDR slice.
    let unit = |pcr, primary_pic_type: u8| {
        let mut packet = pcr_packet(VIDEO_PID, pcr, false, false, 0);
        let mut pes = vec![0, 0, 1, 0xe0, 0, 0, 0x80, 0, 0];
        pes.extend_from_slice(&[0, 0, 1, 0x09, primary_pic_type << 5 | 0x10]);
        pes.extend_from_slice(&[0, 0, 1, 0x67, 0x42, 0x00, 0x1e, 0, 0, 1, 0x41, 0x88]);
        packet[12..12 + pes.len()].copy_from_slice(&pes);
        packet
    };
    let p = clean_pkg(100);
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&unit(0, 1));
    assert!(p.state.lock().unwrap().awaiting_access_point);
    let first = unit(0, 0);
    p.feed(&first);
    p.feed(&unit(45_000, 1));
    assert!(p.segment(0).is_none());
    p.feed(&unit(108_000, 0));
    let segment = p
        .segment(0)
        .expect("a segment that ends at the second I picture");
    assert_eq!(segment.len(), 4 * TS_PACKET, "tables, I picture, P picture");
    assert_eq!(&segment[2 * TS_PACKET..3 * TS_PACKET], &first);
}

#[test]
fn clean_three_packet_ceiling_uses_next_access_point_as_boundary_lookahead() {
    let p = clean_pkg(3);
    let pat = pat(PMT_PID);
    let pmt = pmt(PMT_PID, VIDEO_PID);
    let first_access = video_access_packet(VIDEO_PID, 0);

    p.feed(&pat);
    p.feed(&pmt);
    p.feed(&first_access);
    let boundary = video_access_packet(VIDEO_PID, 108_000);
    p.feed(&boundary[..100]);
    assert!(p.segment(0).is_none());
    assert_eq!(p.state.lock().unwrap().cur.len(), 3 * TS_PACKET);
    p.feed(&boundary[100..]);

    let segment = p.segment(0).expect("three-packet clean segment");
    assert_eq!(segment.len(), 3 * TS_PACKET);
    assert_eq!(&segment[..TS_PACKET], &pat);
    assert_eq!(&segment[TS_PACKET..TS_PACKET * 2], &pmt);
    assert_eq!(&segment[TS_PACKET * 2..], &first_access);
    let st = p.state.lock().unwrap();
    assert!(st.cur.len() <= 3 * TS_PACKET);
    assert!(st
        .segments
        .iter()
        .all(|segment| segment.bytes.len() <= 3 * TS_PACKET));
}

#[test]
fn payload_only_packet_fixtures_have_valid_afc() {
    let partial_gop = with_pid(packets(1), VIDEO_PID);
    let pcr_disappeared = with_pid(packets(1), VIDEO_PID);

    assert_eq!(partial_gop[3] & 0x30, 0x10);
    assert_eq!(pcr_disappeared[3] & 0x30, 0x10);
}

#[tokio::test]
async fn readiness_waits_for_first_completed_segment_and_then_stays_ready() {
    let p = clean_pkg(6);
    let stale = Instant::now() - Duration::from_secs(60);
    p.state.lock().unwrap().last_access = Some(stale);

    assert!(!p.is_ready());
    assert!(!p.wait_ready(Duration::from_millis(1)).await);
    assert_eq!(p.state.lock().unwrap().last_access, Some(stale));

    feed_one_clean_segment(&p);
    assert!(p.wait_ready(Duration::from_millis(50)).await);
    assert!(p.is_ready());
    assert_eq!(p.state.lock().unwrap().last_access, Some(stale));
}

#[tokio::test]
async fn readiness_waits_for_configured_completed_segment_count() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 6,
            window_segments: 4,
            segment_duration_ms: 1000,
            startup_segments: 3,
            startup_timeout_ms: 20,
        },
        None,
    );

    feed_clean_run(&p, 0, 2);
    assert!(!p.is_ready());
    assert_eq!(p.startup_timeout(), Duration::from_millis(20));
    feed_clean_run(&p, 1_000_000, 1);
    assert!(p.wait_ready(Duration::from_millis(20)).await);
}

#[test]
fn playlist_start_uses_irregular_retained_durations_inside_safe_edge() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 6,
            window_segments: 8,
            segment_duration_ms: 5000,
            startup_segments: 1,
            startup_timeout_ms: 5000,
        },
        None,
    );
    let mut state = p.state.lock().unwrap();
    state.max_segment_duration = 7.0;
    state.segments = [4.0, 6.0, 5.0, 7.0, 4.0, 6.0, 5.0, 7.0]
        .into_iter()
        .map(|duration| HlsSegment {
            bytes: Bytes::new(),
            duration,
            discontinuity: false,
        })
        .collect();
    drop(state);

    let playlist = p.playlist("synthetic");
    assert!(playlist.contains("#EXT-X-START:TIME-OFFSET=-29.000,PRECISE=NO"));
    assert_eq!(p.retained_window_ms(), 44_000);
}

#[test]
fn playlist_and_valid_segment_reads_refresh_activity() {
    let p = pkg();
    feed_one_clean_segment(&p);
    let stale = Instant::now() - Duration::from_secs(60);

    p.state.lock().unwrap().last_access = Some(stale);
    let _playlist = p.playlist("active");
    assert!(p
        .state
        .lock()
        .unwrap()
        .last_access
        .is_some_and(|at| at > stale));

    p.state.lock().unwrap().last_access = Some(stale);
    assert!(p.segment(0).is_some());
    assert!(p
        .state
        .lock()
        .unwrap()
        .last_access
        .is_some_and(|at| at > stale));
}

#[test]
fn evicted_and_future_segment_probes_do_not_refresh_activity() {
    let p = pkg();
    feed_clean_run(&p, 0, 5);
    let stale = Instant::now() - Duration::from_secs(60);
    p.state.lock().unwrap().last_access = Some(stale);

    assert!(p.segment(1).is_none());
    assert_eq!(p.state.lock().unwrap().last_access, Some(stale));
    assert!(p.segment(99).is_none());
    assert_eq!(p.state.lock().unwrap().last_access, Some(stale));
}

// A shared source may reach TS readiness before its HLS cushion exists.
#[tokio::test(start_paused = true)]
async fn shared_source_ready_does_not_disable_hls_absolute_deadline() {
    use crate::audio_normalize::PlaybackPublisher;
    let p = clean_pkg(64);
    p.state.lock().unwrap().deadline = Some(tokio::time::Instant::now() + Duration::from_secs(5));
    let (publisher, state) = PlaybackPublisher::new();
    publisher.begin_generation(1);
    publisher.mark_ready(1);
    let (_tx, rx) = tokio::sync::broadcast::channel(16);
    let (cancel, cancelled) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(p.clone().run_native(rx, cancelled, Some(state)));
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(5)).await;
    let observed = p.status();
    cancel.send_replace(true);
    worker.await.unwrap();
    assert_eq!(observed, HlsStatus::Failed(HlsFailure::Deadline));
}

#[tokio::test]
async fn shared_source_recovery_withholds_old_playlist_but_retains_segments() {
    use crate::audio_normalize::PlaybackPublisher;
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 64,
            startup_segments: 2,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        None,
    );
    feed_clean_run(&p, 0, 2);
    assert_eq!(p.status(), HlsStatus::Ready);
    let old = p.segment(0).unwrap();
    let (publisher, state) = PlaybackPublisher::new();
    publisher.begin_generation(1);
    publisher.mark_ready(1);
    let (_tx, rx) = tokio::sync::broadcast::channel(16);
    let (cancel, cancelled) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(p.clone().run_native(rx, cancelled, Some(state)));
    tokio::task::yield_now().await;
    publisher.begin_generation(2);
    tokio::task::yield_now().await;
    let observed = p.playlist_snapshot("/synthetic/", false);
    let retained = p.segment(0);
    cancel.send_replace(true);
    worker.await.unwrap();
    assert_eq!(observed, Err(HlsStatus::Recovering));
    assert_eq!(retained.as_deref(), Some(old.as_ref()));
}

#[tokio::test]
async fn shared_source_coalesced_generation_drops_queued_old_media() {
    use crate::audio_normalize::PlaybackPublisher;
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 64,
            startup_segments: 2,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        None,
    );
    let (publisher, state) = PlaybackPublisher::new();
    publisher.begin_generation(1);
    publisher.mark_ready(1);
    let (tx, rx) = tokio::sync::broadcast::channel(16);
    let (cancel, cancelled) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(p.clone().run_native(rx, cancelled, Some(state)));
    let run = |start: u64, count: u64| {
        let mut bytes = [pat(PMT_PID), pmt(PMT_PID, VIDEO_PID)].concat();
        for i in 0..=count {
            bytes.extend(video_access_packet(VIDEO_PID, start + i * 108_000));
        }
        Bytes::from(bytes)
    };
    tx.send(StreamEvent::NormalizedData {
        bytes: run(0, 2),
        generation: 1,
    })
    .unwrap();
    assert_eq!(
        p.wait_available(Duration::from_secs(1)).await,
        HlsStatus::Ready
    );
    let old = p.segment(0).unwrap();
    // No await between state updates and queueing: the worker sees Ready(2)
    // directly, with a complete old run still ahead of replacement data.
    publisher.begin_generation(2);
    publisher.mark_ready(2);
    tx.send(StreamEvent::NormalizedData {
        bytes: run(324_000, 3),
        generation: 1,
    })
    .unwrap();
    tx.send(StreamEvent::Discontinuity).unwrap();
    tx.send(StreamEvent::NormalizedData {
        bytes: run(0, 1),
        generation: 2,
    })
    .unwrap();
    let progress = tokio::time::timeout(Duration::from_secs(1), async {
        while p.segment(2).is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let playlist = p.playlist_snapshot("/synthetic/seg", false);
    let retained = p.segment(0);
    cancel.send_replace(true);
    worker.await.unwrap();
    assert_eq!(progress, Ok(()));
    assert_eq!(retained.as_deref(), Some(old.as_ref()));
    assert!(playlist
        .unwrap()
        .ends_with("#EXT-X-DISCONTINUITY\n#EXTINF:1.200,\n/synthetic/seg/2.ts\n"));
}

#[test]
fn hls_generation_disabled_mode_preserves_readiness_after_gap() {
    let p = clean_pkg(6);
    feed_one_clean_segment(&p);
    assert!(p.is_ready());

    p.discontinuity();

    assert!(
        p.is_ready(),
        "legacy disabled readiness remains based on retained segments"
    );
}

#[test]
fn normalized_hls_gap_during_startup_still_requires_a_fresh_cushion() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 6,
            segment_duration_ms: 1000,
            startup_segments: 2,
            ..HlsConfig::default()
        },
        None,
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    p.begin_generation(GenerationId(1), deadline, false);
    feed_clean_run_generation(&p, GenerationId(1), 0, 1);
    assert_eq!(p.status(), HlsStatus::Starting);
    let retained = p.segment(0).expect("old segment retained");

    p.begin_generation(GenerationId(2), deadline, true);
    feed_clean_run_generation(&p, GenerationId(2), 0, 1);

    assert_eq!(p.segment(0).as_deref(), Some(retained.as_ref()));
    assert_eq!(
        p.playlist_snapshot("/seg", false),
        Err(HlsStatus::Recovering)
    );
    p.feed_generation(GenerationId(2), &video_access_packet(VIDEO_PID, 216_000));
    assert!(p.playlist_snapshot("/seg", false).is_ok());
}

#[tokio::test(start_paused = true)]
async fn normalized_hls_republishes_after_one_segment_at_live_cadence() {
    use tokio::time::{advance, Instant};

    let config = HlsConfig::default();
    let segment_time = Duration::from_millis(config.segment_duration_ms);
    let deadline = Duration::from_millis(config.startup_timeout_ms);
    let pcr_step = config.segment_duration_ms * 90;
    for shared_source in [false, true] {
        let p = HlsPackager::new(config, None);
        let begin = |generation| {
            if shared_source {
                p.observe_source_generation(generation);
            } else {
                p.begin_generation(
                    GenerationId(generation),
                    Instant::now() + deadline,
                    generation > 1,
                );
            }
        };
        let feed = |generation, packet: &[u8]| {
            p.feed_generation(GenerationId(generation), packet);
        };
        let snapshot = || p.playlist_snapshot("/seg", false);

        begin(1);
        // Cold startup can receive a burst of segments from the source backlog.
        feed(1, &pat(PMT_PID));
        feed(1, &pmt(PMT_PID, VIDEO_PID));
        for i in 0..config.startup_segments as u64 {
            feed(1, &video_access_packet(VIDEO_PID, i * pcr_step));
        }
        assert_eq!(snapshot(), Err(HlsStatus::Starting));
        feed(
            1,
            &video_access_packet(VIDEO_PID, config.startup_segments as u64 * pcr_step),
        );
        assert!(snapshot().is_ok());
        let old = p.segment(0).unwrap();
        let first_recovered = config.startup_segments as u64;

        begin(2);
        // A second gap before any new segment must preserve the recovery policy.
        begin(3);
        feed(3, &pat(PMT_PID));
        feed(3, &pmt(PMT_PID, VIDEO_PID));
        feed(3, &video_access_packet(VIDEO_PID, 0));
        assert_eq!(snapshot(), Err(HlsStatus::Recovering));
        assert!(p.segment(first_recovered).is_none());

        advance(segment_time).await;
        feed(3, &video_access_packet(VIDEO_PID, pcr_step));
        let playlist = snapshot().expect("one complete clean segment reopens the playlist");
        assert!(playlist.ends_with(&format!(
            "#EXT-X-DISCONTINUITY\n#EXTINF:5.000,\n/seg/{first_recovered}.ts\n"
        )));
        assert_eq!(p.segment(0), Some(old));

        advance(segment_time).await;
        feed(3, &video_access_packet(VIDEO_PID, 2 * pcr_step));
        let playlist = snapshot().unwrap();
        assert_eq!(playlist.matches("#EXT-X-DISCONTINUITY\n").count(), 1);
        advance(deadline).await;
        assert_eq!(snapshot(), Ok(playlist));
    }
}

#[tokio::test]
async fn strict_generation_opening_discontinuity_marker_does_not_reset_fresh_prefix() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 12,
            window_segments: 4,
            segment_duration_ms: 1000,
            startup_segments: 1,
            ..HlsConfig::default()
        },
        None,
    );
    feed_clean_run(&p, 0, 1);
    assert_eq!(p.status(), HlsStatus::Ready);
    let old = p.segment(0).expect("old generation segment");

    p.begin_generation(
        GenerationId(2),
        tokio::time::Instant::now() + Duration::from_secs(5),
        true,
    );
    let fresh_pat = pat(PMT_PID);
    let fresh_pmt = pmt(PMT_PID, VIDEO_PID);
    let marked_opening = pcr_packet(VIDEO_PID, 2_000_000, true, true, 17);
    p.feed_generation(GenerationId(2), &fresh_pat);
    p.feed_generation(GenerationId(2), &fresh_pmt);
    p.feed_generation(GenerationId(2), &marked_opening);
    p.feed_generation(GenerationId(2), &video_access_packet(VIDEO_PID, 2_108_000));

    assert_eq!(
        p.status(),
        HlsStatus::Ready,
        "marked opening is already fenced by generation 2"
    );
    assert_eq!(
        p.segment(0).as_deref(),
        Some(old.as_ref()),
        "old segment remains retrievable"
    );
    let replacement = p
        .segment(1)
        .expect("fresh prefix and marked opening form a segment");
    assert_eq!(&replacement[..TS_PACKET], fresh_pat.as_slice());
    assert_eq!(&replacement[TS_PACKET..TS_PACKET * 2], fresh_pmt.as_slice());
    let mut accepted_opening = marked_opening;
    accepted_opening[5] &= !0x80; // consume only the mux discontinuity framing bit
    assert_eq!(
        &replacement[TS_PACKET * 2..TS_PACKET * 3],
        accepted_opening.as_slice()
    );
    let st = p.state.lock().unwrap();
    assert_eq!(
        st.segments
            .iter()
            .filter(|segment| segment.discontinuity)
            .count(),
        1
    );
    assert!(
        st.segments[1].discontinuity,
        "only the first replacement boundary is marked"
    );
}

#[test]
fn finished_segment_compaction_reclaims_only_substantial_slack() {
    let payload_len = TS_PACKET * 3;
    for spare in [
        0,
        SEGMENT_COMPACTION_MIN_SAVINGS - 1,
        SEGMENT_COMPACTION_MIN_SAVINGS,
        SEGMENT_COMPACTION_MIN_SAVINGS + 1,
    ] {
        // A boxed slice turned into a Vec has this exact capacity on every allocator.
        let mut segment = vec![0x47; payload_len + spare]
            .into_boxed_slice()
            .into_vec();
        segment.truncate(payload_len);
        let original = segment.as_ptr();
        let (bytes, allocation) = HlsPackager::freeze_segment(segment);
        assert_eq!(&bytes[..], vec![0x47; payload_len]);
        // Recover the uniquely owned allocation to observe what is actually retained.
        let owned: Vec<u8> = bytes.into();
        assert_eq!(
            allocation,
            owned.capacity(),
            "history charges the real allocation"
        );
        if spare < SEGMENT_COMPACTION_MIN_SAVINGS {
            assert_eq!(owned.as_ptr(), original, "small slack stays zero-copy");
            assert_eq!(owned.capacity(), payload_len + spare);
        } else {
            assert_eq!(owned.capacity(), payload_len, "slack is reclaimed");
        }
    }
}

#[test]
fn retained_segment_index_is_checked() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 6,
            segment_duration_ms: 1000,
            startup_segments: 1,
            ..HlsConfig::default()
        },
        None,
    );
    feed_clean_run(&p, 0, 2);
    assert!(p.segment(0).is_some());
    let st = p.state.lock().unwrap();
    let media_seq = st.media_seq;
    assert!(HlsPackager::retained_segment(&st, media_seq).is_some());
    // Below the window, and far enough past it to truncate on a 32-bit `as usize`.
    assert!(media_seq == 0 || HlsPackager::retained_segment(&st, media_seq - 1).is_none());
    assert!(HlsPackager::retained_segment(&st, media_seq + (1 << 32)).is_none());
    assert!(HlsPackager::retained_segment(&st, u64::MAX).is_none());
}

#[test]
fn hls_generation_stale_feed_cannot_publish_segments() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 6,
            segment_duration_ms: 1000,
            startup_segments: 1,
            ..HlsConfig::default()
        },
        None,
    );
    p.begin_generation(
        GenerationId(8),
        tokio::time::Instant::now() + Duration::from_secs(5),
        false,
    );
    feed_clean_run_generation(&p, GenerationId(8), 0, 1);
    let before = p.segment(0).unwrap();
    feed_clean_run_generation(&p, GenerationId(7), 900_000, 3);
    assert_eq!(p.segment(0).as_deref(), Some(before.as_ref()));
    assert!(p.segment(1).is_none());
}

#[test]
fn source_eof_rechecks_retained_failure_before_closing_ready_playlist() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 6,
            segment_duration_ms: 1000,
            startup_segments: 2,
            ..HlsConfig::default()
        },
        None,
    );
    feed_clean_run(&p, 0, 2);
    assert_eq!(p.status(), HlsStatus::Ready);
    let (publisher, handle) = crate::audio_normalize::PlaybackPublisher::new();
    publisher.begin_generation(1);
    publisher.mark_ready(1);
    assert_eq!(
        handle.snapshot().phase,
        crate::audio_normalize::PlaybackPhase::Ready
    );
    publisher.fail(1, HlsFailure::ChildExit);
    drop(publisher);
    p.finish_source(&Some(handle));
    assert_eq!(p.status(), HlsStatus::Failed(HlsFailure::ChildExit));
}

#[test]
fn source_eof_keeps_completed_segments_as_a_closed_playlist() {
    let config = HlsConfig {
        segment_packets: 6,
        segment_duration_ms: 1000,
        startup_segments: 2,
        ..HlsConfig::default()
    };
    let ready = HlsPackager::new(config, None);
    feed_clean_run(&ready, 0, 2);
    assert_eq!(ready.status(), HlsStatus::Ready);
    // The next access point closes the last segment and opens an unfinished tail, which
    // EOF must drop rather than publish.
    ready.feed(&video_access_packet(VIDEO_PID, 400_000));
    let published = ready.playlist_snapshot("/s", false).unwrap();
    assert!(!published.contains("#EXT-X-ENDLIST"));
    assert!(
        !ready.state.lock().unwrap().cur.is_empty(),
        "a partial tail is pending"
    );
    let first = ready.segment(0).expect("completed segment");
    ready.finish();
    assert_eq!(ready.status(), HlsStatus::Ready);
    let closed = ready.playlist_snapshot("/s", false).unwrap();
    assert!(closed.trim_end().ends_with("#EXT-X-ENDLIST"));
    assert_eq!(
        closed.matches("#EXTINF").count(),
        published.matches("#EXTINF").count(),
        "EOF neither adds the partial tail nor drops completed media"
    );
    assert_eq!(ready.segment(0).as_deref(), Some(first.as_ref()));
    // A closed playlist is final: late input cannot extend it.
    feed_clean_run(&ready, 2_000_000, 3);
    assert_eq!(ready.playlist_snapshot("/s", false).unwrap(), closed);
    ready.stop();
    assert_eq!(ready.status(), HlsStatus::Stopped);

    let unpublished = HlsPackager::new(config, None);
    feed_clean_run(&unpublished, 0, 1);
    unpublished.finish();
    assert_eq!(unpublished.status(), HlsStatus::Stopped);

    let recovering = HlsPackager::new(config, None);
    feed_clean_run(&recovering, 0, 2);
    recovering.begin_generation(
        GenerationId(2),
        tokio::time::Instant::now() + Duration::from_secs(10),
        true,
    );
    assert_eq!(recovering.status(), HlsStatus::Recovering);
    recovering.finish();
    assert_eq!(recovering.status(), HlsStatus::Ready);
    assert!(recovering
        .playlist_snapshot("/s", false)
        .unwrap()
        .trim_end()
        .ends_with("#EXT-X-ENDLIST"));

    let failed = HlsPackager::new(config, None);
    failed.fail_generation(GenerationId(0), HlsFailure::ChildExit);
    failed.finish();
    assert_eq!(failed.status(), HlsStatus::Failed(HlsFailure::ChildExit));

    let stopped = HlsPackager::new(config, None);
    feed_clean_run(&stopped, 0, 2);
    stopped.stop();
    stopped.finish();
    assert_eq!(stopped.status(), HlsStatus::Stopped);
}

#[test]
fn hls_generation_terminal_failure_cannot_be_resurrected() {
    let p = HlsPackager::new(HlsConfig::default(), None);
    p.begin_generation(
        GenerationId(4),
        tokio::time::Instant::now() + Duration::from_secs(5),
        false,
    );
    p.fail_generation(GenerationId(4), HlsFailure::ChildExit);
    p.begin_generation(
        GenerationId(5),
        tokio::time::Instant::now() + Duration::from_secs(5),
        true,
    );
    feed_clean_run_generation(&p, GenerationId(5), 0, 3);
    assert_eq!(p.status(), HlsStatus::Failed(HlsFailure::ChildExit));
    assert!(p.segment(0).is_none());
}

#[tokio::test]
async fn hls_generation_deadline_fails_wait_and_is_terminal() {
    let p = HlsPackager::new(HlsConfig::default(), None);
    p.begin_generation(
        GenerationId(1),
        tokio::time::Instant::now() - Duration::from_millis(1),
        false,
    );
    assert_eq!(
        p.wait_available(Duration::from_secs(5)).await,
        HlsStatus::Failed(HlsFailure::Deadline)
    );
    p.begin_generation(
        GenerationId(2),
        tokio::time::Instant::now() + Duration::from_secs(5),
        true,
    );
    assert_eq!(p.status(), HlsStatus::Failed(HlsFailure::Deadline));
}

#[tokio::test]
async fn hls_generation_boundary_snapshot_is_atomic_with_fence() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 6,
            segment_duration_ms: 1000,
            startup_segments: 1,
            ..HlsConfig::default()
        },
        None,
    );
    p.begin_generation(
        GenerationId(1),
        tokio::time::Instant::now() + Duration::from_secs(5),
        false,
    );
    feed_clean_run_generation(&p, GenerationId(1), 0, 1);
    let rendered = p.playlist_snapshot("/seg", false).unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(3));
    let left = p.clone();
    let left_barrier = barrier.clone();
    let fence = tokio::task::spawn_blocking(move || {
        left_barrier.wait();
        left.begin_generation(
            GenerationId(2),
            tokio::time::Instant::now() + Duration::from_secs(5),
            true,
        );
    });
    let right = p.clone();
    let right_barrier = barrier.clone();
    let snapshot = tokio::task::spawn_blocking(move || {
        right_barrier.wait();
        right.playlist_snapshot("/seg", false)
    });
    barrier.wait();
    fence.await.unwrap();
    let result = snapshot.await.unwrap();
    assert!(result == Err(HlsStatus::Recovering) || result == Ok(rendered));
    assert_eq!(
        p.playlist_snapshot("/seg", false),
        Err(HlsStatus::Recovering)
    );
}

#[tokio::test]
async fn hls_generation_failed_and_stopped_wake_all_waiters() {
    for terminal in [HlsStatus::Failed(HlsFailure::ChildExit), HlsStatus::Stopped] {
        let p = HlsPackager::new(HlsConfig::default(), None);
        p.begin_generation(
            GenerationId(1),
            tokio::time::Instant::now() + Duration::from_secs(30),
            false,
        );
        let mut waiters = Vec::new();
        for _ in 0..3 {
            let p = p.clone();
            waiters.push(tokio::spawn(async move {
                p.wait_available(Duration::from_secs(10)).await
            }));
        }
        tokio::task::yield_now().await;
        match terminal {
            HlsStatus::Stopped => p.stop(),
            HlsStatus::Failed(reason) => p.fail_generation(GenerationId(1), reason),
            _ => unreachable!(),
        }
        for waiter in waiters {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(1), waiter)
                    .await
                    .unwrap()
                    .unwrap(),
                terminal
            );
        }
    }
}

#[test]
fn hls_generation_playlist_snapshot_is_unavailable_after_boundary_fence() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 6,
            segment_duration_ms: 1000,
            startup_segments: 1,
            ..HlsConfig::default()
        },
        None,
    );
    p.begin_generation(
        GenerationId(4),
        tokio::time::Instant::now() + Duration::from_secs(5),
        false,
    );
    feed_clean_run_generation(&p, GenerationId(4), 0, 1);
    let ready = p.playlist_snapshot("/seg", false);
    assert!(ready.is_ok());
    let retained = p.segment(0).expect("completed segment remains retained");
    p.begin_generation(
        GenerationId(5),
        tokio::time::Instant::now() + Duration::from_secs(5),
        true,
    );
    assert_eq!(
        p.playlist_snapshot("/seg", false),
        Err(HlsStatus::Recovering)
    );
    assert_eq!(p.segment(0).as_deref(), Some(retained.as_ref()));
}

#[test]
fn pcr_duration_cuts_before_random_access_packet_and_drives_extinf() {
    let p = timed_pkg(1000);
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    for (pcr, key, marker) in [
        (0, true, 1),
        (45_000, false, 2),
        (108_000, true, 3),
        (153_000, false, 4),
        (216_000, true, 5),
    ] {
        p.feed(&pcr_packet(VIDEO_PID, pcr, key, false, marker));
    }

    assert_eq!(p.segment(0).unwrap().len(), 4 * TS_PACKET);
    assert_eq!(p.segment(1).unwrap()[2 * TS_PACKET + 12], 3);
    let playlist = p.playlist("timed");
    assert_eq!(playlist.matches("#EXTINF:1.200,").count(), 2);
    assert!(playlist.contains("#EXT-X-TARGETDURATION:2"));
}

#[test]
fn default_ceiling_allows_a_timed_keyframe_beyond_256_packets() {
    let p = HlsPackager::new(HlsConfig::default(), None);
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    let input: Vec<u8> = (0..=1300)
        .flat_map(|i| pcr_packet(VIDEO_PID, i * 360, matches!(i, 0 | 1300), false, i as u8))
        .collect();

    p.feed(&input);

    assert_eq!(p.segment(0).unwrap().len(), 1302 * TS_PACKET);
    assert!(p.playlist("default-ceiling").contains("#EXTINF:5.200,"));
}

#[test]
fn pcr_mode_never_exceeds_the_hard_packet_ceiling() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 5,
            window_segments: 4,
            segment_duration_ms: 60_000,
            ..HlsConfig::default()
        },
        None,
    );
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 0));
    p.feed(&pcr_packet(VIDEO_PID, 9_000, false, false, 1));
    p.feed(&pcr_packet(VIDEO_PID, 18_000, false, false, 2));
    p.feed(&pcr_packet(VIDEO_PID, 27_000, false, false, 3));

    assert!(p.segment(0).is_none());
    let st = p.state.lock().unwrap();
    assert!(st.cur.is_empty());
    assert!(st
        .segments
        .iter()
        .all(|segment| segment.bytes.len() <= p.max_segment_bytes));
}

#[test]
fn hard_ceiling_preserves_post_discontinuity_boundary() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 6,
            window_segments: 4,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        None,
    );
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 0));
    p.discontinuity();
    feed_clean_run(&p, 90_000, 1);

    let first = p.segment(0).unwrap();
    assert_eq!(first.len(), 3 * TS_PACKET);
    assert_eq!(&first[..TS_PACKET], &pat(PMT_PID));
    assert_eq!(p.state.lock().unwrap().cur.len(), 3 * TS_PACKET);
    assert_eq!(
        p.playlist("bounded-gap")
            .matches("#EXT-X-DISCONTINUITY")
            .count(),
        1
    );
}

#[test]
fn random_access_packet_need_not_carry_the_pcr_it_is_aligned_against() {
    let p = timed_pkg(1000);
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&pcr_packet(VIDEO_PID, 0, true, false, 1));
    p.feed(&pcr_packet(VIDEO_PID, 108_000, false, false, 2));
    p.feed(&random_access_packet(3));
    p.feed(&pcr_packet(VIDEO_PID, 216_000, false, false, 4));
    p.feed(&random_access_packet(5));

    assert_eq!(p.segment(0).unwrap().len(), 4 * TS_PACKET);
    assert_eq!(p.segment(1).unwrap()[2 * TS_PACKET + 6], 3);
    assert_eq!(p.playlist("split-pcr").matches("#EXTINF:1.200,").count(), 2);
}

#[test]
fn pcr_wrap_is_measured_as_forward_time() {
    let p = timed_pkg(1000);
    let start = PCR_MODULUS - 45_000;
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&pcr_packet(VIDEO_PID, start, true, false, 1));
    p.feed(&pcr_packet(VIDEO_PID, 63_000, true, false, 2));
    p.feed(&pcr_packet(VIDEO_PID, 171_000, true, false, 3));

    let playlist = p.playlist("wrap");
    assert!(playlist.contains("#EXTINF:1.200,"));
    assert_eq!(playlist.matches("#EXT-X-DISCONTINUITY").count(), 0);
}

#[test]
fn transport_discontinuity_discards_partial_segment_and_marks_next_one() {
    let p = timed_pkg(1000);
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&pcr_packet(VIDEO_PID, 0, true, false, 1));
    p.feed(&pcr_packet(VIDEO_PID, 45_000, false, false, 2));
    p.feed(&pcr_packet(VIDEO_PID, 900_000, true, true, 3));
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&pcr_packet(VIDEO_PID, 900_000, true, false, 4));
    p.feed(&pcr_packet(VIDEO_PID, 1_008_000, true, false, 5));

    assert_eq!(p.segment(0).unwrap()[2 * TS_PACKET + 12], 4);
    let playlist = p.playlist("disc");
    assert!(playlist.contains("#EXT-X-DISCONTINUITY\n#EXTINF:1.200,"));
}

#[test]
fn packet_ceiling_drops_a_run_when_pcr_disappears() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 5,
            window_segments: 6,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        None,
    );
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&pcr_packet(VIDEO_PID, 0, true, false, 1));
    p.feed(&with_pid(packets(1), VIDEO_PID));
    p.feed(&with_pid(packets(1), VIDEO_PID));
    p.feed(&with_pid(packets(1), VIDEO_PID));

    assert!(p.segment(0).is_none());
    assert!(p.state.lock().unwrap().cur.is_empty());
}

#[test]
fn unrelated_pcr_pid_does_not_corrupt_the_selected_clock() {
    let p = timed_pkg(1000);
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, 100));
    p.feed(&pcr_packet(100, 0, true, false, 1));
    // A numerically unrelated clock on another program must not look like a backwards jump.
    p.feed(&pcr_packet(200, PCR_MODULUS - 1, false, false, 2));
    p.feed(&pcr_packet(100, 108_000, true, false, 3));
    p.feed(&pcr_packet(100, 216_000, true, false, 4));

    let playlist = p.playlist("multiprogram");
    assert_eq!(playlist.matches("#EXT-X-DISCONTINUITY").count(), 0);
    assert_eq!(playlist.matches("#EXTINF:1.200,").count(), 2);
}

#[test]
fn no_pcr_lookahead_boundary_keeps_the_selected_clock_pid() {
    let p = clean_pkg(4);
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&pcr_packet(VIDEO_PID, 0, true, false, 1));
    p.feed(&pcr_packet(VIDEO_PID, 108_000, false, false, 2));

    // This access point completes the full run using elapsed time from VIDEO_PID, but it
    // carries no PCR of its own. The next clean run must retain VIDEO_PID as its clock.
    p.feed(&random_access_packet(3));
    assert!(p.segment(0).is_some());

    // A backwards-looking PCR from another program must remain filtered. The selected video
    // clock can then advance to the next access point without a false discontinuity.
    p.feed(&pcr_packet(AUDIO_PID, 0, false, false, 4));
    p.feed(&pcr_packet(VIDEO_PID, 216_000, true, false, 5));

    let playlist = p.playlist("lookahead-clock");
    assert_eq!(playlist.matches("#EXT-X-DISCONTINUITY").count(), 0);
    assert_eq!(playlist.matches("#EXTINF:1.200,").count(), 2);
    assert!(p.segment(1).is_some());
}

#[test]
fn target_duration_never_decreases_as_segments_slide() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 100,
            window_segments: 1,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        None,
    );
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&pcr_packet(VIDEO_PID, 0, true, false, 1));
    p.feed(&pcr_packet(VIDEO_PID, 180_000, true, false, 2));
    assert!(p.playlist("target").contains("#EXT-X-TARGETDURATION:2"));

    p.feed(&pcr_packet(VIDEO_PID, 270_000, true, false, 3));
    assert!(p.playlist("target").contains("#EXT-X-TARGETDURATION:2"));
}

#[test]
fn fills_segments_and_slides_window() {
    let p = pkg();
    feed_clean_run(&p, 0, 5);
    let pl = p.playlist("abc");
    assert!(pl.contains("#EXT-X-MEDIA-SEQUENCE:2"));
    assert!(pl.contains("\n./abc/seg/2.ts\n"));
    assert!(pl.contains("\n./abc/seg/4.ts\n"));
    assert!(!pl.contains("seg/1.ts"));
    // Evicted + future segments are gone; retained ones are PAT + PMT + access point.
    assert!(p.segment(1).is_none());
    assert_eq!(p.segment(3).unwrap().len(), 3 * TS_PACKET);
    assert!(p.segment(99).is_none());
}

/// Native live segment URIs resolve against the manifest URL to the segment route, with or
/// without a reverse-proxy path prefix, even for ids containing `:` and `~`.
#[test]
fn live_segment_uris_are_prefix_safe_relative_references() {
    use crate::test_url::resolve;
    let p = pkg();
    feed_clean_run(&p, 0, 1);
    let id = "key:0123456789abcdef0123456789abcdef01234567~label";
    let pl = p.playlist(id);
    let uri = pl
        .lines()
        .find(|line| line.ends_with(".ts"))
        .expect("segment");
    assert!(uri.starts_with("./"), "{uri}");
    for prefix in ["", "/e/home"] {
        assert_eq!(
            resolve(&format!("http://h{prefix}/streams/ace/{id}.m3u8"), uri),
            format!("http://h{prefix}/streams/ace/{id}/seg/0.ts")
        );
    }
}

#[test]
fn vod_segment_uris_are_prefix_safe_relative_references() {
    use crate::test_url::resolve;
    let layout = VodHlsLayout::new(1500, vod_config());
    let id = "cid:0123456789abcdef0123456789abcdef01234567";
    for (index, query, segment_query) in [
        (None, "", "?segment_packets=3"),
        (Some(3), "?index=3", "?index=3&segment_packets=3"),
    ] {
        let pl = layout.playlist_for_file(index);
        let uris: Vec<_> = pl.lines().filter(|l| !l.starts_with('#')).collect();
        assert_eq!(uris.len(), 3);
        for prefix in ["", "/e/home"] {
            let manifest = format!("http://h{prefix}/vod/ace/{id}/manifest.m3u8{query}");
            for (i, uri) in uris.iter().enumerate() {
                assert!(uri.starts_with("./"), "{uri}");
                assert_eq!(
                    resolve(&manifest, uri),
                    format!("http://h{prefix}/vod/ace/{id}/seg/{i}.ts{segment_query}")
                );
            }
        }
    }
}

#[test]
fn alternate_playlist_prefix_reuses_native_sequence_and_discontinuity_state() {
    let p = pkg();
    feed_one_clean_segment(&p);
    p.discontinuity();
    feed_clean_run(&p, 1_000_000, 1);

    let native = p.playlist("abc");
    let compat = p.compatibility_playlist_with_segment_prefix("/ace/c/client-token");

    assert!(native.contains("\n./abc/seg/0.ts\n"));
    assert!(compat.contains("/ace/c/client-token/0.ts"));
    assert!(compat.contains("/ace/c/client-token/1.ts"));
    let native_metadata: Vec<_> = native
        .lines()
        .filter(|line| line.starts_with('#'))
        .collect();
    let compat_metadata: Vec<_> = compat
        .lines()
        .filter(|line| line.starts_with('#'))
        .collect();
    assert_eq!(
            native_metadata, compat_metadata,
            "changing the URI prefix must preserve every playlist metadata, sequence, duration, and discontinuity line"
        );
}

#[test]
fn partial_packets_buffer_until_full() {
    let p = pkg();
    let stream = [
        pat(PMT_PID),
        pmt(PMT_PID, VIDEO_PID),
        video_access_packet(VIDEO_PID, 0),
        video_access_packet(VIDEO_PID, 108_000),
    ]
    .concat();
    p.feed(&stream[..stream.len() - 1]);
    assert!(p.playlist("x").lines().all(|l| !l.contains("seg/")));
    p.feed(&stream[stream.len() - 1..]);
    assert!(p.playlist("x").contains("seg/0.ts"));
}

#[test]
fn receiver_lag_discards_partial_media_and_marks_only_first_post_gap_segment() {
    let p = pkg();
    let pre_gap = vec![0x11; TS_PACKET];
    p.feed(&pre_gap);
    p.receiver_lag();
    feed_clean_run(&p, 0, 2);

    assert_eq!(p.segment(0).unwrap().len(), 3 * TS_PACKET);
    assert_eq!(p.segment(1).unwrap().len(), 3 * TS_PACKET);
    let playlist = p.playlist("gap");
    assert_eq!(playlist.matches("#EXT-X-DISCONTINUITY").count(), 1);
    assert!(playlist.contains("#EXT-X-DISCONTINUITY\n#EXTINF:1.200,\n./gap/seg/0.ts"));
}

#[test]
fn discontinuity_metadata_slides_with_its_segment() {
    let p = pkg();
    feed_one_clean_segment(&p);
    p.discontinuity();
    feed_clean_run(&p, 1_000_000, 3);
    let retained = p.playlist("slide");
    assert!(retained.contains("#EXT-X-MEDIA-SEQUENCE:1"));
    assert_eq!(retained.matches("#EXT-X-DISCONTINUITY").count(), 1);

    for i in 4..=6 {
        p.feed(&video_access_packet(VIDEO_PID, 1_000_000 + i * 108_000));
    }
    let evicted = p.playlist("slide");
    assert!(evicted.contains("#EXT-X-MEDIA-SEQUENCE:4"));
    assert!(evicted.contains("#EXT-X-DISCONTINUITY-SEQUENCE:1"));
    assert_eq!(evicted.matches("#EXT-X-DISCONTINUITY\n").count(), 0);
}

#[test]
fn repeated_gaps_keep_distinct_markers_and_monotonic_sequences() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 6,
            window_segments: 5,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        None,
    );
    feed_clean_run(&p, 0, 1);
    p.discontinuity();
    feed_clean_run(&p, 1_000_000, 1);
    p.discontinuity();
    feed_clean_run(&p, 2_000_000, 1);

    let playlist = p.playlist("repeat");
    assert_eq!(playlist.matches("#EXT-X-DISCONTINUITY").count(), 2);
    assert!(playlist.contains("seg/0.ts"));
    assert!(playlist.contains("seg/1.ts"));
    assert!(playlist.contains("seg/2.ts"));
    assert_eq!(p.segment(0).unwrap().len(), 3 * TS_PACKET);
    assert_eq!(p.segment(2).unwrap().len(), 3 * TS_PACKET);
}

#[test]
fn configured_hls_settings_control_playlist_and_segments() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 6,
            window_segments: 2,
            segment_duration_ms: 2500,
            ..HlsConfig::default()
        },
        None,
    );
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 0));
    for i in 1..=3 {
        p.feed(&video_access_packet(VIDEO_PID, i * 270_000));
    }

    let pl = p.playlist("abc");

    assert!(pl.contains("#EXT-X-TARGETDURATION:3"));
    assert!(pl.contains("#EXTINF:3.000,"));
    assert!(pl.contains("#EXT-X-MEDIA-SEQUENCE:1"));
    assert!(p.segment(0).is_none());
    assert_eq!(p.segment(2).unwrap().len(), 3 * TS_PACKET);
}

fn vod_config() -> HlsConfig {
    // Minimum 3 packets/segment => 564-byte segments, 2.0s nominal per full segment.
    HlsConfig {
        segment_packets: 3,
        window_segments: 6,
        segment_duration_ms: 2000,
        ..HlsConfig::default()
    }
}

#[test]
fn vod_segment_count_is_ceil_division_of_total_over_segment_bytes() {
    // 564-byte segments.
    assert_eq!(VodHlsLayout::new(0, vod_config()).segment_count(), 0);
    assert_eq!(VodHlsLayout::new(1, vod_config()).segment_count(), 1);
    assert_eq!(VodHlsLayout::new(564, vod_config()).segment_count(), 1);
    assert_eq!(VodHlsLayout::new(565, vod_config()).segment_count(), 2);
    assert_eq!(VodHlsLayout::new(564 * 3, vod_config()).segment_count(), 3);
}

#[test]
fn vod_segment_range_is_aligned_with_a_clamped_final_segment() {
    // 1500 bytes over 564-byte segments => [0,564), [564,1128), [1128,1500).
    let layout = VodHlsLayout::new(1500, vod_config());
    assert_eq!(layout.segment_range(0), Some((0, 563)));
    assert_eq!(layout.segment_range(1), Some((564, 1127)));
    assert_eq!(layout.segment_range(2), Some((1128, 1499))); // clamped, shorter
    assert_eq!(layout.segment_range(3), None); // past the last segment
}

#[test]
fn vod_playlist_is_a_terminated_vod_list_of_every_segment() {
    // 1500 bytes => 3 segments; last is 372/564 of a full 2.0s segment.
    let pl = VodHlsLayout::new(1500, vod_config()).playlist();
    assert!(pl.contains("#EXT-X-PLAYLIST-TYPE:VOD"));
    assert!(pl.contains("#EXT-X-TARGETDURATION:2"));
    assert!(pl.contains("#EXT-X-MEDIA-SEQUENCE:0"));
    assert!(pl.contains("\n./seg/0.ts?segment_packets=3\n"));
    assert!(pl.contains("\n./seg/2.ts?segment_packets=3\n"));
    assert!(!pl.contains("seg/3.ts"));
    assert!(pl.trim_end().ends_with("#EXT-X-ENDLIST"));
    // Full segments advertise the nominal 2.0s; the trailing partial is scaled by bytes.
    assert!(pl.contains("#EXTINF:2.000,"));
    assert!(pl.contains(&format!("#EXTINF:{:.3},", 2.0 * 372.0 / 564.0)));
}

#[test]
fn minimum_segment_packets_is_preserved_at_construction() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 3,
            window_segments: 2,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        None,
    );

    assert_eq!(p.max_segment_bytes, 3 * TS_PACKET);
}

#[test]
fn segments_replace_upstream_sdt_with_titled_sdt() {
    use media::mpegts::read_sdt_service_name;
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 100,
            window_segments: 4,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        Some("HLS Title".to_string()),
    );
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 0)); // opens segment 0 with [PAT][PMT][SDT]
    p.feed(&with_pid(packets(1), 0x0011)); // upstream SDT-PID packet -> must be filtered
    p.feed(&video_access_packet(VIDEO_PID, 108_000)); // 1.2s elapsed -> emits segment 0
    let seg = p.segment(0).expect("a segment should be emitted");
    // The injected SDT carries the title.
    assert_eq!(read_sdt_service_name(&seg).as_deref(), Some("HLS Title"));
    // Exactly one SDT-PID packet in the segment: ours. The upstream one was dropped.
    let sdt_packets = seg
        .chunks(TS_PACKET)
        .filter(|c| c.len() == TS_PACKET && ((((c[1] & 0x1f) as u16) << 8) | c[2] as u16) == 0x0011)
        .count();
    assert_eq!(sdt_packets, 1);
}

#[test]
fn strict_titled_sdt_matches_output_pat_identity_and_suppresses_source_sdt() {
    fn pat_with_identity(tsid: u16, program: u16, pmt_pid: u16) -> Vec<u8> {
        let mut section = vec![
            0x00,
            0xb0,
            13,
            (tsid >> 8) as u8,
            tsid as u8,
            0xc1,
            0,
            0,
            (program >> 8) as u8,
            program as u8,
            0xe0 | ((pmt_pid >> 8) as u8 & 0x1f),
            pmt_pid as u8,
        ];
        section.extend_from_slice(&[0; 4]);
        psi(0, &section)
    }

    fn pmt_with_identity(program: u16, pid: u16) -> Vec<u8> {
        let mut section = vec![
            0x02,
            0xb0,
            18,
            (program >> 8) as u8,
            program as u8,
            0xc1,
            0,
            0,
            0xe0 | ((pid >> 8) as u8 & 0x1f),
            pid as u8,
            0xf0,
            0,
            0x1b,
            0xe0 | ((pid >> 8) as u8 & 0x1f),
            pid as u8,
            0xf0,
            0,
        ];
        section.extend_from_slice(&[0; 4]);
        psi(PMT_PID, &section)
    }

    let tsid = 7;
    let program = 9;
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 100,
            window_segments: 4,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        Some("Synthetic Service".to_string()),
    );
    p.begin_generation(
        GenerationId(1),
        tokio::time::Instant::now() + Duration::from_secs(5),
        false,
    );
    p.feed_generation(GenerationId(1), &pat_with_identity(tsid, program, PMT_PID));
    p.feed_generation(GenerationId(1), &pmt_with_identity(program, VIDEO_PID));
    p.feed_generation(GenerationId(1), &with_pid(packets(1), 0x0011)); // competing source SDT
    p.feed_generation(GenerationId(1), &video_access_packet(VIDEO_PID, 0));
    p.feed_generation(GenerationId(1), &video_access_packet(VIDEO_PID, 108_000));

    let segment = p
        .segment(0)
        .expect("strict titled generation emitted a segment");
    let (packets, remainder) = segment.as_chunks::<TS_PACKET>();
    assert!(remainder.is_empty(), "emitted TS segment is packet aligned");
    let pat_packet = packets
        .iter()
        .find(|packet| media::mpegts::ts_pid(*packet) == 0)
        .expect("output PAT is present");
    let pat_section = &pat_packet[5..];
    assert_eq!(u16::from_be_bytes([pat_section[3], pat_section[4]]), tsid);
    assert_eq!(
        u16::from_be_bytes([pat_section[8], pat_section[9]]),
        program
    );

    let sdt_packets: Vec<_> = packets
        .iter()
        .filter(|packet| media::mpegts::ts_pid(*packet) == 0x0011)
        .collect();
    assert_eq!(
        sdt_packets.len(),
        1,
        "source SDT is suppressed; only synthesized SDT remains"
    );
    let sdt_section = &sdt_packets[0][5..];
    assert_eq!(sdt_section[0], 0x42);
    assert_eq!(u16::from_be_bytes([sdt_section[3], sdt_section[4]]), tsid);
    assert_eq!(
        u16::from_be_bytes([sdt_section[11], sdt_section[12]]),
        program
    );
    assert_eq!(
        media::mpegts::read_sdt_service_name(&segment).as_deref(),
        Some("Synthetic Service"),
    );
}

#[test]
fn ceiling_lookahead_drops_upstream_sdt_on_titled_stream() {
    use media::mpegts::read_sdt_service_name;
    // segment_packets: 4 -> the titled prefix [PAT][PMT][SDT] plus the opening keyframe fill
    // the ceiling exactly, so subsequent packets are classified by `scan_lookahead`. An
    // upstream SDT that reaches the lookahead must be dropped there: without the filter it
    // would discard the whole ceiling-full run (an SDT is not a keyframe and carries no PCR),
    // and segment 0 would never emit.
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 4,
            window_segments: 4,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        Some("Ceiling Title".to_string()),
    );
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 0)); // fills ceiling with [PAT][PMT][SDT][keyframe]
    p.feed(&with_pid(packets(1), 0x0011)); // upstream SDT -> arrives in lookahead, filtered
    p.feed(&video_access_packet(VIDEO_PID, 108_000)); // 1.2s elapsed -> emits ceiling segment
    let seg = p
        .segment(0)
        .expect("the ceiling-full segment emits, not discarded by the upstream SDT");
    assert_eq!(seg.len(), 4 * TS_PACKET);
    // The injected SDT carries the title, and it is the only SDT-PID packet in the segment.
    assert_eq!(
        read_sdt_service_name(&seg).as_deref(),
        Some("Ceiling Title")
    );
    let sdt_packets = seg
        .chunks(TS_PACKET)
        .filter(|c| c.len() == TS_PACKET && ((((c[1] & 0x1f) as u16) << 8) | c[2] as u16) == 0x0011)
        .count();
    assert_eq!(sdt_packets, 1);
}

#[test]
fn titled_stream_below_sdt_ceiling_serves_without_stalling() {
    // segment_packets=3 can't fit [PAT][PMT][SDT] + keyframe; must fall back to untitled and
    // still emit segments (no permanent stall), just without the injected title SDT.
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 3,
            window_segments: 4,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        Some("Too Big".to_string()),
    );
    p.feed(&pat(PMT_PID));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&video_access_packet(VIDEO_PID, 0));
    p.feed(&video_access_packet(VIDEO_PID, 108_000));
    let seg = p
        .segment(0)
        .expect("a segment should still emit at a sub-SDT ceiling");
    assert!(media::mpegts::read_sdt_service_name(&seg).is_none());
}

#[test]
fn normal_hls_mpeg2_start_and_target_cut_retain_original_pes_packets() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 20,
            window_segments: 4,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        None,
    );
    let pat_packet = pat(PMT_PID);
    let pmt_packet = pmt_codec_mpeg2(PMT_PID, VIDEO_PID);
    let first = mpeg2_pes_packet(0, 1);
    let between = pcr_packet(VIDEO_PID, 108_000, false, false, 0);
    let second = mpeg2_pes_packet(180_000, 1);
    let third = mpeg2_pes_packet(270_000, 1);
    let stream = [
        pat_packet.clone(),
        pmt_packet.clone(),
        first.clone(),
        between.clone(),
        second.clone(),
        third,
    ]
    .concat();
    for chunk in stream.chunks(73) {
        p.feed(chunk);
    }

    assert_eq!(
        p.segment(0).unwrap().as_ref(),
        [pat_packet, pmt_packet, first, between].concat()
    );
    let next_segment = p.segment(1).unwrap();
    assert_eq!(&next_segment[2 * TS_PACKET..], second.as_slice());

    // Reset requires fresh tables but keeps normal HLS's MPEG-2 opt-in active.
    p.discontinuity();
    let reset_pat = pat(PMT_PID);
    let reset_pmt = pmt_codec_mpeg2(PMT_PID, VIDEO_PID);
    let reset_i = mpeg2_pes_packet(300_000, 1);
    let next_i = mpeg2_pes_packet(408_000, 1);
    p.feed(&reset_pat);
    p.feed(&reset_pmt);
    p.feed(&reset_i);
    p.feed(&next_i);
    assert_eq!(
        p.segment(2).unwrap().as_ref(),
        [reset_pat, reset_pmt, reset_i].concat()
    );
}

#[test]
fn normal_hls_mpeg2_ceiling_lookahead_cuts_on_i_picture() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 4,
            window_segments: 4,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        Some("Fits exactly".into()),
    );
    p.feed(&pat(PMT_PID));
    p.feed(&pmt_codec_mpeg2(PMT_PID, VIDEO_PID));
    let first = mpeg2_pes_packet(0, 1);
    let second = mpeg2_pes_packet(180_000, 1);
    let third = mpeg2_pes_packet(270_000, 1);
    p.feed(&first); // PAT + PMT + SDT + I fills the configured ceiling
    p.feed(&pcr_packet(VIDEO_PID, 108_000, false, false, 0)); // classified in lookahead
    p.feed(&second); // I in lookahead emits the ceiling-full segment
    let segment = p
        .segment(0)
        .expect("I picture in lookahead closes the full segment");
    assert_eq!(segment.len(), 4 * TS_PACKET);
    assert_eq!(&segment[3 * TS_PACKET..], first.as_slice());
    p.feed(&third);
    let next_segment = p.segment(1).unwrap();
    assert!(next_segment.ends_with(&second));
    assert_eq!(
        media::mpegts::read_sdt_service_name(&segment).as_deref(),
        Some("Fits exactly")
    );
}

#[test]
fn normal_hls_mpeg2_non_i_and_split_pes_cannot_cut_at_target() {
    let p = clean_pkg(20);
    p.feed(&pat(PMT_PID));
    p.feed(&pmt_codec_mpeg2(PMT_PID, VIDEO_PID));
    let first = mpeg2_pes_packet(0, 1);
    let b3 = mpeg2_b3_packet(108_000);
    let p_picture = mpeg2_pes_packet(180_000, 2);
    let b_picture = mpeg2_pes_packet(216_000, 3);
    let next_i = mpeg2_pes_packet(270_000, 1);
    p.feed(&first);
    p.feed(&b3);
    p.feed(&p_picture);
    p.feed(&b_picture);
    assert!(p.segment(0).is_none(), "B3/P/B must not trigger target cut");
    p.feed(&next_i);
    let segment = p.segment(0).expect("next complete I closes the segment");
    assert!(segment.ends_with(&b_picture));
    p.feed(&mpeg2_pes_packet(360_000, 1));
    assert!(p.segment(1).unwrap().ends_with(&next_i));

    let split = clean_pkg(20);
    split.feed(&pat(PMT_PID));
    split.feed(&pmt_codec_mpeg2(PMT_PID, VIDEO_PID));
    let pes = [
        0, 0, 1, 0xe0, 0, 0, 0x80, 0, 0, 0, 0, 1, 0, 0, 8, 0x55, 0x66,
    ];
    let fragment = |bytes: &[u8], pusi: bool| {
        let mut packet = vec![0xff; TS_PACKET];
        packet[0] = 0x47;
        packet[1] = ((VIDEO_PID >> 8) as u8 & 0x1f) | if pusi { 0x40 } else { 0 };
        packet[2] = VIDEO_PID as u8;
        packet[3] = 0x30;
        packet[4] = (TS_PACKET - 5 - bytes.len()) as u8;
        packet[5] = 0;
        let start = 5 + packet[4] as usize;
        packet[start..start + bytes.len()].copy_from_slice(bytes);
        packet
    };
    split.feed(&fragment(&pes[..15], true));
    split.feed(&fragment(&pes[15..], false));
    assert!(
        split.segment(0).is_none(),
        "split PES picture header is rejected"
    );
    split.feed(&mpeg2_pes_packet(108_000, 1));
    split.feed(&mpeg2_pes_packet(216_000, 1));
    assert!(
        split.segment(0).is_some(),
        "a fresh complete I can start HLS"
    );
}

#[test]
fn malformed_pes_timestamps_cannot_start_or_cut_normal_hls() {
    let p = clean_pkg(20);
    p.feed(&pat(PMT_PID));
    p.feed(&pmt_codec_mpeg2(PMT_PID, VIDEO_PID));

    let mut malformed_start = mpeg2_pes_packet(0, 1);
    // PTS is declared, but optional-header data length is zero.
    malformed_start[19] = 0x80;
    p.feed(&malformed_start);
    assert!(p.segment(0).is_none(), "missing PTS cannot start a segment");

    p.feed(&mpeg2_pes_packet(90_000, 1));
    p.feed(&mpeg2_b3_packet(108_000));
    let mut malformed_cut = mpeg2_pes_packet(180_000, 1);
    // Forbidden PTS_DTS_flags = 01 must not provide cut evidence.
    malformed_cut[19] = 0x40;
    p.feed(&malformed_cut);
    assert!(p.segment(0).is_none(), "malformed PES cannot cut a segment");

    p.feed(&mpeg2_pes_packet(270_000, 1));
    assert!(
        p.segment(0).is_some(),
        "a later valid I can start and cut HLS"
    );
}

#[test]
fn strict_mpeg2_hls_title_fallback_and_non_i_rejection() {
    let p = HlsPackager::new(
        HlsConfig {
            segment_packets: 3,
            window_segments: 4,
            segment_duration_ms: 1000,
            ..HlsConfig::default()
        },
        Some("Synthetic title".into()),
    );
    p.begin_generation(
        GenerationId(1),
        tokio::time::Instant::now() + Duration::from_secs(5),
        false,
    );
    p.feed_generation(GenerationId(1), &pat(PMT_PID));
    p.feed_generation(GenerationId(1), &pmt_codec_mpeg2(PMT_PID, VIDEO_PID));
    p.feed_generation(GenerationId(1), &mpeg2_pes_packet(0, 2));
    p.feed_generation(GenerationId(1), &mpeg2_pes_packet(108_000, 3));
    assert!(
        p.segment(0).is_none(),
        "P/B pictures cannot start or cut segments"
    );
    let i = mpeg2_pes_packet(216_000, 1);
    p.feed_generation(GenerationId(1), &i);
    p.feed_generation(GenerationId(1), &mpeg2_pes_packet(324_000, 1));
    let seg = p
        .segment(0)
        .expect("small-title fallback still permits MPEG-2 start");
    assert!(media::mpegts::read_sdt_service_name(&seg).is_none());
    assert!(seg.ends_with(&i));
}

fn pmt_codec_mpeg2(pmt_pid: u16, video_pid: u16) -> Vec<u8> {
    let section_length = 5 + 4 + 5 + 4;
    let mut section = vec![0x02, 0xb0, section_length as u8, 0, 1, 0xc1, 0, 0];
    section.extend_from_slice(&[
        0xe0 | ((video_pid >> 8) as u8 & 0x1f),
        video_pid as u8,
        0xf0,
        0,
        0x02,
        0xe0 | ((video_pid >> 8) as u8 & 0x1f),
        video_pid as u8,
        0xf0,
        0,
    ]);
    section.extend_from_slice(&[0; 4]);
    psi(pmt_pid, &section)
}
fn feed_clean_run_generation(
    p: &HlsPackager,
    generation: GenerationId,
    start_pcr: u64,
    count: usize,
) {
    for packet in [
        pat(PMT_PID),
        pmt(PMT_PID, VIDEO_PID),
        video_access_packet(VIDEO_PID, start_pcr),
    ] {
        p.feed_generation(generation, &packet);
    }
    for i in 1..=count {
        p.feed_generation(
            generation,
            &video_access_packet(VIDEO_PID, start_pcr + i as u64 * 108_000),
        );
    }
}

#[test]
fn rtmp_ingest_joined_mid_stream_yields_segments() {
    let ts = crate::rtmp_ts::test_support::rtmp_stream(8, 50);
    // A viewer joining an RTMP-fed broadcast mid-GOP, long after the publish started.
    let join = (ts.len() / TS_PACKET / 4) * TS_PACKET;
    let p = clean_pkg(65_536);
    p.feed(&ts[join..]);
    assert!(p.is_ready(), "a late joiner must get a complete segment");
}

fn adaptation_only_discontinuity(pid: u16, cc: u8) -> Vec<u8> {
    let mut packet = vec![0xff; TS_PACKET];
    packet[0] = 0x47;
    packet[1] = ((pid >> 8) as u8) & 0x1f;
    packet[2] = pid as u8;
    packet[3] = 0x20 | (cc & 0x0f);
    packet[4] = 183;
    packet[5] = 0x80;
    packet
}

#[test]
fn adaptation_only_non_sdt_discontinuity_dropped_by_audio_keeps_dedup_token() {
    let p = timed_pkg(1000);
    p.feed(&valid_crc(pat(PMT_PID)));
    p.feed(&audio_pmt(&[3, 15], VIDEO_PID));
    // Arm dedup token after PMT is settled (so result.changed does not discard it).
    {
        let mut st = p.state.lock().unwrap();
        st.awaiting_access_point = true;
        st.deduplicate_source_marker = true;
        // Confirm PID 0x0102 (non-selected MPEG audio track) is dropped by audio filter.
        assert!(st
            .audio
            .observe(adaptation_only_discontinuity(0x0102, 1).try_into().unwrap())
            .packet
            .is_none());
    }
    p.feed(&adaptation_only_discontinuity(0x0102, 1));
    let st = p.state.lock().unwrap();
    assert!(st.awaiting_access_point);
    assert!(
        st.deduplicate_source_marker,
        "adaptation-only non-SDT discontinuity dropped by audio filter must preserve dedup token"
    );
}

#[test]
fn adaptation_only_non_sdt_discontinuity_in_scan_keeps_dedup_token() {
    let p = timed_pkg(1000);
    p.feed(&valid_crc(pat(PMT_PID)));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.reset_for_gap(true);
    p.feed(&valid_crc(pat(PMT_PID)));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.feed(&adaptation_only_discontinuity(VIDEO_PID, 2));
    let st = p.state.lock().unwrap();
    assert!(st.awaiting_access_point);
    assert!(
        st.deduplicate_source_marker,
        "adaptation-only non-SDT discontinuity in scan() must preserve dedup token"
    );
}

#[test]
fn an_audio_pmt_learned_after_a_gap_keeps_the_dedup_token() {
    // An audio variant's PMT after the reset reports changed tables. Learning them before
    // the first access point is no new discontinuity, so the marked access point that
    // follows must still be recognised as the source's own marker.
    for audio in [false, true] {
        let p = timed_pkg(1000);
        let table = |p: &HlsPackager| {
            if audio {
                p.feed(&audio_pmt(&[3, 15], VIDEO_PID));
            } else {
                p.feed(&pmt(PMT_PID, VIDEO_PID));
            }
        };
        p.feed(&valid_crc(pat(PMT_PID)));
        table(&p);
        p.reset_for_gap(true);
        p.feed(&valid_crc(pat(PMT_PID)));
        table(&p);
        let st = p.state.lock().unwrap();
        assert!(st.awaiting_access_point);
        assert!(st.deduplicate_source_marker, "audio variant: {audio}");
    }
}

#[test]
fn sdt_and_payload_discontinuities_clear_dedup_token() {
    // Negative case 1: SDT adaptation-only discontinuity in scan() clears dedup token.
    let p = timed_pkg(1000);
    p.feed(&valid_crc(pat(PMT_PID)));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.reset_for_gap(true);
    p.feed(&adaptation_only_discontinuity(SDT_PID, 3));
    assert!(
        !p.state.lock().unwrap().deduplicate_source_marker,
        "SDT discontinuity must clear dedup token"
    );

    // Negative case 2: payload-bearing (afc == 0b11) discontinuity in scan() clears dedup token.
    let p = timed_pkg(1000);
    p.feed(&valid_crc(pat(PMT_PID)));
    p.feed(&pmt(PMT_PID, VIDEO_PID));
    p.reset_for_gap(true);
    p.feed(&pcr_packet(VIDEO_PID, 0, false, true, 0));
    assert!(
        !p.state.lock().unwrap().deduplicate_source_marker,
        "payload-bearing non-access-point discontinuity in scan() must clear dedup token"
    );

    // Negative case 3: payload-bearing discontinuity dropped by audio filter clears dedup token.
    let p = timed_pkg(1000);
    p.feed(&valid_crc(pat(PMT_PID)));
    p.feed(&audio_pmt(&[3, 15], VIDEO_PID));
    {
        let mut st = p.state.lock().unwrap();
        st.awaiting_access_point = true;
        st.deduplicate_source_marker = true;
        assert!(st
            .audio
            .observe(pcr_packet(0x0102, 0, false, true, 0).try_into().unwrap())
            .packet
            .is_none());
    }
    p.feed(&pcr_packet(0x0102, 0, false, true, 0));
    assert!(
        !p.state.lock().unwrap().deduplicate_source_marker,
        "payload-bearing discontinuity dropped by audio filter must clear dedup token"
    );
}

#[tokio::test(start_paused = true)]
async fn replay_timeout_never_bypasses_segment_count_or_converter_generation() {
    let p = clean_pkg(64);
    p.start_replay(true);
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(!p.is_ready());
    feed_one_clean_segment(&p);
    assert!(!p.is_ready());
    // A generation change invalidates normal readiness while replay is outstanding.
    p.begin_generation(
        GenerationId(1),
        tokio::time::Instant::now() + Duration::from_secs(10),
        false,
    );
    tokio::time::advance(Duration::from_millis(501)).await;
    assert!(!p.is_ready());
    feed_one_clean_segment(&p);
    assert!(p.is_ready());
}

#[tokio::test(start_paused = true)]
async fn replay_readiness_is_rechecked_without_another_segment_or_new_media() {
    let p = clean_pkg(64);
    p.start_replay(true);
    feed_one_clean_segment(&p);
    assert!(!p.is_ready());
    p.finish_replay();
    assert!(p.is_ready());

    let slow = clean_pkg(64);
    slow.start_replay(true);
    feed_one_clean_segment(&slow);
    let start = tokio::time::Instant::now();
    assert!(slow.wait_ready(Duration::from_secs(5)).await);
    assert_eq!(start.elapsed(), Duration::from_millis(500));

    let short = clean_pkg(64);
    short.start_replay(true);
    short.finish_replay();
    assert!(!short.is_ready());
    feed_one_clean_segment(&short);
    assert!(short.is_ready());
}

struct RingFeed(tokio::sync::mpsc::Receiver<Bytes>);
#[async_trait::async_trait]
impl stream_core::TsSource for RingFeed {
    async fn next(&mut self) -> Option<Bytes> {
        self.0.recv().await
    }
    fn stats(&self) -> stream_core::SourceStats {
        Default::default()
    }
}

fn ring_session(
    target_ms: u64,
    cap: usize,
) -> (
    tokio::sync::mpsc::Sender<Bytes>,
    Arc<StreamSession>,
    streaming::worker::CleanupTracker,
) {
    let (tx, rx) = tokio::sync::mpsc::channel(128);
    let cleanup = streaming::worker::CleanupTracker::default();
    let session = StreamSession::start_ring(
        Box::new(RingFeed(rx)),
        streaming::session::RingConfig {
            startup: crate::config::StartupBufferConfig {
                target_ms,
                ..Default::default()
            },
            depth: 64,
            max_bytes: cap,
        },
        &cleanup,
        Some(Instant::now()),
    );
    (tx, session, cleanup)
}

#[tokio::test]
async fn late_ts_replays_the_indexed_access_point_with_evicted_tables() {
    // Random-access flags are deliberately absent. Exercise IDR, non-IDR I-only
    // access with an SPS, and the AAC-only gate using a complete single-program PMT.
    for (codec, elementary) in [
        (0x1b, &[0, 0, 1, 0x65, 0x88][..]),
        (
            0x1b,
            &[0, 0, 1, 9, 0x10, 0, 0, 1, 0x67, 0x42, 0, 0, 1, 0x41, 0x88][..],
        ),
        (0x24, &[0, 0, 1, 0x26, 1][..]),
        (0x02, &[0, 0, 1, 0, 0, 8, 0x55, 0x66][..]),
        (0x0f, &[0xff, 0xf1][..]),
    ] {
        let (tx, session, _cleanup) = ring_session(1_000, 4 * TS_PACKET);
        let mut table = pmt(PMT_PID, VIDEO_PID);
        table[17] = codec;
        let tables = [valid_crc(pat(PMT_PID)), valid_crc(table)].concat();
        let mut key = pcr_packet(VIDEO_PID, 90_000, false, false, 0);
        let stream_id = if codec == 0x0f { 0xc0 } else { 0xe0 };
        key[12..21].copy_from_slice(&[0, 0, 1, stream_id, 0, 100, 0x80, 0, 0]);
        key[21..21 + elementary.len()].copy_from_slice(elementary);
        tx.send(Bytes::from(tables.clone())).await.unwrap();
        tx.send(Bytes::from(pcr_packet(VIDEO_PID, 0, false, false, 0)))
            .await
            .unwrap();
        tx.send(Bytes::from([packets(1), key.clone()].concat()))
            .await
            .unwrap();
        let mut cold = session.subscribe();
        // The crossing read releases three packets and is then published live.
        for _ in 0..3 {
            cold.rx.recv().await.unwrap();
        }
        let mut late = session.subscribe();
        let mut gate = media::mpegts::KeyframeGate::new();
        for expected in [tables, key] {
            let StreamEvent::Data(bytes) = late.rx.try_recv().unwrap() else {
                panic!()
            };
            assert_eq!(bytes.as_ref(), expected.as_slice(), "codec {codec}");
            let output = gate.push(&bytes);
            if bytes.len() == TS_PACKET {
                assert!(!output.is_empty());
            } else {
                assert!(output.is_empty());
            }
        }
        assert!(session.stop().await);
    }
}

#[tokio::test]
async fn cold_and_late_hls_use_the_same_unpaced_history() {
    for late in [false, true] {
        let (tx, session, _cleanup) = ring_session(4800, 64 * TS_PACKET);
        let mut cold = session.subscribe();
        let mut rx = (!late).then(|| session.raw_receiver());
        tx.send(Bytes::from(
            [pat(PMT_PID), pmt(PMT_PID, VIDEO_PID)].concat(),
        ))
        .await
        .unwrap();
        for n in 0..=4 {
            tx.send(Bytes::from(video_access_packet(VIDEO_PID, n * 108000)))
                .await
                .unwrap();
        }
        cold.rx.recv().await.unwrap();
        let rx = rx.take().unwrap_or_else(|| session.raw_receiver());
        let p = clean_pkg(64);
        p.start_replay(!rx.replay_complete());
        let (cancel, cancelled) = tokio::sync::watch::channel(false);
        let worker = tokio::spawn(p.clone().run_native(rx, cancelled, None));
        assert!(p.wait_ready(Duration::from_secs(2)).await);
        assert_eq!(p.state.lock().unwrap().segments.len(), 4);
        cancel.send_replace(true);
        worker.await.unwrap();
        assert!(session.stop().await);
    }
}

#[tokio::test]
#[ignore = "bounded release-mode measurement of a late first playlist, with no new arrivals"]
async fn hls_ring_replay_measurement() {
    let media = crate::test_media::stream(625);
    let (tx, session, _cleanup) = ring_session(20_000, 24 << 20);
    let mut cold = session.subscribe();
    for chunk in media.chunks(188 * 1250) {
        tx.send(Bytes::copy_from_slice(chunk)).await.unwrap();
    }
    let mut read = 0;
    while read < media.len() {
        let StreamEvent::Data(bytes) = cold.rx.recv().await.unwrap() else {
            panic!()
        };
        read += bytes.len();
    }
    let stats = session.ring_stats();
    for _ in 0..5 {
        let p = HlsPackager::new(HlsConfig::default(), None);
        let start = Instant::now();
        let rx = session.raw_receiver();
        p.start_replay(!rx.replay_complete());
        let (cancel, cancelled) = tokio::sync::watch::channel(false);
        let worker = tokio::spawn(p.clone().run_native(rx, cancelled, None));
        assert!(p.wait_ready(Duration::from_secs(3)).await);
        let elapsed = start.elapsed();
        let last_end_ms = p
            .state
            .lock()
            .unwrap()
            .segments
            .back()
            .and_then(|s| {
                s.bytes
                    .as_chunks::<TS_PACKET>()
                    .0
                    .iter()
                    .rev()
                    .find_map(|packet| media::mpegts::ts_timing(packet).pcr)
            })
            // The synthetic stream emits a PCR every 40 ms.
            .map(|pcr| pcr / 90 + 40)
            .unwrap();
        println!(
            "late_hls elapsed_us={} retained_ms={} retained_bytes={} last_end_ms={last_end_ms}",
            elapsed.as_micros(),
            stats.retained_ms,
            stats.retained_bytes
        );
        cancel.send_replace(true);
        worker.await.unwrap();
    }
    assert!(session.stop().await);
}

#[tokio::test(start_paused = true)]
async fn converter_deadline_ends_optional_replay_wait() {
    let p = clean_pkg(64);
    p.start_replay(true);
    p.begin_generation(
        GenerationId(1),
        tokio::time::Instant::now() + Duration::from_millis(100),
        false,
    );
    feed_one_clean_segment(&p);
    assert_eq!(p.status(), HlsStatus::Starting);
    tokio::time::advance(Duration::from_millis(100)).await;
    assert_eq!(p.status(), HlsStatus::Ready);
    p.finish_replay();
    assert_eq!(p.status(), HlsStatus::Ready);
}

#[tokio::test(start_paused = true)]
async fn converter_deadline_still_fails_without_current_segments() {
    let p = clean_pkg(64);
    p.start_replay(true);
    feed_one_clean_segment(&p);
    p.begin_generation(
        GenerationId(1),
        tokio::time::Instant::now() + Duration::from_millis(100),
        true,
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    p.finish_replay();
    assert_eq!(p.status(), HlsStatus::Failed(HlsFailure::Deadline));
}
