//! Narrow RTMP H.264/AAC to MPEG-TS remuxing for broadcast ingest.

use rtmp_rs::media::aac::{generate_adts_header, AudioSpecificConfig};
use rtmp_rs::media::h264::{AvcConfig, NaluIterator};
use rtmp_rs::media::{AacData, H264Data};

const PAT_PID: u16 = 0x0000;
const PMT_PID: u16 = 0x1000;
const VIDEO_PID: u16 = 0x0100;
const AUDIO_PID: u16 = 0x0101;
const VIDEO_STREAM_ID: u8 = 0xe0;
const AUDIO_STREAM_ID: u8 = 0xc0;
const TS_PAYLOAD: usize = 184;
/// PTS/DTS run this far (90 kHz) ahead of the PCR, as ffmpeg's default `muxdelay` does, so
/// the clock never passes a frame's decode time, not even at timestamp zero.
const PCR_DELAY_90K: u64 = 63_000;
/// PAT/PMT go before every keyframe; this caps the gap (in RTMP timestamp ms) when keyframes
/// are sparse or video is absent, so a joiner always finds tables soon.
const PSI_INTERVAL_MS: u32 = 500;

/// Remuxes RTMP H.264/AAC into MPEG-TS that a viewer can join at any keyframe: PAT/PMT
/// precede every keyframe, video PES starts carry the PCR, and keyframes set
/// `random_access_indicator`.
pub struct RtmpTsMuxer {
    video_config: Option<AvcConfig>,
    audio_config: Option<AudioSpecificConfig>,
    pat_cc: u8,
    pmt_cc: u8,
    video_cc: u8,
    audio_cc: u8,
    /// RTMP timestamp of the last PAT/PMT, `None` before the first.
    last_tables_ms: Option<u32>,
}

impl Default for RtmpTsMuxer {
    fn default() -> Self {
        Self::new()
    }
}

/// Adaptation-field content for a PES-start packet.
#[derive(Clone, Copy, Default)]
struct StartFlags {
    random_access: bool,
    pcr: Option<u64>,
}

impl RtmpTsMuxer {
    pub fn new() -> Self {
        Self {
            video_config: None,
            audio_config: None,
            pat_cc: 0,
            pmt_cc: 0,
            video_cc: 0,
            audio_cc: 0,
            last_tables_ms: None,
        }
    }

    pub fn push_video(&mut self, frame: &H264Data, timestamp_ms: u32) -> Vec<u8> {
        match frame {
            H264Data::SequenceHeader(config) => {
                self.video_config = Some(config.clone());
                Vec::new()
            }
            H264Data::Frame {
                keyframe,
                composition_time,
                nalus,
            } => {
                let Some(config) = self.video_config.as_ref() else {
                    return Vec::new();
                };
                let mut access_unit = Vec::new();
                access_unit.extend_from_slice(&[0x00, 0x00, 0x00, 0x01, 0x09, 0xf0]);
                if *keyframe {
                    for sps in &config.sps {
                        push_annex_b_nalu(&mut access_unit, sps);
                    }
                    for pps in &config.pps {
                        push_annex_b_nalu(&mut access_unit, pps);
                    }
                }
                for nalu in NaluIterator::new(nalus.as_ref(), config.nalu_length_size) {
                    push_annex_b_nalu(&mut access_unit, nalu);
                }
                let decode = pts90(timestamp_ms);
                let pts_ms = timestamp_ms.saturating_add((*composition_time).max(0) as u32);
                let flags = StartFlags {
                    random_access: *keyframe,
                    pcr: Some(decode),
                };
                self.packetize_pes(
                    VIDEO_PID,
                    VIDEO_STREAM_ID,
                    timestamp_ms,
                    *keyframe,
                    decode + PCR_DELAY_90K,
                    Some(pts90(pts_ms) + PCR_DELAY_90K),
                    flags,
                    &access_unit,
                )
            }
            H264Data::EndOfSequence => Vec::new(),
        }
    }

    pub fn push_audio(&mut self, frame: &AacData, timestamp_ms: u32) -> Vec<u8> {
        match frame {
            AacData::SequenceHeader(config) => {
                self.audio_config = Some(config.clone());
                Vec::new()
            }
            AacData::Frame { data } => {
                let Some(config) = self.audio_config.as_ref() else {
                    return Vec::new();
                };
                let mut aac = Vec::with_capacity(7 + data.len());
                aac.extend_from_slice(&generate_adts_header(config, data.len()));
                aac.extend_from_slice(data);
                let pts = pts90(timestamp_ms) + PCR_DELAY_90K;
                self.packetize_pes(
                    AUDIO_PID,
                    AUDIO_STREAM_ID,
                    timestamp_ms,
                    false,
                    pts,
                    None,
                    StartFlags::default(),
                    &aac,
                )
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn packetize_pes(
        &mut self,
        pid: u16,
        stream_id: u8,
        timestamp_ms: u32,
        keyframe: bool,
        dts: u64,
        pts: Option<u64>,
        flags: StartFlags,
        payload: &[u8],
    ) -> Vec<u8> {
        let mut out = Vec::new();
        let tables_due = match self.last_tables_ms {
            None => true,
            Some(last) => keyframe || timestamp_ms.wrapping_sub(last) >= PSI_INTERVAL_MS,
        };
        if tables_due {
            self.write_tables(&mut out);
            self.last_tables_ms = Some(timestamp_ms);
        }
        let pes = pes_packet(stream_id, dts, pts, payload);
        let cc = if pid == VIDEO_PID {
            &mut self.video_cc
        } else {
            &mut self.audio_cc
        };
        write_ts_payload(&mut out, pid, cc, Some(flags), &pes);
        out
    }

    fn write_tables(&mut self, out: &mut Vec<u8>) {
        let pat = pat_section();
        let pmt = pmt_section();
        write_ts_payload(
            out,
            PAT_PID,
            &mut self.pat_cc,
            Some(StartFlags::default()),
            &pat,
        );
        write_ts_payload(
            out,
            PMT_PID,
            &mut self.pmt_cc,
            Some(StartFlags::default()),
            &pmt,
        );
    }
}

fn push_annex_b_nalu(out: &mut Vec<u8>, nalu: &[u8]) {
    out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
    out.extend_from_slice(nalu);
}

fn pts90(ms: u32) -> u64 {
    u64::from(ms) * 90
}

fn pes_packet(stream_id: u8, dts: u64, pts: Option<u64>, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(19 + payload.len());
    out.extend_from_slice(&[0x00, 0x00, 0x01, stream_id]);
    out.extend_from_slice(&[0x00, 0x00]);
    out.push(0x80);
    match pts {
        Some(pts) if pts != dts => {
            out.push(0xc0);
            out.push(10);
            write_ts_timestamp(&mut out, 0x03, pts);
            write_ts_timestamp(&mut out, 0x01, dts);
        }
        Some(pts) => {
            out.push(0x80);
            out.push(5);
            write_ts_timestamp(&mut out, 0x02, pts);
        }
        None => {
            out.push(0x80);
            out.push(5);
            write_ts_timestamp(&mut out, 0x02, dts);
        }
    }
    out.extend_from_slice(payload);
    out
}

fn write_ts_timestamp(out: &mut Vec<u8>, prefix: u8, ts: u64) {
    let ts = ts & 0x1ffffffff;
    out.push((prefix << 4) | (((ts >> 30) as u8 & 0x07) << 1) | 1);
    out.push((ts >> 22) as u8);
    out.push((((ts >> 15) as u8 & 0x7f) << 1) | 1);
    out.push((ts >> 7) as u8);
    out.push(((ts as u8 & 0x7f) << 1) | 1);
}

/// Split `payload` into TS packets on `pid`. `start` marks a unit start (PUSI on the first
/// packet) and carries that packet's adaptation-field flags; the last packet is padded with
/// adaptation-field stuffing.
fn write_ts_payload(
    out: &mut Vec<u8>,
    pid: u16,
    cc: &mut u8,
    start: Option<StartFlags>,
    payload: &[u8],
) {
    let mut rest = payload;
    let mut first = true;
    while !rest.is_empty() {
        let flags = if first { start } else { None };
        let payload_start = flags.is_some();
        let flags = flags.unwrap_or_default();
        let flag_byte = (u8::from(flags.random_access) << 6) | (u8::from(flags.pcr.is_some()) << 4);
        // Adaptation bytes (length byte included) this packet needs before any stuffing.
        let required = match (flag_byte, flags.pcr) {
            (0, _) => 0,
            (_, Some(_)) => 2 + 6,
            (_, None) => 2,
        };
        let take = rest.len().min(TS_PAYLOAD - required);
        let adaptation = TS_PAYLOAD - take;

        out.push(0x47);
        out.push((u8::from(payload_start) << 6) | ((pid >> 8) as u8 & 0x1f));
        out.push(pid as u8);
        out.push(if adaptation > 0 { 0x30 } else { 0x10 } | (*cc & 0x0f));
        *cc = (*cc + 1) & 0x0f;

        if adaptation > 0 {
            out.push(adaptation as u8 - 1);
            if adaptation > 1 {
                out.push(flag_byte);
                let mut written = 2;
                if let Some(pcr) = flags.pcr {
                    write_pcr(out, pcr);
                    written += 6;
                }
                out.extend(std::iter::repeat_n(0xff, adaptation - written));
            }
        }

        out.extend_from_slice(&rest[..take]);
        rest = &rest[take..];
        first = false;
    }
}

/// A 33-bit 90 kHz PCR base with a zero 27 MHz extension.
fn write_pcr(out: &mut Vec<u8>, pcr: u64) {
    let base = pcr & 0x1_ffff_ffff;
    out.extend_from_slice(&[
        (base >> 25) as u8,
        (base >> 17) as u8,
        (base >> 9) as u8,
        (base >> 1) as u8,
        ((base as u8 & 1) << 7) | 0x7e,
        0x00,
    ]);
}

fn pat_section() -> Vec<u8> {
    let mut section = vec![
        0x00,
        0x00,
        0xb0,
        0x0d,
        0x00,
        0x01,
        0xc1,
        0x00,
        0x00,
        0x00,
        0x01,
        0xf0 | ((PMT_PID >> 8) as u8 & 0x1f),
        PMT_PID as u8,
    ];
    let crc = ace_media::mpegts::mpeg_crc32(&section[1..]);
    section.extend_from_slice(&crc.to_be_bytes());
    section
}

fn pmt_section() -> Vec<u8> {
    let section_len = 9 + 5 + 5 + 4;
    let mut section = vec![
        0x00,
        0x02,
        0xb0 | ((section_len >> 8) as u8 & 0x0f),
        section_len as u8,
        0x00,
        0x01,
        0xc1,
        0x00,
        0x00,
        0xe0 | ((VIDEO_PID >> 8) as u8 & 0x1f),
        VIDEO_PID as u8,
        0xf0,
        0x00,
        0x1b,
        0xe0 | ((VIDEO_PID >> 8) as u8 & 0x1f),
        VIDEO_PID as u8,
        0xf0,
        0x00,
        0x0f,
        0xe0 | ((AUDIO_PID >> 8) as u8 & 0x1f),
        AUDIO_PID as u8,
        0xf0,
        0x00,
    ];
    let crc = ace_media::mpegts::mpeg_crc32(&section[1..]);
    section.extend_from_slice(&crc.to_be_bytes());
    section
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::RtmpTsMuxer;
    use bytes::Bytes;
    use rtmp_rs::media::aac::AudioSpecificConfig;
    use rtmp_rs::media::h264::AvcConfig;
    use rtmp_rs::media::{AacData, H264Data};

    pub(crate) fn avc_config() -> AvcConfig {
        AvcConfig {
            profile: 100,
            compatibility: 0,
            level: 31,
            nalu_length_size: 4,
            sps: vec![Bytes::from_static(&[0x67, 0x64, 0x00, 0x1f])],
            pps: vec![Bytes::from_static(&[0x68, 0xef, 0x38])],
            raw: Bytes::new(),
        }
    }

    pub(crate) fn aac_config() -> AudioSpecificConfig {
        AudioSpecificConfig::parse(Bytes::from_static(&[0x12, 0x10])).unwrap()
    }

    /// `seconds` of synthetic RTMP-ingested media: 25 fps video with a keyframe every
    /// `gop` frames (each frame large enough to span several TS packets) and AAC every
    /// ~21 ms, muxed as the broadcast ingest does.
    pub(crate) fn rtmp_stream(seconds: u32, gop: u32) -> Vec<u8> {
        let mut muxer = RtmpTsMuxer::new();
        let mut out = Vec::new();
        out.extend(muxer.push_video(&H264Data::SequenceHeader(avc_config()), 0));
        out.extend(muxer.push_audio(&AacData::SequenceHeader(aac_config()), 0));
        let mut next_audio_ms = 0u32;
        for frame in 0..seconds * 25 {
            let ts = frame * 40;
            while next_audio_ms <= ts {
                out.extend(muxer.push_audio(
                    &AacData::Frame {
                        data: Bytes::from(vec![0x21; 200]),
                    },
                    next_audio_ms,
                ));
                next_audio_ms += 21;
            }
            let keyframe = frame % gop == 0;
            let mut nalu = vec![if keyframe { 0x65 } else { 0x41 }];
            nalu.resize(1500, 0x88);
            let mut nalus = (nalu.len() as u32).to_be_bytes().to_vec();
            nalus.extend_from_slice(&nalu);
            out.extend(muxer.push_video(
                &H264Data::Frame {
                    keyframe,
                    composition_time: 0,
                    nalus: Bytes::from(nalus),
                },
                ts,
            ));
        }
        out
    }
}

#[cfg(test)]
mod bench {
    use super::test_support::{aac_config, avc_config};
    use super::RtmpTsMuxer;
    use bytes::Bytes;
    use rtmp_rs::media::{AacData, H264Data};
    use std::time::Instant;

    /// Bounded RTMP→TS mux throughput: 10 minutes of 1080p60-like input (about 8 Mbit/s,
    /// 2 s GOP, AAC every ~21 ms). Run in release:
    /// `cargo test --release -p ace-engine --lib rtmp_mux_measurement -- --ignored --nocapture`
    #[test]
    #[ignore = "release-mode measurement"]
    fn rtmp_mux_measurement() {
        let frame = |keyframe: bool| {
            let size = if keyframe { 120_000 } else { 15_000 };
            let mut nalus = (size as u32).to_be_bytes().to_vec();
            nalus.push(if keyframe { 0x65 } else { 0x41 });
            nalus.resize(4 + size, 0x88);
            Bytes::from(nalus)
        };
        let (key, delta, audio) = (frame(true), frame(false), Bytes::from(vec![0x21; 340]));
        for trial in 0..=3 {
            let mut muxer = RtmpTsMuxer::new();
            muxer.push_video(&H264Data::SequenceHeader(avc_config()), 0);
            muxer.push_audio(&AacData::SequenceHeader(aac_config()), 0);
            let (mut bytes, mut next_audio) = (0usize, 0u32);
            let start = Instant::now();
            for n in 0..36_000u32 {
                let ts = n * 50 / 3;
                while next_audio <= ts {
                    let data = audio.clone();
                    bytes += muxer.push_audio(&AacData::Frame { data }, next_audio).len();
                    next_audio += 21;
                }
                let keyframe = n % 120 == 0;
                let nalus = if keyframe { key.clone() } else { delta.clone() };
                let video = H264Data::Frame {
                    keyframe,
                    composition_time: 0,
                    nalus,
                };
                bytes += muxer.push_video(&video, ts).len();
            }
            let seconds = start.elapsed().as_secs_f64();
            if trial != 0 {
                println!("{{\"frames\":36000,\"trial\":{trial},\"seconds\":{seconds:.6},\"output_bytes\":{bytes}}}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{aac_config, avc_config, rtmp_stream};
    use super::*;
    use ace_media::mpegts::{ts_pid, ts_timing, VideoAccessPointState, TS_PACKET_LEN};
    use bytes::Bytes;
    use rtmp_rs::media::aac::generate_adts_header;
    use rtmp_rs::media::{AacData, H264Data};

    #[test]
    fn muxer_emits_aligned_ts_for_h264_and_aac() {
        let mut muxer = RtmpTsMuxer::new();
        let mut out = Vec::new();

        out.extend(muxer.push_video(&H264Data::SequenceHeader(avc_config()), 0));
        out.extend(muxer.push_audio(&AacData::SequenceHeader(aac_config()), 0));
        out.extend(muxer.push_video(
            &H264Data::Frame {
                keyframe: true,
                composition_time: 0,
                nalus: Bytes::from_static(&[0x00, 0x00, 0x00, 0x05, 0x65, 0x88, 0x84, 0x21, 0xa0]),
            },
            40,
        ));
        out.extend(muxer.push_audio(
            &AacData::Frame {
                data: Bytes::from_static(&[0x21, 0x10, 0x56, 0xe5]),
            },
            42,
        ));

        assert!(!out.is_empty());
        assert_eq!(out.len() % ace_media::mpegts::TS_PACKET_LEN, 0);
        assert!(out.chunks(188).all(|packet| packet[0] == 0x47));

        let adts = generate_adts_header(&aac_config(), 4);
        assert!(
            out.windows(adts.len()).any(|window| window == adts),
            "AAC frames must be wrapped in ADTS before MPEG-TS muxing"
        );
        assert!(
            out.windows(4)
                .any(|window| window == [0x00, 0x00, 0x00, 0x01]),
            "H.264 frames must be converted to Annex B start-code form"
        );
    }

    #[test]
    fn psi_section_lengths_match_encoded_payloads() {
        for section in [pat_section(), pmt_section()] {
            let section_length = (usize::from(section[2] & 0x0f) << 8) | usize::from(section[3]);
            assert_eq!(
                section_length,
                section.len() - 4,
                "PSI section_length must cover bytes after length field through CRC"
            );
        }
    }

    fn packets(ts: &[u8]) -> impl Iterator<Item = &[u8; TS_PACKET_LEN]> {
        ts.as_chunks::<TS_PACKET_LEN>().0.iter()
    }

    #[test]
    fn viewer_joining_mid_stream_finds_tables_before_a_keyframe() {
        let ts = rtmp_stream(6, 50);
        // Join at a packet boundary well after the first keyframe, mid-GOP.
        let join = (ts.len() / TS_PACKET_LEN / 3) * TS_PACKET_LEN;
        let mut access = VideoAccessPointState::new();
        let mut joinable = 0;
        for packet in packets(&ts[join..]) {
            if access.observe(packet) && access.table_prefix().is_some() {
                joinable += 1;
            }
        }
        assert!(joinable >= 1, "a late joiner must lock on a later keyframe");
    }

    #[test]
    fn keyframes_carry_tables_rai_and_pcr_and_counters_stay_continuous() {
        let ts = rtmp_stream(4, 25);
        let mut previous: Option<u16> = None;
        let mut counters = std::collections::HashMap::new();
        let mut keyframes = 0;
        let mut video_starts = 0;
        for packet in packets(&ts) {
            let pid = ts_pid(packet);
            let cc = packet[3] & 0x0f;
            if let Some(last) = counters.insert(pid, cc) {
                assert_eq!(cc, (last + 1) & 0x0f, "continuity on PID {pid:#x}");
            }
            let pusi = packet[1] & 0x40 != 0;
            if pid == VIDEO_PID && pusi {
                video_starts += 1;
                let timing = ts_timing(packet);
                assert!(timing.pcr.is_some(), "every video PES start carries a PCR");
                let rai = packet[3] & 0x20 != 0 && packet[4] > 0 && packet[5] & 0x40 != 0;
                let es = &packet[4 + 1 + packet[4] as usize..];
                let pes_header = 9 + es[8] as usize;
                let idr = es[pes_header..].windows(5).any(|w| w == [0, 0, 0, 1, 0x67]);
                assert_eq!(rai, idr, "RAI marks exactly the keyframes");
                if rai {
                    keyframes += 1;
                    assert_eq!(previous, Some(PMT_PID), "PMT directly precedes a keyframe");
                    let dts = pes_dts(es);
                    let pcr = timing.pcr.unwrap();
                    assert_eq!(dts - pcr, PCR_DELAY_90K, "PCR trails DTS by the mux delay");
                }
            }
            previous = Some(pid);
        }
        assert_eq!(keyframes, 4);
        assert_eq!(video_starts, 100);
    }

    #[test]
    fn tables_repeat_on_the_interval_without_keyframes() {
        let mut muxer = RtmpTsMuxer::new();
        muxer.push_audio(&AacData::SequenceHeader(aac_config()), 0);
        let mut tables = 0;
        for ms in (0..2_000).step_by(20) {
            let out = muxer.push_audio(
                &AacData::Frame {
                    data: bytes::Bytes::from_static(&[0x21, 0x10]),
                },
                ms,
            );
            tables += packets(&out).filter(|p| ts_pid(*p) == PAT_PID).count();
        }
        assert_eq!(tables, 4, "PAT every {PSI_INTERVAL_MS} ms over 2 s");
    }

    fn pes_dts(es: &[u8]) -> u64 {
        // PTS+DTS flags (0xc0) put DTS at bytes 14..19; PTS-only puts PTS at 9..14.
        let at = if es[7] & 0xc0 == 0xc0 { 14 } else { 9 };
        let b = &es[at..at + 5];
        (u64::from(b[0] >> 1 & 0x07) << 30)
            | (u64::from(b[1]) << 22)
            | (u64::from(b[2] >> 1) << 15)
            | (u64::from(b[3]) << 7)
            | u64::from(b[4] >> 1)
    }
}
