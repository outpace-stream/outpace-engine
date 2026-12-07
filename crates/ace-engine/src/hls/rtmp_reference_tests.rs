//! RTMP ingest remuxing checked against FFmpeg as the reference: an encoder's real FLV output
//! (H.264 with B-frames, AAC) goes through the same parsers the RTMP server uses and
//! `RtmpTsMuxer`, and the result must decode as completely and cleanly as FFmpeg's own
//! `-c copy -f mpegts` remux of the same input, including for a viewer who joins mid-stream
//! and across a publisher restart. Needs `ffmpeg` and `ffprobe` on PATH; skipped without
//! them, except under CI, where a missing tool fails the test.

use super::*;
use crate::rtmp_ts::RtmpTsMuxer;
use bytes::{Buf, Bytes};
use rtmp_rs::media::{AacData, H264Data};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "outpace-rtmp-reference-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn tools_available() -> bool {
    let works = |tool: &str| {
        Command::new(tool)
            .arg("-version")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    };
    if works("ffmpeg") && works("ffprobe") {
        return true;
    }
    assert!(
        std::env::var_os("CI").is_none(),
        "CI must provide ffmpeg and ffprobe for the RTMP reference test"
    );
    eprintln!("skipping RTMP reference test: ffmpeg or ffprobe is unavailable");
    false
}

fn run(command: &mut Command) -> String {
    let output = command.stdin(Stdio::null()).output().unwrap();
    assert!(output.status.success(), "{command:?} failed: {output:?}");
    String::from_utf8(output.stdout).unwrap()
}

/// Decode errors FFmpeg reports for `path` (empty when it decodes cleanly).
fn decode_errors(path: &Path) -> String {
    let output = Command::new("ffmpeg")
        .args(["-hide_banner", "-v", "error", "-i"])
        .arg(path)
        .args(["-f", "null", "-"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(output.status.success(), "ffmpeg could not read {path:?}");
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// Decoded frame counts per stream type, as `codec_type,count` lines in stream order.
fn frame_counts(path: &Path) -> String {
    run(Command::new("ffprobe")
        .args(["-v", "error", "-count_frames", "-show_entries"])
        .args(["stream=codec_type,nb_read_frames", "-of", "csv=p=0"])
        .arg(path))
}

/// One RTMP publish of an FLV file: each tag body goes through the rtmp-rs parsers the
/// RTMP server uses, then a fresh `RtmpTsMuxer`.
fn publish(flv: &[u8]) -> Vec<u8> {
    let mut flv = Bytes::copy_from_slice(flv);
    flv.advance(9 + 4); // FLV header and the first PreviousTagSize.
    let mut muxer = RtmpTsMuxer::new();
    let mut ts = Vec::new();
    while flv.remaining() >= 11 {
        let kind = flv.get_u8();
        let size = (usize::from(flv.get_u16()) << 8) | usize::from(flv.get_u8());
        let low = (u32::from(flv.get_u16()) << 8) | u32::from(flv.get_u8());
        let timestamp = low | (u32::from(flv.get_u8()) << 24);
        flv.advance(3); // Stream id.
        let mut body = flv.split_to(size);
        flv.advance(4); // PreviousTagSize.
        match kind {
            9 => {
                body.advance(1); // Frame type and codec id.
                let frame = H264Data::parse(body, 4).unwrap();
                ts.extend(muxer.push_video(&frame, timestamp));
            }
            8 => {
                body.advance(1); // Sound format.
                let frame = AacData::parse(body).unwrap();
                ts.extend(muxer.push_audio(&frame, timestamp));
            }
            _ => {}
        }
    }
    ts
}

/// PTS of the first video PES that starts in `ts`.
fn first_video_pts(ts: &[u8]) -> u64 {
    let packet = ts
        .as_chunks::<TS_PACKET>()
        .0
        .iter()
        .find(|p| ts_pid(*p) == 0x0100 && p[1] & 0x40 != 0)
        .expect("a video PES start");
    let at = if packet[3] & 0x20 != 0 {
        5 + packet[4] as usize
    } else {
        4
    };
    let b = &packet[at + 9..at + 14];
    (u64::from(b[0] >> 1 & 0x07) << 30)
        | (u64::from(b[1]) << 22)
        | (u64::from(b[2] >> 1) << 15)
        | (u64::from(b[3]) << 7)
        | u64::from(b[4] >> 1)
}

#[test]
fn rtmp_remux_decodes_like_ffmpeg_for_late_joiners_and_restarts() {
    if !tools_available() {
        return;
    }
    let dir = TempDir::new();
    let flv_path = dir.path("in.flv");
    // 15 fps keeps video slower than the 40 ms clock interval, so audio drives PCRs too.
    run(Command::new("ffmpeg")
        .args(["-hide_banner", "-v", "error", "-y"])
        .args(["-f", "lavfi", "-i", "testsrc2=size=320x180:rate=15"])
        .args(["-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000"])
        .args([
            "-t", "8", "-c:v", "libx264", "-preset", "veryfast", "-bf", "2",
        ])
        .args(["-g", "30", "-keyint_min", "30", "-sc_threshold", "0"])
        .args(["-pix_fmt", "yuv420p", "-c:a", "aac", "-f", "flv"])
        .arg(&flv_path));
    let flv = std::fs::read(&flv_path).unwrap();

    // The whole publish decodes as completely and cleanly as FFmpeg's own remux.
    let reference = dir.path("reference.ts");
    run(Command::new("ffmpeg")
        .args(["-hide_banner", "-v", "error", "-y", "-i"])
        .arg(&flv_path)
        .args(["-c", "copy", "-f", "mpegts"])
        .arg(&reference));
    let first = publish(&flv);
    let ours = dir.path("ours.ts");
    std::fs::write(&ours, &first).unwrap();
    assert_eq!(decode_errors(&ours), "");
    assert_eq!(frame_counts(&ours), frame_counts(&reference));

    // A viewer joins mid-GOP, then the publisher restarts with timestamps from zero.
    let second = publish(&flv);
    let join = (first.len() * 3 / 8 / TS_PACKET) * TS_PACKET;
    let p = HlsPackager::new(
        HlsConfig {
            window_segments: 32,
            segment_duration_ms: 1000,
            startup_segments: 1,
            ..HlsConfig::default()
        },
        None,
    );
    p.feed(&first[join..]);
    p.feed(&second);
    let st = p.state.lock().unwrap();
    // Keyframes every 2 s: the joiner gets 4-6 s of the first publish (the open 6-8 s run is
    // discarded at the restart), then 0-2, 2-4 and 4-6 s of the second.
    let durations: Vec<f32> = st.segments.iter().map(|s| s.duration).collect();
    assert_eq!(durations, [2.0; 4], "segment durations");
    let restart = st
        .segments
        .iter()
        .position(|segment| segment.discontinuity)
        .expect("the restart is marked as a discontinuity");
    assert_eq!(restart, 1, "one segment from the first publish precedes it");
    assert_eq!(
        first_video_pts(&st.segments[restart].bytes),
        first_video_pts(&second),
        "the restarted publish keeps its first keyframe"
    );
    for (i, segment) in st.segments.iter().enumerate() {
        assert_eq!(ts_pid(&segment.bytes), 0, "segment {i} opens with a PAT");
        let path = dir.path(&format!("segment{i}.ts"));
        std::fs::write(&path, &segment.bytes).unwrap();
        assert_eq!(decode_errors(&path), "", "segment {i} decodes cleanly");
    }
}
