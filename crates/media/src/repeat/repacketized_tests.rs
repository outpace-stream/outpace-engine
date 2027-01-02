//! Copies whose video is split into packets differently (#967).

use super::tests::{aligned, assert_same, pcr, pes, run, run_at, AUDIO, FRAME, VIDEO};
use super::*;
use crate::mpegts::{TsResync, TS_PACKET_LEN as PKT};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Codec {
    H264,
    Hevc,
}

const CODECS: [Codec; 2] = [Codec::H264, Codec::Hevc];
const GROUP: u64 = 25;
const RESTARTED: u64 = 2_000 * 90_000;

fn random(seed: u64) -> impl FnMut() -> u64 {
    let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    }
}

/// An access unit with its delimiter, parameter sets and one slice of `len` bytes.
fn picture(codec: Codec, key: bool, seed: u64, len: usize) -> Vec<u8> {
    let (delimiter, sets, slice): (&[u8], &[&[u8]], &[u8]) = match (codec, key) {
        (Codec::H264, true) => (&[9, 0xf0], &[&[0x67, 100, 0, 40], &[0x68, 0xee]], &[0x65]),
        (Codec::H264, false) => (&[9, 0xf0], &[], &[0x41]),
        (Codec::Hevc, true) => (
            &[0x46, 1, 0x50],
            &[&[0x40, 1, 12], &[0x42, 1, 1], &[0x44, 1, 0xc0]],
            &[0x26, 1],
        ),
        (Codec::Hevc, false) => (&[0x46, 1, 0x50], &[], &[2, 1]),
    };
    let mut unit = Vec::new();
    for nal in [delimiter].into_iter().chain(sets.iter().copied()) {
        unit.extend([0, 0, 0, 1]);
        unit.extend_from_slice(nal);
    }
    unit.extend([0, 0, 1]);
    unit.extend_from_slice(slice);
    let mut next = random(seed);
    // Never a sync byte, so a cut packet cannot lock by accident.
    unit.extend((0..len).map(|_| next() as u8 & 0x3f | 0x80));
    unit
}

/// Frame `n` of a moving picture.
fn moving(codec: Codec, seed: u64, n: u64) -> Vec<u8> {
    let key = n.is_multiple_of(GROUP);
    let len = if key {
        12_000
    } else {
        4_200 + n as usize * 37 % 900
    };
    picture(codec, key, seed << 32 | (n + 1), len)
}

/// How a muxer splits what it gets.
#[derive(Clone, Copy)]
struct Mux {
    /// A packet with this much stuffing comes every 7 packets.
    stuffing: usize,
    /// Media in the first PES packet of a frame. The rest goes in one without a timestamp.
    first_pes: usize,
    /// Extra bytes in PES headers.
    header: u8,
    /// Program tables come before every frame that is a multiple of this, and within it.
    tables: u64,
    /// Clock references come with every frame that is a multiple of this after the first ones.
    clock: u64,
    first_clock: u64,
}

const A: Mux = Mux {
    stuffing: 0,
    first_pes: usize::MAX,
    header: 0,
    tables: 25,
    clock: 2,
    first_clock: 0,
};
const B: Mux = Mux {
    stuffing: 61,
    first_pes: 2_345,
    header: 3,
    tables: 4,
    clock: 1,
    first_clock: 0,
};

struct Muxer {
    mux: Mux,
    counters: [u8; 4],
    out: Vec<u8>,
}

impl Muxer {
    fn new(mux: Mux) -> Self {
        Self {
            mux,
            counters: [0; 4],
            out: vec![],
        }
    }

    /// One packet: what an adaptation field holds, stuffing, and payload to fill it.
    fn packet(&mut self, pid: u16, start: bool, field: &[u8], stuffing: usize, payload: &[u8]) {
        let slot = match pid {
            0 => 0,
            VIDEO => 1,
            AUDIO => 2,
            _ => 3,
        };
        let space = PKT - 4 - payload.len();
        assert!(space >= stuffing && space >= field.len());
        self.out.extend([
            0x47,
            (pid >> 8) as u8 | if start { 0x40 } else { 0 },
            pid as u8,
            self.counters[slot] | if space > 0 { 0x30 } else { 0x10 },
        ]);
        self.counters[slot] = (self.counters[slot] + 1) & 15;
        if space > 0 {
            let mut bytes = vec![0xff; space];
            if space > 1 {
                bytes[1] = 0;
            }
            bytes[..field.len()].copy_from_slice(field);
            bytes[0] = space as u8 - 1;
            self.out.extend(bytes);
        }
        self.out.extend_from_slice(payload);
    }

    fn tables(&mut self) {
        self.packet(0, true, &[], 0, &[1; PKT - 4]);
        self.packet(0x1000, true, &[], 0, &[2; PKT - 4]);
    }

    fn pes(&mut self, pid: u16, bytes: &[u8], clock: Option<u64>, tables: bool) {
        let mut rest = bytes;
        let mut i = 0;
        while !rest.is_empty() {
            let field = clock.filter(|_| i == 0).map_or(vec![], |t| pcr(t).to_vec());
            let stuffing = if i % 7 == 3 { self.mux.stuffing } else { 0 };
            let space = PKT - 4 - field.len().max(stuffing);
            let (now, later) = rest.split_at(space.min(rest.len()));
            self.packet(pid, i == 0, &field, stuffing, now);
            rest = later;
            i += 1;
            if tables && i == 5 {
                self.tables();
            }
        }
    }

    fn frame(&mut self, n: u64, dts: u64, media: &[u8]) {
        let tables = n.is_multiple_of(self.mux.tables);
        if tables {
            self.tables();
        }
        let header = |mut bytes: Vec<u8>, more: u8| {
            bytes[8] += more;
            bytes.extend(std::iter::repeat_n(0xff, usize::from(more)));
            bytes
        };
        let (first, second) = media.split_at(self.mux.first_pes.min(media.len()));
        let timed = [&header(pes(0xe0, dts), self.mux.header), first].concat();
        let clock = (n % self.mux.clock == self.mux.first_clock).then_some(dts);
        self.pes(VIDEO, &timed, clock, tables && self.mux.tables != A.tables);
        if !second.is_empty() {
            let untimed = header(vec![0, 0, 1, 0xe0, 0, 0, 0x80, 0, 0], self.mux.header);
            self.pes(VIDEO, &[&untimed, second].concat(), None, false);
        }
        let mut next = random(n + 7);
        let sound = (0..300).map(|_| next() as u8 & 0x3f).collect::<Vec<_>>();
        self.pes(AUDIO, &[pes(0xc0, dts), sound].concat(), None, false);
    }
}

/// Frames `range` of a moving picture as `mux` sends them, with their clock shifted.
fn stream(codec: Codec, seed: u64, mux: Mux, range: std::ops::Range<u64>, clock: u64) -> Vec<u8> {
    let mut muxer = Muxer::new(mux);
    for n in range {
        let dts = clock.wrapping_add(n * FRAME) & CLOCK_MASK;
        muxer.frame(n, dts, &moving(codec, seed, n));
    }
    muxer.out
}

/// The elementary stream of one PID.
fn elementary(bytes: &[u8], pid: u16) -> Vec<u8> {
    let mut out = Vec::new();
    for packet in bytes.chunks(PKT).filter(|packet| ts_pid(packet) == pid) {
        if let Some(payload) = ts_payload_offset(packet) {
            out.extend_from_slice(&packet[media_offset(packet, payload)..]);
        }
    }
    out
}

fn assert_media(got: &[u8], want: &[u8], label: &str) {
    for pid in [VIDEO, AUDIO] {
        let (got, want) = (elementary(got, pid), elementary(&aligned(want), pid));
        let at = got.iter().zip(&want).position(|(a, b)| a != b);
        assert!(
            got == want,
            "{label}: pid {pid:#x}: {} bytes instead of {}, first difference at {at:?}",
            got.len(),
            want.len()
        );
    }
}

fn assert_untouched(raw: &[u8], label: &str) {
    let got = run(raw);
    assert!(got.skipped.is_empty(), "{label}: {:?}", got.skipped);
    assert_same(&got.bytes, &aligned(raw));
    assert!(got.gaps.is_empty(), "{label}");
}

#[test]
fn a_repacketized_copy_is_left_out() {
    for codec in CODECS {
        for (first, second) in [(A, B), (B, A)] {
            for clock in [0, RESTARTED, 15 * 3_600 * 90_000] {
                let raw = [
                    stream(codec, 1, first, 0..200, 0),
                    stream(codec, 1, second, 100..300, clock),
                ]
                .concat();
                let got = run(&raw);
                let label = format!("{codec:?} clock {clock}");
                assert_eq!(got.skipped.len(), 1, "{label}");
                // The last one is the one that was cut, where the stream goes on.
                assert_eq!(got.skipped[0].frames, 99, "{label}");
                assert_eq!(got.skipped[0].duration.as_secs(), 3, "{label}");
                assert!(got.gaps.is_empty(), "{label}");
                assert_media(&got.bytes, &stream(codec, 1, A, 0..300, 0), &label);
            }
        }
    }
}

#[test]
fn a_repacketized_copy_goes_on_at_the_byte_where_the_stream_was_cut() {
    for codec in CODECS {
        let sent = stream(codec, 1, A, 0..200, 0);
        let whole = stream(codec, 1, A, 0..230, 0);
        // Every packet of a keyframe and some frames after it, whole and broken.
        let start = stream(codec, 1, A, 0..175, 0).len();
        for clock in [0, RESTARTED] {
            let again = stream(codec, 1, B, 100..230, clock);
            for packet in (3..100).step_by(3) {
                let cut = start + packet * PKT + packet * 37 % PKT;
                let raw = [&sent[..cut], &again].concat();
                let label = format!("{codec:?} clock {clock} packet {packet}");
                let chunk = [1 << 20, 65_536, 7_777][packet % 3];
                let got = run_at(&raw, chunk, |_| Duration::ZERO);
                assert!(got.gaps.is_empty(), "{label}: {:?}", got.gaps);
                assert_eq!(got.skipped.len(), 1, "{label}");
                let counters_go_on = counters_go_on(&got.bytes);
                let (got, want) = (
                    elementary(&got.bytes, VIDEO),
                    elementary(&aligned(&whole), VIDEO),
                );
                assert!(got == want, "{label}: {} of {}", got.len(), want.len());
                assert!(counters_go_on, "{label}");
            }
        }
    }
}

#[test]
fn a_repacketized_copy_sent_twice_is_left_out_twice() {
    for codec in CODECS {
        let raw = [
            stream(codec, 1, A, 0..200, 0),
            stream(codec, 1, B, 100..180, RESTARTED),
            stream(codec, 1, A, 110..190, RESTARTED),
            stream(codec, 1, B, 120..300, 0),
        ]
        .concat();
        let got = run(&raw);
        assert!(!got.skipped.is_empty());
        assert!(got.gaps.is_empty(), "{:?}", got.gaps);
        assert_media(&got.bytes, &stream(codec, 1, A, 0..300, 0), "sent twice");
    }
}

#[test]
fn a_jump_into_a_repacketized_copy_rejoins_where_the_output_stopped() {
    let codec = Codec::H264;
    let sent = stream(codec, 1, A, 0..200, 0);
    let whole = elementary(&stream(codec, 1, A, 0..300, 0), VIDEO);
    let again = stream(codec, 1, B, 50..300, 0);
    let now = Instant::now();
    for i in 0..20 {
        let stopped = stream(codec, 1, A, 0..150, 0).len() + i * 23 * PKT;
        let mut filter = RepeatFilter::new();
        let mut got = filter.push(TsResync::new().push_report(&sent[..stopped]), now);
        filter.reset();
        let landed = (40 + i * 29) * PKT + i;
        let rest = filter.push(TsResync::new().push_report(&again[landed..]), now);
        let at = rest.rejoined.expect("the copy leads back to the output");
        assert!(rest.boundaries.is_empty());
        got.bytes.extend(&rest.bytes[at..]);
        let got = elementary(&got.bytes, VIDEO);
        assert!(
            whole.starts_with(&got) && got.len() > whole.len() - 2_000,
            "{i}"
        );
    }
}

#[test]
fn new_video_after_a_repacketized_copy_is_kept() {
    for codec in CODECS {
        for clock in [0, RESTARTED] {
            let a = stream(codec, 1, A, 0..200, 0);
            let copy = stream(codec, 1, B, 100..150, clock);
            let new = stream(codec, 2, B, 150..260, clock);
            let got = run(&[&a[..], &copy, &new].concat());
            assert_eq!(got.skipped.len(), 1);
            assert_eq!(got.gaps, [a.len()]);
            assert_media(&got.bytes, &[a, new].concat(), "new video");
        }
    }
}

#[test]
fn a_loop_that_is_packetized_again_is_shown_after_a_while() {
    let one = stream(Codec::H264, 1, A, 0..250, 0);
    let again = (1..20).map(|i| {
        stream(
            Codec::H264,
            1,
            [A, B][i % 2],
            0..250,
            i as u64 % 2 * RESTARTED,
        )
    });
    let raw = [one.clone(), again.collect::<Vec<_>>().concat()].concat();
    let rate = raw.len() as f64 / 200.0; // real time
    let got = run_at(&raw, 64 * PKT, |at| {
        Duration::from_secs_f64(at as f64 / rate)
    });
    let shown = got.bytes.len() as f64 / one.len() as f64;
    assert!((14.0..19.0).contains(&shown), "{shown} of 20 loops");
}

/// A group of pictures sent over and over.
fn still(codec: Codec, mux: Mux, frames: std::ops::Range<u64>, group: u64, clock: u64) -> Vec<u8> {
    let mut muxer = Muxer::new(mux);
    for n in frames {
        let key = n.is_multiple_of(group);
        let media = picture(codec, key, n % group, if key { 30_000 } else { 9_000 });
        muxer.frame(n, clock + n * FRAME, &media);
    }
    muxer.out
}

#[test]
fn a_still_picture_or_a_short_group_sent_over_and_over_is_kept() {
    for codec in CODECS {
        for group in [1, 2, 5, 25] {
            for clock in [0, RESTARTED] {
                let raw = [
                    still(codec, A, 0..200, group, 0),
                    still(codec, B, 0..200, group, clock),
                ]
                .concat();
                assert_untouched(&raw, &format!("{codec:?} group {group} clock {clock}"));
            }
        }
    }
}

/// Whether no continuity counter of the video jumps.
fn counters_go_on(bytes: &[u8]) -> bool {
    let video = bytes.chunks(PKT).filter(|packet| ts_pid(packet) == VIDEO);
    let counters: Vec<u8> = video.map(|packet| packet[3] & 15).collect();
    counters.windows(2).all(|two| two[1] == (two[0] + 1) & 15)
}

/// An encoder that starts with the same `lead` every time, and then sends its program.
fn encoder(codec: Codec, seed: u64, mux: Mux, clock: u64, lead: &[Vec<u8>]) -> Vec<u8> {
    let mut muxer = Muxer::new(mux);
    for n in 0..lead.len() as u64 + 100 {
        let program = || moving(codec, seed, n);
        let media = lead.get(n as usize).cloned().unwrap_or_else(program);
        muxer.frame(n, clock + n * FRAME, &media);
    }
    muxer.out
}

/// Two seconds of frames with these sizes: the first one, other keyframes, and the rest.
fn lead(codec: Codec, [first, key, other]: [usize; 3]) -> Vec<Vec<u8>> {
    let size = |n: u64| match n {
        0 => first,
        _ if n.is_multiple_of(GROUP) => key,
        _ => other,
    };
    let frame = |n: u64| picture(codec, n.is_multiple_of(GROUP), n + 1, size(n));
    (0..50).map(frame).collect()
}

/// Other packets, in all frames or only in those that have a clock reference.
const OTHER: [Mux; 4] = [
    B,
    Mux {
        first_clock: 1,
        ..A
    },
    Mux {
        clock: 3,
        first_clock: 1,
        ..A
    },
    Mux {
        clock: 5,
        first_clock: 3,
        ..A
    },
];

/// What encoders that start again send first is kept, whether the filter noticed the first
/// start by its clock or not.
fn assert_starts_are_kept(codec: Codec, lead: &[Vec<u8>], label: &str) {
    for (i, mux) in OTHER.into_iter().enumerate() {
        for clock in [0, 20 * FRAME, RESTARTED] {
            let first = encoder(codec, 1, A, 0, lead);
            let second = encoder(codec, 2, mux, clock, lead);
            let label = format!("{codec:?} {label}, muxer {i}, clock {clock}");
            assert_untouched(&[first, second].concat(), &label);
        }
    }
}

#[test]
fn black_frames_of_an_encoder_that_starts_again_are_kept() {
    for codec in CODECS {
        // Measured with x265 in 4K and with x264 in 1080p.
        for sizes in [[4_400, 280, 280], [1_170, 470, 75]] {
            assert_starts_are_kept(codec, &lead(codec, sizes), "black");
        }
    }
}

#[test]
fn padding_is_no_proof() {
    for codec in CODECS {
        let filler: &[u8] = match codec {
            Codec::H264 => &[0, 0, 1, 12],
            Codec::Hevc => &[0, 0, 1, 38 << 1, 1],
        };
        let mut filled = lead(codec, [1_170, 470, 75]);
        let mut words = filled.clone();
        for frame in &mut filled {
            frame.extend_from_slice(filler);
            frame.resize(12_000, 0xff);
            frame.push(0x80);
        }
        for frame in &mut words {
            frame.extend([0, 0, 3].repeat(4_000));
        }
        assert_starts_are_kept(codec, &filled, "filler");
        assert_starts_are_kept(codec, &words, "zero words");
    }
}

#[test]
fn the_keyframe_of_a_still_picture_is_no_proof() {
    for codec in CODECS {
        for sizes in [[225_000, 200_000, 300], [30_000, 30_000, 900]] {
            assert_starts_are_kept(codec, &lead(codec, sizes), "still picture");
        }
    }
}

#[test]
fn an_encoder_that_starts_with_the_same_large_frames_is_kept() {
    // At a constant rate even a still picture takes many bytes in every frame. There the first
    // start has to be known from its clock.
    for codec in CODECS {
        let lead = lead(codec, [34_000, 30_000, 7_000]);
        for mux in OTHER {
            let raw = [
                stream(codec, 3, A, 0..50, RESTARTED),
                encoder(codec, 1, A, 0, &lead),
                encoder(codec, 2, mux, 0, &lead),
            ]
            .concat();
            assert_untouched(&raw, &format!("{codec:?}"));
        }
    }
}

#[test]
fn an_encoder_that_starts_again_and_is_entered_late_is_kept() {
    // The same opening both times, as large as a programme, but seen from other frames on.
    let run = |codec, seed, mux, clock, from| {
        let mut muxer = Muxer::new(mux);
        for n in from..300 {
            let media = moving(codec, if n < 100 { 9 } else { seed }, n);
            muxer.frame(n, clock + n * FRAME, &media);
        }
        muxer.out
    };
    for codec in CODECS {
        let before = stream(codec, 3, A, 0..50, 2 * RESTARTED);
        for first in [0, 1, 5, 40] {
            for second in [0, 1, 2, 6, 24, 60] {
                for clock in [0, RESTARTED] {
                    let [a, b] = [run(codec, 1, A, 0, first), run(codec, 2, B, clock, second)];
                    let label = format!("{codec:?} from {first}, then {second}, clock {clock}");
                    assert_untouched(&[&before[..], &a, &b].concat(), &label);
                }
            }
        }
    }
}

#[test]
fn a_copy_is_found_once_its_clock_has_run_for_a_while() {
    for codec in CODECS {
        for (start, found) in [(240, false), (260, true)] {
            let raw = [
                stream(codec, 3, A, 0..50, RESTARTED),
                stream(codec, 1, A, 0..300, 0),
                stream(codec, 1, B, start..400, 0),
            ]
            .concat();
            assert_eq!(!run(&raw).skipped.is_empty(), found, "{codec:?} {start}");
        }
    }
}

#[test]
fn a_copy_that_starts_just_before_an_earlier_join_is_left_out() {
    for codec in CODECS {
        let whole = stream(codec, 1, A, 0..200, 0);
        for cut_off in [0, 9 * PKT, 9 * PKT + 77] {
            for start in [47, 52, 58, 59, 60] {
                let first = stream(codec, 1, A, 0..60, 0);
                let raw = [
                    &first[..first.len() - cut_off],
                    &stream(codec, 1, B, 30..100, RESTARTED),
                    &stream(codec, 1, Mux { stuffing: 33, ..B }, start..200, 0),
                ]
                .concat();
                let got = run(&raw);
                let label = format!("{codec:?} cut {cut_off} start {start}");
                assert_eq!(got.skipped.len(), 2, "{label}");
                assert_eq!(got.gaps, [], "{label}");
                let video = elementary(&got.bytes, VIDEO);
                assert!(video == elementary(&whole, VIDEO), "{label}");
            }
        }
    }
}

#[test]
fn one_frame_with_the_same_packets_does_not_make_others_a_copy() {
    // Frame 0 has the same packets, frame 2 has not. The same rule as for other first frames
    // without a clock drops the first two, and then the proof is missing.
    let codec = Codec::H264;
    let lead = lead(codec, [4_400, 280, 280]);
    let second = encoder(codec, 2, Mux { clock: 4, ..A }, 0, &lead);
    let raw = [encoder(codec, 1, A, 0, &lead), second].concat();
    let got = run(&raw);
    assert_eq!(got.skipped.iter().map(|s| s.frames).sum::<u32>(), 2);
    assert_eq!(got.gaps.len(), 1);
}

#[test]
fn a_copy_that_is_too_short_for_the_proof_is_shown() {
    for codec in CODECS {
        for clock in [0, RESTARTED] {
            let a = stream(codec, 1, A, 0..200, 0);
            let copy = stream(codec, 1, B, 100..107, clock);
            let new = stream(codec, 2, B, 107..200, clock);
            let raw = [&a[..], &copy, &new].concat();
            assert_untouched(&raw, &format!("{codec:?} clock {clock}"));
        }
    }
}

/// Every picture twice: as two fields with one decode time, or one after the other.
fn twice(mux: [Mux; 2], range: std::ops::Range<u64>, clock: u64, apart: u64) -> Vec<u8> {
    let mut muxer = Muxer::new(mux[0]);
    for n in range {
        for field in 0..2 {
            muxer.mux = mux[field as usize];
            let dts = clock + n * FRAME + field * apart;
            muxer.frame(n, dts, &moving(Codec::H264, 1, n));
        }
    }
    muxer.out
}

#[test]
fn two_fields_with_one_decode_time_are_one_frame() {
    for clock in [0, RESTARTED] {
        for other in [A, B] {
            let raw = [
                twice([A, A], 0..200, 0, 0),
                twice([other, other], 100..300, clock, 0),
            ]
            .concat();
            let got = run(&raw);
            assert_eq!(got.skipped.len(), 1, "clock {clock}");
            assert!(got.gaps.is_empty(), "clock {clock}");
            let want = elementary(&aligned(&twice([A, A], 0..300, 0, 0)), VIDEO);
            assert!(elementary(&got.bytes, VIDEO) == want, "clock {clock}");
        }
    }
}

/// The second field begins with the same packet as the first, which was sent, but is new.
#[test]
fn a_copy_that_goes_on_between_two_equal_fields_keeps_the_second() {
    let other = Mux {
        header: A.header,
        first_pes: A.first_pes,
        clock: A.clock,
        ..B
    };
    for clock in [0, RESTARTED] {
        let mut sent = Muxer::new(A);
        sent.out = twice([A, A], 0..175, 0, 0);
        sent.frame(175, 175 * FRAME, &moving(Codec::H264, 1, 175));
        let raw = [sent.out, twice([other, other], 100..230, clock, 0)].concat();
        let got = run(&raw);
        assert_eq!(got.skipped.len(), 1, "clock {clock}");
        assert!(got.gaps.is_empty(), "clock {clock}");
        let want = twice([A, A], 0..230, 0, 0);
        assert_media(&got.bytes, &want, &format!("clock {clock}"));
    }
}

#[test]
fn a_copy_with_the_same_packets_needs_only_those_to_be_unique() {
    // The two that show one picture have different packets.
    let raw = [
        twice([A, B], 0..200, 0, FRAME / 2),
        twice([A, B], 100..300, RESTARTED, FRAME / 2),
    ]
    .concat();
    let got = run(&raw);
    assert_eq!(got.skipped.len(), 1);
    assert!(got.gaps.is_empty());
    let want = elementary(&aligned(&twice([A, B], 0..300, 0, FRAME / 2)), VIDEO);
    assert!(elementary(&got.bytes, VIDEO) == want);
}

#[test]
fn a_programme_that_shows_a_clip_again_is_kept() {
    for codec in CODECS {
        // The clock goes on, also over a gap. Only an emitter that goes back repeats itself.
        for gap in [0, 20 * 90_000] {
            let raw = [
                stream(codec, 1, A, 0..200, 0),
                stream(codec, 1, B, 50..150, 150 * FRAME + gap),
                stream(codec, 1, A, 300..400, gap),
            ]
            .concat();
            assert_untouched(&raw, &format!("{codec:?} gap {gap}"));
        }
    }
}

#[test]
fn one_frame_or_a_different_pace_proves_nothing() {
    for codec in CODECS {
        for clock in [0, RESTARTED] {
            let a = stream(codec, 1, A, 0..200, 0);
            let one = stream(codec, 1, B, 100..101, clock);
            let new = stream(codec, 2, B, 101..200, clock);
            let label = format!("{codec:?} clock {clock}");
            assert_untouched(&[&a[..], &one, &new].concat(), &label);
            // The same pictures at half the frame rate.
            let mut slow = Muxer::new(B);
            for n in 100..150 {
                slow.frame(n, clock + (2 * n - 100) * FRAME, &moving(codec, 1, n));
            }
            let got = run(&[&a[..], &slow.out].concat());
            assert!(got.skipped.is_empty(), "{label}");
        }
    }
}

#[test]
fn a_hash_depends_on_the_media_and_not_on_how_it_is_split() {
    let mut next = random(5);
    for len in (0..64).chain([184, 185, 1_000, 5_000]) {
        let mut media: Vec<u8> = (0..len).map(|_| next() as u8).collect();
        let whole = |media: &[u8]| {
            let mut hash = Media::default();
            hash.add(media, 0);
            hash.hash()
        };
        // In packets that are all media, so the fast path is compared with the plain one.
        let want = {
            let mut hash = Media::default();
            for packet in media.chunks(PKT - 4) {
                hash.add(packet, 0);
            }
            hash.hash()
        };
        for _ in 0..50 {
            let (mut hash, mut rest) = (Media::default(), &media[..]);
            while !rest.is_empty() {
                let most = if next().is_multiple_of(2) {
                    20
                } else {
                    PKT - 4
                };
                let (now, later) = rest.split_at(rest.len().min(next() as usize % (most + 1)));
                hash.add(now, 0);
                rest = later;
            }
            assert_eq!((hash.hash(), hash.len), (want, len));
        }
        if (1..=PKT - 4).contains(&len) {
            assert_eq!(whole(&media), want);
            for i in 0..len {
                media[i] ^= 1;
                assert_ne!(whole(&media), want, "byte {i} of {len}");
                media[i] ^= 1;
            }
            if len < PKT - 4 {
                media.push(0);
                assert_ne!(whole(&media), want, "{len} bytes and a zero");
            }
        }
    }
}

#[test]
fn a_trimmed_packet_keeps_its_clock_and_the_media_that_is_new() {
    let mut muxer = Muxer::new(A);
    muxer.packet(VIDEO, true, &pcr(1_234), 0, &[7; PKT - 12]);
    muxer.packet(VIDEO, false, &[], 0, &[7; PKT - 4]);
    muxer.packet(VIDEO, false, &[], 0, &[7; PKT - 5]);
    for original in muxer.out.chunks(PKT) {
        let payload = ts_payload_offset(original).unwrap();
        for sent in payload..PKT {
            let mut packet = original.to_vec();
            trim(&mut packet, sent);
            assert_eq!(ts_payload_offset(&packet), Some(sent));
            assert_eq!(packet[sent..], original[sent..]);
            assert_eq!(has_pcr(&packet), has_pcr(original));
            assert_eq!(
                packet[1] & 0x40 != 0,
                original[1] & 0x40 != 0 && sent == payload
            );
            if has_pcr(original) {
                assert_eq!(packet[5..12], original[5..12]);
            } else if sent > 5 {
                assert_eq!(packet[5], 0);
            }
        }
    }
}

/// `REPEAT_ROUNDS` runs a longer campaign.
#[test]
fn random_cuts_muxers_and_read_sizes_leave_the_original_video() {
    let rounds = std::env::var("REPEAT_ROUNDS").map_or(60, |n| n.parse().unwrap());
    let mut next = random(11);
    let mut below = move |n: usize| (next() >> 7) as usize % n;
    for round in 0..rounds {
        let codec = CODECS[round % 2];
        let mut mux = || Mux {
            stuffing: below(150),
            first_pes: [usize::MAX, 500 + below(5_000)][below(2)],
            header: below(20) as u8,
            tables: 1 + below(25) as u64,
            clock: 1 + below(5) as u64,
            first_clock: 0,
        };
        let (first, second) = (mux(), mux());
        let sent = stream(codec, 1, first, 0..90, 0);
        let from = stream(codec, 1, first, 0..60, 0).len();
        let mut cut = from + below(sent.len() - from);
        if below(2) == 0 {
            cut -= cut % PKT;
        }
        let clock = [0, RESTARTED][below(2)];
        let back = 20 + below(30) as u64;
        let raw = [&sent[..cut], &stream(codec, 1, second, back..120, clock)].concat();
        let chunk = [1 << 20, 100_000, 4_096, 1 + below(50_000)][below(4)];
        let got = run_at(&raw, chunk, |_| Duration::ZERO);
        let label = format!("round {round}: {codec:?} cut {cut} back {back} chunk {chunk}");
        assert_eq!(got.skipped.len(), 1, "{label}");
        // See `random_cuts_copies_and_read_sizes_leave_the_original_stream`.
        let late = raw[cut - cut % PKT + PKT] == 0x47 && !cut.is_multiple_of(PKT);
        let got_video = elementary(&got.bytes, VIDEO);
        let want = elementary(&aligned(&stream(codec, 1, first, 0..120, 0)), VIDEO);
        assert!(
            late || (got_video == want && got.gaps.is_empty()),
            "{label}"
        );
    }
}

#[test]
fn a_first_frame_that_waits_for_the_second_is_not_held_for_long() {
    let codec = Codec::H264;
    let start = Instant::now();
    let mut filter = RepeatFilter::new();
    filter.push(
        TsResync::new().push_report(&stream(codec, 1, A, 0..100, 0)),
        start,
    );
    // Two frames of a copy start, and then only sound follows.
    let copy = stream(codec, 1, B, 50..52, 0);
    let mut resync = TsResync::new();
    let mut sent = copy.clone();
    let mut got = filter.push(resync.push_report(&copy), start).bytes;
    let mut sound = Muxer::new(B);
    for i in 0..10u64 {
        let from = sound.out.len();
        sound.pes(AUDIO, &pes(0xc0, (52 + i) * FRAME), None, false);
        let now = start + Duration::from_secs(i);
        got.extend(
            filter
                .push(resync.push_report(&sound.out[from..]), now)
                .bytes,
        );
    }
    sent.extend(&sound.out);
    assert_same(&got, &aligned(&sent));
}
