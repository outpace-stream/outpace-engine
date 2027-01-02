//! Media rate of a live stream, measured from the program clock inside separate blocks of it.
//!
//! [`BlockPace::measure`] reads one block, which may start and end anywhere in a packet, and
//! [`total`] adds blocks up. Only the distance between two program clock references (PCR) that
//! follow each other counts, as bytes and as media time together. A clock that jumped, and the
//! bytes around the jump, are left out instead of being guessed.
use crate::mpegts::{find_sync_offset, ts_timing, TS_PACKET_LEN, TS_SYNC};
use std::time::Duration;

const PCR_MODULUS: u64 = 1 << 33;
const PCR_HZ: u64 = 90_000;
/// Longest step between two PCRs that counts as media, like the startup buffer's. The clock
/// going back is a step of hours on its 26 h circle, so this leaves it out too.
const MAX_PCR_STEP: u64 = 5 * PCR_HZ;

/// Bytes of the stream and the media time they carry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Pace {
    bytes: u64,
    ticks: u64,
}

impl Pace {
    /// The media time measured.
    pub fn duration(self) -> Duration {
        Duration::from_micros(self.ticks.saturating_mul(1_000_000) / PCR_HZ)
    }

    /// Stream bytes per second of media, at least 1. `None` before any media time is measured.
    pub fn bytes_per_second(self) -> Option<u64> {
        let rate = u128::from(self.bytes) * u128::from(PCR_HZ) / u128::from(self.ticks.max(1));
        (self.ticks > 0).then(|| u64::try_from(rate).unwrap_or(u64::MAX).max(1))
    }

    fn add(&mut self, from: Mark, to: Mark, bytes: u64) {
        let ticks = (to.pcr + PCR_MODULUS - from.pcr) % PCR_MODULUS;
        if ticks <= MAX_PCR_STEP && !to.discontinuity {
            self.bytes += bytes;
            self.ticks += ticks;
        }
    }
}

/// One PCR and where its packet starts in the block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Mark {
    pcr: u64,
    at: u64,
    /// The clock is declared to start again between the PCR before this one and this one.
    discontinuity: bool,
}

/// The clock of one block of a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockPace {
    len: u64,
    /// The PID whose clock was read, with its first and last PCR.
    clock: Option<(u16, Mark, Mark)>,
    inside: Pace,
    /// A discontinuity was declared after the last PCR.
    broken_end: bool,
}

impl BlockPace {
    /// Read `block` by the clock on `pid`, or by the first clock found.
    pub fn measure(block: &[u8], pid: Option<u16>) -> Self {
        let mut pace = Self {
            len: block.len() as u64,
            clock: None,
            inside: Pace::default(),
            broken_end: false,
        };
        let Some(mut at) = find_sync_offset(block) else {
            pace.broken_end = true;
            return pace;
        };
        let mut pid = pid;
        while let Some(packet) = block
            .get(at..)
            .and_then(|b| b.first_chunk::<TS_PACKET_LEN>())
        {
            if packet[0] != TS_SYNC {
                // Bytes are missing or foreign here: do not measure across them.
                pace.broken_end = true;
                let Some(skip) = find_sync_offset(&block[at..]) else {
                    break;
                };
                at += skip;
                continue;
            }
            let timing = ts_timing(packet);
            if pid.is_none_or(|pid| pid == timing.pid) {
                pace.broken_end |= timing.discontinuity;
                if let Some(pcr) = timing.pcr {
                    pid = Some(timing.pid);
                    let discontinuity = std::mem::take(&mut pace.broken_end);
                    let at = at as u64;
                    pace.observe(
                        timing.pid,
                        Mark {
                            pcr,
                            at,
                            discontinuity,
                        },
                    );
                }
            }
            at += TS_PACKET_LEN;
        }
        pace
    }

    fn observe(&mut self, pid: u16, mark: Mark) {
        match &mut self.clock {
            None => self.clock = Some((pid, mark, mark)),
            Some((_, _, last)) => {
                self.inside.add(*last, mark, mark.at - last.at);
                *last = mark;
            }
        }
    }

    /// The PID whose clock was read, if the block has one.
    pub fn pid(&self) -> Option<u16> {
        self.clock.map(|(pid, ..)| pid)
    }
}

/// Add up blocks in ascending order of their position. Blocks that follow each other also count
/// the stretch between their clocks, so blocks too short to hold two PCRs still help.
pub fn total<'a>(blocks: impl IntoIterator<Item = (u64, &'a BlockPace)>) -> Pace {
    let mut pace = Pace::default();
    // The position expected next, and the last PCR with the bytes from it to there.
    let mut open: Option<(u64, u16, Mark, u64)> = None;
    for (index, block) in blocks {
        pace.bytes += block.inside.bytes;
        pace.ticks += block.inside.ticks;
        let before = open.take().filter(|&(expected, ..)| expected == index);
        let Some(next) = index.checked_add(1) else {
            break;
        };
        open = match (before, block.clock) {
            (before, Some((pid, first, last))) => {
                if let Some((_, _, mark, tail)) = before.filter(|&(_, open, ..)| open == pid) {
                    pace.add(mark, first, tail + first.at);
                }
                Some((next, pid, last, block.len - last.at))
            }
            (Some((_, pid, mark, tail)), None) => Some((next, pid, mark, tail + block.len)),
            (None, None) => None,
        }
        .filter(|_| !block.broken_end);
    }
    pace
}

#[cfg(test)]
mod tests {
    use super::*;

    const PID: u16 = 0x100;

    fn packet(pid: u16, pcr: Option<u64>, discontinuity: bool) -> [u8; TS_PACKET_LEN] {
        let mut p = [0xff; TS_PACKET_LEN];
        p[..4].copy_from_slice(&[0x47, (pid >> 8) as u8, pid as u8, 0x10]);
        if pcr.is_some() || discontinuity {
            p[3] = 0x30;
            p[4] = 7;
            p[5] = if discontinuity { 0x80 } else { 0 };
        }
        if let Some(pcr) = pcr {
            let pcr = pcr % PCR_MODULUS;
            p[5] |= 0x10;
            p[6..12].copy_from_slice(&[
                (pcr >> 25) as u8,
                (pcr >> 17) as u8,
                (pcr >> 9) as u8,
                (pcr >> 1) as u8,
                (pcr << 7) as u8,
                0,
            ]);
        }
        p
    }

    /// `count` PCRs 100 ms apart from `start`, each followed by `filler` packets.
    fn stream(start: u64, count: u64, filler: usize) -> Vec<u8> {
        let mut out = Vec::new();
        for i in 0..count {
            out.extend(packet(PID, Some(start + i * 9_000), false));
            out.extend((0..filler).flat_map(|_| packet(0x101, None, false)));
        }
        out
    }

    fn rate(block: &[u8]) -> Option<u64> {
        total([(0, &BlockPace::measure(block, None))]).bytes_per_second()
    }

    #[test]
    fn a_block_cut_inside_a_packet_measures_the_rate() {
        let media = stream(1_000, 20, 9);
        let block = BlockPace::measure(&media[77..], None);
        assert_eq!(block.pid(), Some(PID));
        let pace = total([(0, &block)]);
        assert_eq!(pace.bytes_per_second(), Some(18_800));
        assert_eq!(pace.duration(), Duration::from_millis(1_800));
    }

    #[test]
    fn a_clock_wrap_is_ordinary_media() {
        assert_eq!(rate(&stream(PCR_MODULUS - 45_000, 20, 9)), Some(18_800));
    }

    #[test]
    fn a_jump_and_its_bytes_are_left_out() {
        for next in [10_000_000, 500, 90_000 + 9 * 9_000 + MAX_PCR_STEP + 1] {
            let mut media = stream(90_000, 10, 9);
            media.extend(stream(next, 10, 9));
            let pace = total([(0, &BlockPace::measure(&media, None))]);
            assert_eq!(pace.duration(), Duration::from_millis(1_800), "{next}");
            assert_eq!(pace.bytes_per_second(), Some(18_800), "{next}");
        }
    }

    #[test]
    fn a_declared_discontinuity_is_left_out_even_when_the_step_is_small() {
        let mut media = stream(0, 10, 9);
        media.extend(packet(PID, None, true));
        media.extend(stream(4 * PCR_HZ, 10, 9));
        let pace = total([(0, &BlockPace::measure(&media, None))]);
        assert_eq!(pace.duration(), Duration::from_millis(1_800));
    }

    #[test]
    fn missing_bytes_are_not_measured_across() {
        let mut media = stream(0, 20, 9);
        media.drain(188 * 95 + 10..188 * 96 + 50);
        let pace = total([(0, &BlockPace::measure(&media, None))]);
        assert_eq!(pace.bytes_per_second(), Some(18_800));
        assert_eq!(pace.duration(), Duration::from_millis(1_800));
    }

    #[test]
    fn blocks_shorter_than_a_clock_step_add_up_when_they_follow_each_other() {
        let media = stream(0, 4, 9);
        let blocks: Vec<_> = media
            .chunks(1_880)
            .map(|block| BlockPace::measure(block, None))
            .collect();
        assert_eq!(total([(0, &blocks[0])]).bytes_per_second(), None);
        let pace = total((7..).zip(&blocks));
        assert_eq!(pace.bytes_per_second(), Some(18_800));
        assert_eq!(pace.duration(), Duration::from_millis(300));
        // A block without a PCR does not break the chain: every second block here has none.
        let pace = total(
            (0..).zip(
                &media
                    .chunks(1_880 / 2)
                    .map(|b| BlockPace::measure(b, None))
                    .collect::<Vec<_>>(),
            ),
        );
        assert_eq!(pace.duration(), Duration::from_millis(300));
        assert_eq!(pace.bytes_per_second(), Some(18_800));
        // Blocks 7, 8 and 20: nothing is known about what lies between the last two.
        let pace = total([7, 8, 20].into_iter().zip(&blocks));
        assert_eq!(pace.duration(), Duration::from_millis(100));
    }

    #[test]
    fn no_clock_or_another_clock_measures_nothing() {
        let plain: Vec<u8> = (0..20).flat_map(|_| packet(PID, None, false)).collect();
        assert_eq!(BlockPace::measure(&plain, None).pid(), None);
        let other = BlockPace::measure(&stream(0, 5, 2), Some(0x200));
        assert_eq!((other.pid(), total([(0, &other)])), (None, Pace::default()));
        assert_eq!(rate(&[0; 1_000]), None);
        assert_eq!(rate(&[]), None);
        // The clock stands still.
        let still: Vec<u8> = (0..9).flat_map(|_| packet(PID, Some(5), false)).collect();
        assert_eq!(rate(&still), None);
    }

    /// Cost of measuring one piece of a live start. Run with `cargo test --release --locked
    /// -p media pace_measurement -- --ignored --nocapture`.
    #[test]
    #[ignore = "bounded synthetic measurement; run in release with --ignored --nocapture"]
    fn pace_measurement() {
        use std::hint::black_box;
        // A PCR about every 30 packets, as at 4 Mbit/s with 11 ms between them.
        let media = stream(0, 94, 29);
        let piece = &media[..512 << 10];
        let mut per_piece: Vec<_> = (0..7)
            .map(|_| {
                let start = std::time::Instant::now();
                for _ in 0..2_000 {
                    black_box(BlockPace::measure(black_box(piece), Some(PID)));
                }
                start.elapsed().as_nanos() as f64 / 2_000.0 / 1_000.0
            })
            .collect();
        per_piece.sort_by(f64::total_cmp);
        eprintln!(
            "pace_measurement: us per 512 KiB piece min={:.1} median={:.1} max={:.1}",
            per_piece[0], per_piece[3], per_piece[6]
        );
    }
}
