//! CPU, allocations and peak memory of the repeat filter per minute of video, on the shared
//! live output path.
//! Run: `cargo test --release --locked -p media --test repeat_cost -- --ignored --nocapture`
//! `REPEAT_CAPTURE=<file.ts>` measures a recording as well.

use media::mpegts::{TsResync, TS_PACKET_LEN as PKT};
use media::repeat::RepeatFilter;
use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

struct Counting;

// SAFETY: every call is passed on to the system allocator unchanged. `realloc` keeps its
// default, which goes through `alloc` and `dealloc`.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Relaxed);
        let live = LIVE.fetch_add(layout.size(), Relaxed) + layout.size();
        PEAK.fetch_max(live, Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

const FPS: usize = 25;
const PIECE: usize = 64 << 10;

/// Video frames as packets, at about 5.5 Mbit/s. Packet `split` of each frame is a short one,
/// which moves every packet boundary after it.
fn video(frames: std::ops::Range<usize>, split: usize) -> Vec<u8> {
    let mut out = Vec::new();
    let mut counter = 0;
    for n in frames {
        let dts = (n * 90_000 / FPS) as u64;
        let mut x = (n as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let bytes = if n % FPS == 0 { 110_000 } else { 24_000 };
        let random = std::iter::repeat_with(|| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x.to_le_bytes()
        });
        let mut pes = vec![0, 0, 1, 0xe0, 0, 0, 0x80, 0x80, 5];
        pes.extend([
            0x21 | (dts >> 29) as u8 & 0x0e,
            (dts >> 22) as u8,
            (dts >> 14) as u8 | 1,
            (dts >> 7) as u8,
            (dts << 1) as u8 | 1,
        ]);
        pes.extend(random.flatten().take(bytes));
        let (mut rest, mut packet) = (&pes[..], 0);
        while !rest.is_empty() {
            let most = if packet == split { 100 } else { PKT - 4 };
            let take = rest.len().min(most);
            let stuffing = PKT - 4 - take;
            let adaptation = if stuffing > 0 { 0x30 } else { 0x10 };
            let start = if packet == 0 { 0x41 } else { 1 };
            out.extend([0x47, start, 0, adaptation | counter]);
            counter = (counter + 1) & 15;
            if stuffing > 0 {
                let mut field = [0xff; PKT];
                field[..2].copy_from_slice(&[stuffing as u8 - 1, 0]);
                out.extend_from_slice(&field[..stuffing]);
            }
            out.extend_from_slice(&rest[..take]);
            rest = &rest[take..];
            packet += 1;
        }
    }
    out
}

fn measure(name: &str, bytes: &[u8], minutes: f64) {
    let pass = |filtering: bool| {
        let (mut resync, mut filter) = (TsResync::new(), RepeatFilter::new());
        let (mut kept, mut repeats) = (0, 0);
        let start = Instant::now();
        for piece in bytes.chunks(PIECE) {
            let aligned = resync.push_report(black_box(piece));
            if filtering {
                let output = black_box(filter.push(aligned, start));
                kept += output.bytes.len();
                repeats += output.skipped.len();
            } else {
                kept += black_box(aligned).bytes.len();
            }
        }
        (start.elapsed().as_secs_f64(), kept, repeats)
    };
    for filtering in [false, true] {
        pass(filtering);
        let before = LIVE.load(Relaxed);
        PEAK.store(before, Relaxed);
        let allocations = ALLOCATIONS.load(Relaxed);
        let (_, kept, repeats) = pass(filtering);
        let allocations = ALLOCATIONS.load(Relaxed) - allocations;
        let peak = PEAK.load(Relaxed) - before;
        let mut seconds: Vec<f64> = (0..25).map(|_| pass(filtering).0).collect();
        seconds.sort_by(f64::total_cmp);
        println!(
            "{{\"stream\":\"{name}\",\"filter\":{filtering},\"ms_per_minute\":{:.3},\
             \"ns_per_packet\":{:.2},\"allocations_per_minute\":{:.0},\"peak_bytes\":{peak},\
             \"kept\":{:.3},\"repeats\":{repeats}}}",
            seconds[12] * 1e3 / minutes,
            seconds[12] * 1e9 / (bytes.len() / PKT) as f64,
            allocations as f64 / minutes,
            kept as f64 / bytes.len() as f64,
        );
    }
}

#[test]
#[ignore = "bounded repeat filter benchmark; run explicitly in release mode"]
fn repeat_filter_cost_per_minute() {
    measure("new", &video(0..60 * FPS, usize::MAX), 1.0);
    let first = video(0..40 * FPS, usize::MAX);
    for (name, split) in [("repeated", usize::MAX), ("repacketized", 2)] {
        // Goes back 20 s and then goes on for 20 s.
        let again = video(20 * FPS..60 * FPS, split);
        measure(name, &[&first[..], &again].concat(), 80.0 / 60.0);
    }
    if let Some(path) = std::env::var_os("REPEAT_CAPTURE") {
        let capture = std::fs::read(path).expect("readable capture");
        // The time is for 5.5 Mbit/s, whatever the rate of the recording.
        measure(
            "capture",
            &capture,
            capture.len() as f64 * 8.0 / 5.5e6 / 60.0,
        );
    }
}
