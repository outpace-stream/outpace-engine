//! Bounded synthetic benchmark of native live HLS packaging (one packager's feed path).
//! Run: `cargo test --release --locked -p ace-engine --lib hls_packaging_measurement -- --ignored --nocapture`
use super::*;
use crate::test_media::stream;
use std::hint::black_box;

type Setup = fn() -> Arc<HlsPackager>;

fn config() -> HlsConfig {
    HlsConfig {
        segment_duration_ms: 2000,
        ..HlsConfig::default()
    }
}

fn cases() -> Vec<(&'static str, Setup)> {
    vec![
        ("default", || {
            HlsPackager::new(config(), Some("Synthetic".into()))
        }),
        ("variant_rus", || {
            let pkg = HlsPackager::new(config(), Some("Synthetic".into()));
            pkg.set_audio_track(0x102);
            pkg
        }),
    ]
}

#[test]
#[ignore = "bounded synthetic HLS packaging benchmark; run explicitly in release mode"]
fn hls_packaging_measurement() {
    // 60 s of synthetic media (~40 MB) in 64-packet chunks, like the packager's receiver.
    let bytes = stream(1500);
    let chunk = 64 * 188;
    for (name, setup) in cases() {
        let mut best = f64::MAX;
        let mut segments = 0;
        for _ in 0..15 {
            let pkg = setup();
            let start = Instant::now();
            for piece in bytes.chunks(chunk) {
                pkg.feed(black_box(piece));
            }
            best = best.min(start.elapsed().as_secs_f64());
            let st = pkg.state.lock().unwrap();
            segments = st.media_seq as usize + st.segments.len();
        }
        assert!(segments > 20, "the synthetic stream must produce segments");
        println!(
            "{{\"case\":\"{name}\",\"bytes\":{},\"segments\":{segments},\"best_s\":{best:.6},\"mib_per_s\":{:.0},\"ns_per_packet\":{:.2}}}",
            bytes.len(),
            bytes.len() as f64 / best / (1024.0 * 1024.0),
            best * 1e9 / (bytes.len() / 188) as f64
        );
    }
}

// Run with `cargo test --release --locked -p ace-engine --lib hls_emission_measurement -- --ignored --nocapture`.
#[test]
#[ignore = "bounded synthetic HLS emission benchmark; run explicitly in release mode"]
fn hls_emission_measurement() {
    const ITERATIONS: usize = 100_000;
    // Small segments isolate emission from TS parsing and large buffer copies.
    let segment = [0; 3 * TS_PACKET];
    for (name, normalized) in [("native", false), ("normalized", true)] {
        let pkg = HlsPackager::new(config(), None);
        if normalized {
            pkg.begin_generation(
                GenerationId(1),
                tokio::time::Instant::now() + pkg.startup_timeout(),
                false,
            );
        }
        let mut st = pkg.state.lock().unwrap();
        for _ in 0..pkg.window {
            st.cur.extend_from_slice(&segment);
            pkg.emit(&mut st, segment.len(), 2.0, None);
        }
        assert_eq!(st.status, HlsStatus::Ready);

        let mut samples = [0.0; 11];
        for sample in &mut samples {
            let start = Instant::now();
            for _ in 0..ITERATIONS {
                st.cur.extend_from_slice(black_box(&segment));
                pkg.emit(&mut st, segment.len(), 2.0, None);
            }
            *sample = start.elapsed().as_secs_f64() * 1e9 / ITERATIONS as f64;
        }
        assert_eq!(st.media_seq, (ITERATIONS * samples.len()) as u64);
        samples.sort_by(f64::total_cmp);
        let median = samples[samples.len() / 2];
        println!("{name}: {median:.2} ns/segment (median of {samples:?})");
    }
}
