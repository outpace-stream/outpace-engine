//! Bounded fan-out measurement. Run this integration test alone in release mode.
use bytes::Bytes;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use stream_core::{SourceStats, TsSource};
use streaming::session::Session;

struct Counting;
#[global_allocator]
static ALLOCATOR: Counting = Counting;
static ALLOCS: AtomicUsize = AtomicUsize::new(0);
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: all allocations and deallocations go to System with the original layouts.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            ALLOCS.fetch_add(1, Relaxed);
            PEAK.fetch_max(
                LIVE.fetch_add(layout.size(), Relaxed) + layout.size(),
                Relaxed,
            );
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(p, layout) }
    }
}

struct Feed(tokio::sync::mpsc::Receiver<Bytes>);
#[async_trait::async_trait]
impl TsSource for Feed {
    async fn next(&mut self) -> Option<Bytes> {
        self.0.recv().await
    }
    fn stats(&self) -> SourceStats {
        SourceStats::default()
    }
}

#[tokio::test]
#[ignore = "release measurement, run alone with --ignored --nocapture"]
async fn session_pump_measurement() {
    // All tasks on the same thread, deterministic batches, independent payloads in the
    // memory test. An extra paused reader models a player which has stopped reading.
    for (viewers, paused, size, chunks) in [
        (1, false, 188 * 7, 200_000),
        (4, false, 188 * 7, 200_000),
        (4, true, 188 * 1394, 512),
    ] {
        let base = LIVE.load(Relaxed);
        PEAK.store(base, Relaxed);
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let session = Session::<()>::start(Box::new(Feed(rx)), 256);
        let _paused = paused.then(|| session.subscribe());
        let mut readers: Vec<_> = (0..viewers).map(|_| session.subscribe()).collect();
        let data = Bytes::from(vec![0x47; size]);
        let before = ALLOCS.load(Relaxed);
        let start = std::time::Instant::now();
        for _ in 0..chunks / 16 {
            for _ in 0..16 {
                tx.send(if paused {
                    Bytes::copy_from_slice(&data)
                } else {
                    data.clone()
                })
                .await
                .unwrap();
            }
            tokio::task::yield_now().await;
            for reader in &mut readers {
                for _ in 0..16 {
                    reader.rx.recv().await.unwrap();
                }
            }
        }
        let elapsed = start.elapsed();
        let allocations = ALLOCS.load(Relaxed) - before;
        let steady = LIVE.load(Relaxed) - base;
        let peak = PEAK.load(Relaxed) - base;
        println!("readers={viewers} paused={paused} size={size} chunks={chunks} ns/chunk={} allocations={allocations} steady={steady} peak={peak}",elapsed.as_nanos()/chunks);
        assert!(session.stop().await);
    }
}

/// Synthetic normalized output. No ffmpeg process or upstream storage is included.
/// Model both full and short flushes, with each read owning its own allocation.
struct Converted(Feed);

#[async_trait::async_trait]
impl TsSource for Converted {
    async fn next(&mut self) -> Option<Bytes> {
        self.0.next().await
    }
    fn stats(&self) -> SourceStats {
        SourceStats::default()
    }
    fn metadata(&self) -> stream_core::StreamMetadata {
        stream_core::StreamMetadata {
            bitrate: Some(1_000_000),
            ..Default::default()
        }
    }
    fn chunk_generation(&self) -> Option<u64> {
        Some(1)
    }
}

#[tokio::test]
#[ignore = "release measurement, run alone with --ignored --nocapture"]
async fn converted_ring_memory_measurement() {
    for (mib, depth) in [(8, 64), (24, 256)] {
        for packets in [174, 8] {
            let base = LIVE.load(Relaxed);
            PEAK.store(base, Relaxed);
            let max_bytes = mib << 20;
            let (tx, rx) = tokio::sync::mpsc::channel(16);
            let cleanup = streaming::worker::CleanupTracker::default();
            let session = Session::<()>::start_ring(
                Box::new(Converted(Feed(rx))),
                streaming::session::RingConfig {
                    startup: Default::default(),
                    max_bytes,
                    depth,
                },
                &cleanup,
                Some(std::time::Instant::now()),
            );
            let _paused = session.subscribe();
            let size = packets * 188;
            // Publish at least twice the payload budget, then wait for the
            // source to take the final batch before reading retained totals.
            for _ in 0..(2 * max_bytes / size) {
                tx.send(Bytes::from(vec![0x47; size])).await.unwrap();
            }
            let _permits = tx.reserve_many(16).await.unwrap();
            let stats = session.ring_stats();
            let steady = LIVE.load(Relaxed) - base;
            let peak = PEAK.load(Relaxed) - base;
            assert!(stats.retained_bytes <= max_bytes);
            assert!(stats.retained_ms <= 25_000);
            println!("converted size={size} cap_mib={mib} depth={depth} retained_bytes={} retained_ms={} steady={steady} peak={peak}", stats.retained_bytes, stats.retained_ms);
            assert!(session.stop().await);
        }
    }
}

/// At 1 MB/s, a reader consumes one of these pieces per second. Feed the
/// remaining backlog before that second elapses, then resume at playback speed.
#[tokio::test(start_paused = true)]
async fn tv_cold_reader_recovers_once_after_a_burst_exceeds_the_reserve() {
    use streaming::session::{RingConfig, StreamEvent};
    use tokio::sync::broadcast::error::RecvError;
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    let cleanup = streaming::worker::CleanupTracker::default();
    let cap = 8 << 20;
    let session = Session::<()>::start_ring(
        Box::new(Converted(Feed(rx))),
        RingConfig {
            startup: Default::default(),
            max_bytes: cap,
            depth: 64,
        },
        &cleanup,
        Some(std::time::Instant::now()),
    );
    let mut viewer = session.subscribe();
    let size = 1_000_000 / 188 * 188;
    let piece = |n| Bytes::from(vec![n; size]);
    for n in 1..=8 {
        tx.send(piece(n)).await.unwrap();
    }
    let sequence = |event| match event {
        StreamEvent::NormalizedData { bytes, .. } => {
            assert_eq!(bytes.len(), size);
            bytes[0]
        }
        _ => panic!("expected converted media"),
    };
    assert_eq!(sequence(viewer.rx.recv().await.unwrap()), 1);
    for n in 9..=10 {
        tx.send(piece(n)).await.unwrap();
    }
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    assert_eq!(session.ring_stats().retained_bytes, 8 * size);
    let Err(RecvError::Lagged(skipped)) = viewer.rx.recv().await else {
        panic!("reader must detect eviction");
    };
    assert_eq!(skipped, 3);
    for n in 11..=20 {
        tx.send(piece(n)).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        assert!(session.ring_stats().retained_bytes <= cap);
        assert_eq!(sequence(viewer.rx.recv().await.unwrap()), n - 6);
    }
    assert!(session.stop().await);
}
