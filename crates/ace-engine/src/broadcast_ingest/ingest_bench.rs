//! Explicit synthetic benchmark of broadcast ingest: TS resync, signing chunker and writes to an
//! in-memory store, as a producer's `push_bytes` calls drive them.
use crate::broadcast::{BroadcastRegistry, ProducerKind};
use ace_swarm::listen::SeedRegistry;
use std::time::Instant;

/// TS packets per `push_bytes` call: 64 KiB-ish writes, as the HTTP and SRT producers send.
const PACKETS_PER_PUSH: usize = 348;
const PUSHES: usize = 2_000;

fn ts_packets(count: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(count * 188);
    for i in 0..count {
        bytes.push(0x47);
        bytes.extend(std::iter::repeat_n((i % 251) as u8, 187));
    }
    bytes
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "bounded synthetic ingest benchmark; run explicitly in release mode"]
async fn broadcast_ingest_measurement() {
    let write = ts_packets(PACKETS_PER_PUSH);
    let mut times = Vec::new();
    for trial in 0..=5 {
        let registry = BroadcastRegistry::new();
        let seed = SeedRegistry::new();
        let (_broadcast, mut producer) = registry
            .acquire_producer(
                &format!("bench-{trial}"),
                &[],
                &seed,
                64 << 20,
                ProducerKind::RawPut,
            )
            .await
            .unwrap();
        let mut ingest = producer.open_ingest().unwrap();
        let started = Instant::now();
        for _ in 0..PUSHES {
            ingest.push_bytes(&write).await.unwrap();
        }
        let elapsed = started.elapsed();
        ingest.finish().await.unwrap();
        // The first trial warms caches and the allocator.
        if trial > 0 {
            times.push(elapsed.as_secs_f64());
        }
        drop(ingest);
        drop(producer);
        registry.shutdown().await.unwrap();
    }
    times.sort_by(f64::total_cmp);
    let mib = (PUSHES * write.len()) as f64 / (1 << 20) as f64;
    let median = times[times.len() / 2];
    eprintln!(
        "broadcast_ingest_measurement: {mib:.0} MiB per trial, median {median:.4} s ({:.0} MiB/s), runs {times:?}",
        mib / median
    );
}
