use super::*;
use ace_swarm::store::PieceStore;
use std::cell::Cell;
use std::time::Duration;

/// A session whose kind and counters a test sets.
#[derive(Default)]
struct Fake {
    cursor: TrafficCursor,
    seeding: Cell<bool>,
    downloaded: Cell<u64>,
    uploaded: Cell<u64>,
    seed_key: Cell<Option<[u8; 20]>>,
    busy: Cell<bool>,
    panics: Cell<bool>,
}

impl Fake {
    fn set(&self, downloaded: u64, uploaded: u64) {
        self.downloaded.set(downloaded);
        self.uploaded.set(uploaded);
    }
}

impl TrafficSource for Fake {
    fn traffic_cursor(&self) -> &TrafficCursor {
        &self.cursor
    }
    fn traffic_kind(&self) -> TrafficKind {
        if self.seeding.get() {
            TrafficKind::Seeding
        } else {
            TrafficKind::Played
        }
    }
    fn traffic_sample(&self) -> Option<SourceTraffic> {
        assert!(!self.panics.get(), "synthetic stats fault");
        (!self.busy.get()).then(|| SourceTraffic {
            downloaded: self.downloaded.get(),
            uploaded: self.uploaded.get(),
            seed_key: self.seed_key.get(),
        })
    }
}

fn read(traffic: &EngineTraffic, sessions: &[&Fake]) -> TrafficReport {
    traffic.read(sessions.iter().copied())
}

#[test]
fn totals_survive_session_end_and_never_go_backwards() {
    let traffic = EngineTraffic::default();
    let a = Fake::default();
    let b = Fake::default();
    a.set(1_000, 100);
    b.set(500, 50);
    let report = read(&traffic, &[&a, &b]);
    assert_eq!(report.played.downloaded, 1_500);
    assert_eq!(report.played.uploaded, 150);
    // `a` moves more, then ends: its last bytes are counted once and it stops counting.
    a.set(1_200, 130);
    traffic.retire(&a);
    a.set(9_999, 9_999);
    let report = read(&traffic, &[&a, &b]);
    assert_eq!(report.played.downloaded, 1_700);
    assert_eq!(report.played.uploaded, 180);
    // Gone from the running set: the total stays.
    let report = read(&traffic, &[&b]);
    assert_eq!(report.played.downloaded, 1_700);
    assert_eq!(report.total.downloaded, 1_700);
    assert_eq!(report.total.uploaded, 180);
    // Retiring twice adds nothing.
    traffic.retire(&a);
    assert_eq!(read(&traffic, &[&b]).played.downloaded, 1_700);
}

#[test]
fn bytes_go_to_the_kind_current_when_sampled() {
    let traffic = EngineTraffic::default();
    let support = Fake::default();
    support.seeding.set(true);
    support.set(1_000, 10);
    let report = read(&traffic, &[&support]);
    assert_eq!(report.seeding.downloaded, 1_000);
    assert_eq!(report.played.downloaded, 0);
    // A viewer joins: later bytes are played, earlier ones stay seeding.
    support.seeding.set(false);
    support.set(1_600, 10);
    let report = read(&traffic, &[&support]);
    assert_eq!(report.seeding.downloaded, 1_000);
    assert_eq!(report.played.downloaded, 600);
    assert_eq!(report.total.downloaded, 1_600);
}

#[test]
fn a_busy_session_catches_up_and_a_reset_counts_from_zero() {
    let traffic = EngineTraffic::default();
    let a = Fake::default();
    a.set(100, 0);
    read(&traffic, &[&a]);
    a.busy.set(true);
    a.set(300, 0);
    assert_eq!(read(&traffic, &[&a]).played.downloaded, 100, "not sampled");
    a.busy.set(false);
    assert_eq!(read(&traffic, &[&a]).played.downloaded, 300, "caught up");
    a.set(40, 0);
    assert_eq!(
        read(&traffic, &[&a]).played.downloaded,
        340,
        "restarted source"
    );
}

#[test]
fn a_panicking_source_is_skipped_and_still_retires() {
    let traffic = EngineTraffic::default();
    let good = Fake::default();
    let bad = Fake::default();
    good.set(100, 10);
    bad.set(50, 5);
    bad.panics.set(true);
    let report = read(&traffic, &[&bad, &good]);
    assert_eq!(report.played.downloaded, 100);
    traffic.retire(&bad);
    bad.panics.set(false);
    assert_eq!(read(&traffic, &[&bad, &good]).played.downloaded, 100);
}

#[test]
fn rates_are_shared_and_measured_between_reads_a_second_apart() {
    let traffic = EngineTraffic::default();
    let a = Fake::default();
    let start = Instant::now();
    a.set(1_000, 0);
    let first = traffic.read_at([&a], start);
    assert_eq!(first.played.download_rate, None, "baseline");
    a.set(3_000, 0);
    let soon = traffic.read_at([&a], start + Duration::from_millis(200));
    assert_eq!(soon.played.download_rate, None, "too soon to measure");
    a.set(5_000, 0);
    let later = traffic.read_at([&a], start + Duration::from_secs(2));
    assert_eq!(later.played.download_rate, Some(2_000));
    assert_eq!(later.total.download_rate, Some(2_000));
    assert_eq!(later.seeding.download_rate, Some(0));
    // Another reader shortly after sees the same rate.
    let again = traffic.read_at([&a], start + Duration::from_millis(2_100));
    assert_eq!(again.played.download_rate, Some(2_000));
}

#[test]
fn a_shared_seed_coordinator_counts_once_and_played_wins() {
    let seeds = SeedRegistry::new();
    let key = [7u8; 20];
    let _lease = seeds.lease_store(key, || PieceStore::new(4, 4, 1024)).1;
    let coordinator = seeds.coordinator_for(&key, 4).unwrap();
    let traffic = EngineTraffic::default();
    traffic.attach(seeds.clone(), None);
    let played = Fake::default();
    let seeding = Fake::default();
    seeding.seeding.set(true);
    for session in [&played, &seeding] {
        session.seed_key.set(Some(key));
    }
    let (peer, _choke) = coordinator.join();
    let sent = coordinator.track(peer, [192, 0, 2, 1]);
    sent.fetch_add(4_000, Ordering::Relaxed);
    let report = read(&traffic, &[&seeding, &played]);
    assert_eq!(report.played.uploaded, 4_000, "counted once, as played");
    assert_eq!(report.seeding.uploaded, 0);
    // The peer leaves: its bytes are retired in the coordinator, not counted again.
    sent.fetch_add(1_000, Ordering::Relaxed);
    coordinator.leave(peer);
    let report = read(&traffic, &[&seeding, &played]);
    assert_eq!(report.played.uploaded, 5_000);
    // The played session ends; the seeding one keeps the coordinator.
    traffic.retire(&played);
    let (peer, _choke) = coordinator.join();
    coordinator
        .track(peer, [192, 0, 2, 2])
        .fetch_add(500, Ordering::Relaxed);
    let report = read(&traffic, &[&seeding]);
    assert_eq!(report.played.uploaded, 5_000);
    assert_eq!(report.seeding.uploaded, 500);
}

/// Bounded cost of one traffic read (`GET /engine`, and the feed's snapshot once a second) with
/// many sessions sharing seed coordinators. Run in release:
/// `cargo test --release --locked -p ace-engine engine_traffic_read_measurement -- --ignored --nocapture`
#[test]
#[ignore]
fn engine_traffic_read_measurement() {
    const SESSIONS: usize = 64;
    const READS: u32 = 20_000;
    let seeds = SeedRegistry::new();
    let mut leases = Vec::new();
    let sessions: Vec<Fake> = (0..SESSIONS)
        .map(|i| {
            // Two sessions per coordinator, as two spellings of one stream would be.
            let key = [(i / 2) as u8; 20];
            if i % 2 == 0 {
                leases.push(seeds.lease_store(key, || PieceStore::new(4, 4, 1024)).1);
                let coordinator = seeds.coordinator_for(&key, 4).unwrap();
                let (peer, choke) = coordinator.join();
                std::mem::forget(choke);
                coordinator
                    .track(peer, [192, 0, 2, 1])
                    .fetch_add(1, Ordering::Relaxed);
            }
            let fake = Fake::default();
            fake.seeding.set(i % 3 == 0);
            fake.seed_key.set(Some(key));
            fake
        })
        .collect();
    let traffic = EngineTraffic::default();
    traffic.attach(seeds, None);
    let refs: Vec<&Fake> = sessions.iter().collect();
    read(&traffic, &refs);
    let start = Instant::now();
    for n in 0..u64::from(READS) {
        for session in &sessions {
            session.set(n * 1_000, n * 100);
        }
        std::hint::black_box(read(&traffic, &refs));
    }
    let per_read = start.elapsed() / READS;
    println!(
        "engine traffic read: {SESSIONS} sessions, {} coordinators: {per_read:?} per read",
        SESSIONS / 2
    );
}
