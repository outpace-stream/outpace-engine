//! The scenarios of #968, hand-checked runs, and the baseline sweep.
use super::network::CHUNK_WIRE;
use super::*;

const MBIT: f64 = 1e6 / 8.0;
/// The stream of the #841 lab.
const BITRATE: f64 = 4.0 * MBIT;
const MIB_PIECE: u16 = 64;
const SMALL_PIECE: u16 = 16;

fn peer(upload: f64, rtt: f64) -> PeerSpec {
    PeerSpec {
        upload: Rate::Fixed(upload),
        rtt,
        lag: 0.0,
        silent: None,
        leaves_at: None,
    }
}

fn dips(good: f64, bad: f64) -> Rate {
    Rate::Dips {
        good: good * MBIT,
        bad: bad * MBIT,
        good_secs: 20.0,
        bad_secs: 10.0,
    }
}

/// How long a run is, and when its faults happen.
#[derive(Clone, Copy)]
struct Timing {
    secs: f64,
    silent: (f64, f64),
    leaves_at: f64,
}

const FULL: Timing = Timing {
    secs: 180.0,
    silent: (40.0, 70.0),
    leaves_at: 60.0,
};
/// Every fault, and time to recover from it, within the runs of the normal test suite.
const SHORT: Timing = Timing {
    secs: 60.0,
    silent: (15.0, 40.0),
    leaves_at: 20.0,
};

/// Every scenario for one seed. The seed also spreads each peer's round trip time and how far
/// it is behind the emitter.
fn scenarios(seed: u64, timing: Timing) -> Vec<Scenario> {
    let mut rng = Rng(seed ^ 0x5CED);
    let mut scenario = |name, uploads: &[f64], rtt: f64, link, chunks_per_piece| Scenario {
        name,
        peers: uploads
            .iter()
            .map(|&upload| PeerSpec {
                rtt: rtt * rng.uniform(0.8, 1.2),
                lag: rng.uniform(0.2, 1.5),
                ..peer(upload * MBIT, rtt)
            })
            .collect(),
        link,
        bitrate: BITRATE,
        chunks_per_piece,
        secs: timing.secs,
    };
    let wide = Rate::Fixed(100.0 * MBIT);
    let lab = [20.0, 20.0, 20.0];
    let mut all = vec![
        scenario("fast pool", &[20.0; 4], 0.05, wide, MIB_PIECE),
        scenario("lone slow peer", &[4.8], 0.25, wide, MIB_PIECE),
        scenario("lone peer below bitrate", &[3.6], 0.25, wide, MIB_PIECE),
        scenario("lone silent peer", &[20.0], 0.1, wide, MIB_PIECE),
        scenario("lost peer", &[3.0; 3], 0.1, wide, MIB_PIECE),
        scenario(
            "lab: 20M, one slow",
            &[20.0, 20.0, 0.6],
            0.1,
            Rate::Fixed(20.0 * MBIT),
            MIB_PIECE,
        ),
        scenario("lab: 4.8M", &lab, 0.1, Rate::Fixed(4.8 * MBIT), MIB_PIECE),
        scenario("lab: 8M dips 2.5", &lab, 0.1, dips(8.0, 2.5), MIB_PIECE),
        scenario(
            "lab: 8M dips 2.5, 256K",
            &lab,
            0.1,
            dips(8.0, 2.5),
            SMALL_PIECE,
        ),
        scenario("lab: 6.4M dips 3.5", &lab, 0.1, dips(6.4, 3.5), MIB_PIECE),
    ];
    for scenario in &mut all {
        match scenario.name {
            "lone silent peer" => scenario.peers[0].silent = Some(timing.silent),
            "lost peer" => scenario.peers[0].leaves_at = Some(timing.leaves_at),
            _ => {}
        }
    }
    all
}

fn lone(upload: f64, rtt: f64, secs: f64) -> Scenario {
    Scenario {
        name: "lone",
        peers: vec![peer(upload, rtt)],
        link: Rate::Fixed(f64::INFINITY),
        bitrate: BITRATE,
        chunks_per_piece: MIB_PIECE,
        secs,
    }
}

/// Bytes the pool put out between two times.
fn media_in(report: &Report, from: f64, to: f64) -> u64 {
    let inside = |&&(at, _): &&(f64, u64)| from < at && at < to;
    report
        .output
        .iter()
        .filter(inside)
        .map(|&(_, bytes)| bytes)
        .sum()
}

/// When the pool first noticed `event` after `from`.
fn seen(report: &Report, from: f64, event: Event) -> Option<f64> {
    let mut events = report.events.iter();
    events
        .find(|&&(at, e)| at > from && e == event)
        .map(|&(at, _)| at)
}

fn assert_near(got: Option<f64>, want: f64) {
    let got = got.expect("happened");
    // Timers round each step up to the next millisecond.
    assert!((got - want).abs() < 0.005, "{got} instead of {want}");
}

/// The player waits for 20 s of media, which is ten of these pieces (2.1 s each). The first
/// request leaves one round trip after the start, when the Unchoke is in, and the first byte
/// takes one more.
#[test]
fn a_lone_fast_peer_starts_when_the_arithmetic_says() {
    let (upload, rtt) = (4e6, 0.2);
    let report = simulate(&lone(upload, rtt, 30.0), 1);
    let piece = f64::from(MIB_PIECE) * CHUNK_WIRE / upload;
    assert!(
        2.0 * rtt + piece < 1.0,
        "ready before the lone-peer hold ends"
    );
    assert_near(report.first_media, 1.0);
    assert_near(report.startup, 2.0 * rtt + 10.0 * piece);
    assert_eq!((report.stalls, report.rebuilds), (0, 0));
}

/// Too slow for 20 s of media, so the player starts 5 s after the first piece. Until then the
/// peer's speed alone decides how many pieces are in.
#[test]
fn a_lone_slow_peer_delivers_its_own_speed() {
    let (upload, rtt) = (1e6, 0.2);
    let piece = f64::from(MIB_PIECE) * CHUNK_WIRE / upload;
    let first = 2.0 * rtt + piece;
    for whole in [3, 7] {
        let secs = 2.0 * rtt + (f64::from(whole) + 0.5) * piece;
        let scenario = lone(upload, rtt, secs);
        let report = simulate(&scenario, 1);
        assert_near(report.first_media, first);
        // The aligner keeps back at most the last two packets.
        let held = u64::from(whole as u32) * scenario.piece_bytes() - report.delivered_bytes;
        assert!(held <= 2 * PACKET as u64, "{held}");
        assert_eq!(report.duplicate_bytes, 0);
    }
    let report = simulate(&lone(upload, rtt, 10.0), 1);
    assert_near(report.startup, first + STARTUP_WAIT_SECS);
}

/// At the live edge the viewer gets each piece one transmission after the peer has it, no
/// matter how fast the peer is.
#[test]
fn a_lone_peer_at_the_live_edge_delivers_the_bitrate() {
    let scenario = lone(4e6, 0.05, 60.0);
    let report = simulate(&scenario, 1);
    let first = FIRST_EDGE - scenario.prefetch_pieces();
    let last = FIRST_EDGE + ((scenario.secs - 0.5) / scenario.piece_secs()) as u64;
    let held = (last + 1 - first) * scenario.piece_bytes() - report.delivered_bytes;
    assert!(held <= 2 * PACKET as u64, "{held}");
    assert_eq!((report.stalls, report.rerequested_pieces), (0, 0));
}

#[test]
fn the_player_counts_what_a_hand_calculation_does() {
    let played = |startup, stalls, stalled_secs| Playback {
        startup,
        stalls,
        stalled_secs,
    };
    assert_eq!(watch(&[], 10.0), played(None, 0, 0.0));
    // 20 s in hand at 2 s; they last until 22 s.
    assert_eq!(
        watch(&[(1.0, 10.0), (2.0, 10.0)], 20.0),
        played(Some(2.0), 0, 0.0)
    );
    // Starts at 6 s with 3 s in hand, runs dry at 9 s. Half a second at 10 s is not enough to
    // go on; 1.5 s at 11 s are, until 13 s.
    assert_eq!(
        watch(&[(1.0, 3.0), (10.0, 0.5), (11.0, 1.5)], 15.0),
        played(Some(6.0), 2, 4.0)
    );
}

/// The pool itself must report one peer fewer as soon as the close gets here, long before any
/// timeout, and play on from the others.
#[test]
fn a_lost_peer_leaves_the_real_pool_at_once() {
    let mut scenario = lone(4e6, 0.2, 40.0);
    scenario.peers = vec![peer(4e6, 0.2); 3];
    scenario.peers[0].leaves_at = Some(20.0);
    let report = simulate(&scenario, 1);
    assert_near(seen(&report, 0.0, Event::Upstreams(2)), 20.1);
    assert_eq!((report.rebuilds, report.stalls), (0, 0), "{report:?}");
    assert_eq!(report.skipped_secs, 0.0);
    assert!(media_in(&report, 30.0, 40.0) > 0);
}

/// The last peer to go takes the pool with it. There is nobody left to dial.
#[test]
fn losing_the_only_peer_ends_the_real_pool() {
    let mut scenario = lone(4e6, 0.2, 40.0);
    scenario.peers[0].leaves_at = Some(20.0);
    let report = simulate(&scenario, 1);
    assert_near(seen(&report, 0.0, Event::Upstreams(0)), 20.1);
    assert_eq!(seen(&report, 1.0, Event::Dialled(0)), None);
    assert_eq!(report.rebuilds, 1);
}

/// A peer that stops answering is asked again, then the pool is given up as stale and dialled
/// again, all by the real code and its real limits. Media comes back once the peer does.
#[test]
fn silence_makes_the_real_pool_ask_again_give_up_redial_and_recover() {
    let mut scenario = lone(4e6, 0.2, 60.0);
    let (from, until) = (20.0, 45.0);
    scenario.peers[0].silent = Some((from, until));
    let report = simulate(&scenario, 1);
    let stale = Event::Recovery(RecoveryEvent::StaleTeardown);
    let given_up = seen(&report, from, stale).expect("the stale limit passed");
    // 12 s after the last chunk, which came in at most one piece time before the silence.
    let last = report
        .output
        .iter()
        .rfind(|&&(at, _)| at < until)
        .unwrap()
        .0;
    assert!((given_up - last - 12.0).abs() < 1.5, "{given_up} {last}");
    assert!(report.rerequested_pieces > 0);
    // A lone producer waits out its first backoff of 1 s. Then come three round trips to dial,
    // and one for the Unchoke before the pool can ask.
    let dialled = seen(&report, given_up, Event::Dialled(0));
    assert_near(dialled, given_up + 1.0 + 3.0 * 0.2);
    let asked = seen(&report, given_up, Event::Asked(0));
    assert_near(asked, dialled.unwrap() + 0.2);
    assert_eq!(media_in(&report, last, until), 0);
    assert!(media_in(&report, until, 60.0) > 0);
}

/// Only output earns a peer an early redial. Peers that send chunks but never finish a
/// piece wait out the backoff. Peers that fed the stream until they went silent do not.
#[test]
fn only_peers_that_produced_output_are_redialled_at_once() {
    let redial_delay = |upload: f64, silent| {
        let mut scenario = lone(upload, 0.2, 60.0);
        scenario.peers = vec![peer(upload, 0.2); 3];
        for peer in &mut scenario.peers {
            peer.silent = silent;
        }
        let report = simulate(&scenario, 1);
        let stale = Event::Recovery(RecoveryEvent::StaleTeardown);
        let given_up = seen(&report, 0.0, stale).expect("the stale limit passed");
        let produced = media_in(&report, 0.0, given_up) > 0;
        let dialled = seen(&report, given_up, Event::Dialled(0));
        (produced, dialled.map(|at| at - given_up))
    };
    let (produced, delay) = redial_delay(16_384.0, None);
    assert!(!produced);
    assert_near(delay, 1.0 + 3.0 * 0.2);
    let (produced, delay) = redial_delay(1e6, Some((20.0, 50.0)));
    assert!(produced);
    assert_near(delay, 3.0 * 0.2);
}

#[test]
fn the_ledger_settles_a_cancelled_chunk_only_when_the_peer_dropped_it() {
    let mut ledger = Ledger {
        owed: vec![HashMap::new()],
        owed_total: vec![0],
        last_ask: vec![None],
        ..Default::default()
    };
    ledger.asked(0.0, 0, Ask::Request { piece: 1, chunk: 0 }, true);
    let before = ledger.trace;
    ledger.asked(1.0, 0, Ask::Cancel { piece: 1, chunk: 0 }, true);
    assert_ne!(ledger.trace, before);
    assert_eq!(ledger.owed_total, [1]);
    ledger.settled(0, 1, 0);
    assert_eq!(ledger.owed_total, [0]);
}

#[test]
fn the_same_seed_gives_the_same_run_and_another_seed_does_not() {
    let run = |index: usize, seed| {
        let timing = Timing {
            secs: 20.0,
            silent: (2.0, 17.0),
            leaves_at: 5.0,
        };
        simulate(&scenarios(seed, timing)[index], seed)
    };
    // A silent peer, a lost one, a slow one among three, and a saturated link with speed changes.
    for index in [3, 4, 5, 8] {
        let first = run(index, 1);
        assert_eq!(first, run(index, 1));
        assert_ne!(first.trace, run(index, 2).trace);
    }
}

/// The short version of the sweep: every scenario once. The limits are what any working
/// scheduler must meet, not what this one reaches today.
#[test]
fn every_scenario_plays() {
    for scenario in scenarios(1, SHORT) {
        let report = simulate(&scenario, 1);
        let name = scenario.name;
        // No scheduler can play a stream from less than its bitrate.
        if name != "lone peer below bitrate" {
            assert!(report.startup.is_some(), "{name}: {report:?}");
        }
        assert!(report.peak_outstanding_pieces >= 1.0, "{name}: {report:?}");
        let fault_over = match name {
            "lone silent peer" => Some(SHORT.silent.1),
            "lost peer" => Some(SHORT.leaves_at),
            _ => None,
        };
        if let Some(at) = fault_over {
            assert!(
                media_in(&report, at + 1.0, SHORT.secs) > 0,
                "{name}: {report:?}"
            );
        }
        if name == "lost peer" {
            let left = (scenario.peers.len() - 1) as u32;
            let seen = seen(&report, SHORT.leaves_at, Event::Upstreams(left));
            assert_near(seen, SHORT.leaves_at + scenario.peers[0].rtt / 2.0);
        }
        if name == "lone silent peer" {
            let stale = Event::Recovery(RecoveryEvent::StaleTeardown);
            let given_up = seen(&report, SHORT.silent.0, stale).expect("went stale");
            assert!(given_up < SHORT.silent.1, "{name}: {report:?}");
            assert!(seen(&report, given_up, Event::Asked(0)).is_some());
        }
        if name == "fast pool" {
            assert_eq!(report.stalls, 0, "{name}: {report:?}");
            assert_eq!(report.skipped_secs, 0.0, "{name}: {report:?}");
        }
    }
}

/// `SIM_SEEDS` (20) runs of every scenario, as a table: mean, and the range in brackets.
#[test]
#[ignore = "scheduler baseline sweep; run explicitly in release mode"]
fn simulated_scheduler_baseline() {
    let seeds: u64 = std::env::var("SIM_SEEDS").map_or(20, |seeds| seeds.parse().unwrap());
    let started = std::time::Instant::now();
    let runs: Vec<(u64, usize)> = (1..=seeds)
        .flat_map(|seed| (0..scenarios(seed, FULL).len()).map(move |index| (seed, index)))
        .collect();
    let next = std::sync::atomic::AtomicUsize::new(0);
    let reports = std::sync::Mutex::new(BTreeMap::new());
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while let Some(&(seed, index)) = runs.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let report = simulate(&scenarios(seed, FULL)[index], seed);
                    reports.lock().unwrap().insert((index, seed), report);
                }
            });
        }
    });
    let reports = reports.into_inner().unwrap();
    println!("| Scenario | Startup (s) | Stalls | Stalled (s) | Skipped (s) | Pieces re-requested | Duplicate (MB) | Late (MB) | Peak outstanding at one peer (pieces) | Pool rebuilds |");
    println!("|---|---|---|---|---|---|---|---|---|---|");
    let mut simulated = 0.0;
    for (index, scenario) in scenarios(1, FULL).iter().enumerate() {
        simulated += scenario.secs * seeds as f64;
        let column = |value: &dyn Fn(&Report) -> f64| {
            let values: Vec<f64> = reports
                .range((index, 0)..=(index, seeds))
                .map(|(_, report)| value(report))
                .collect();
            let mean = values.iter().sum::<f64>() / values.len() as f64;
            let low = values.iter().copied().fold(f64::INFINITY, f64::min);
            let high = values.iter().copied().fold(0.0, f64::max);
            format!("{mean:.1} [{low:.1}, {high:.1}]")
        };
        println!(
            "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            scenario.name,
            column(&|r| r.startup.unwrap_or(scenario.secs)),
            column(&|r| f64::from(r.stalls)),
            column(&|r| r.stalled_secs),
            column(&|r| r.skipped_secs),
            column(&|r| f64::from(r.rerequested_pieces)),
            column(&|r| r.duplicate_bytes as f64 / 1e6),
            column(&|r| r.late_bytes as f64 / 1e6),
            column(&|r| r.peak_outstanding_pieces),
            column(&|r| f64::from(r.rebuilds)),
        );
    }
    let trace = reports
        .values()
        .fold(0, |all: u64, report| all.rotate_left(1) ^ report.trace);
    println!("trace {trace:016x}");
    println!(
        "{seeds} seeds, {simulated:.0} s of playback in {:.1} s",
        started.elapsed().as_secs_f64()
    );
}
