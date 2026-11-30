//! Issue #601: a full pool replaces lagging upstreams with fresher ones, with bounded churn.
use super::refresh::*;
use super::*;

const PREFETCH: u64 = 20;

fn freshness(next_needed: u64, head: u64) -> Freshness {
    Freshness {
        next_needed,
        head,
        lag: lag_pieces(PREFETCH),
    }
}

fn candidate(i: u16) -> SocketAddrV4 {
    SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, i + 1)
}

/// An unchoked, productive upstream with an open window ending at `max_piece`.
fn view(id: u64, max_piece: u64) -> UpstreamView {
    UpstreamView {
        id,
        min_piece: 0,
        max_piece,
        in_flight: 0,
        unchoked: true,
        produced_output: true,
    }
}

fn choking(view: UpstreamView) -> UpstreamView {
    UpstreamView {
        unchoked: false,
        ..view
    }
}

#[test]
fn the_lag_threshold_is_a_quarter_of_the_cushion_within_bounds() {
    assert_eq!(lag_pieces(0), 2);
    assert_eq!(lag_pieces(8), 2);
    assert_eq!(lag_pieces(20), 5);
    assert_eq!(lag_pieces(32), 8);
    assert_eq!(lag_pieces(10_000), 64);
}

#[test]
fn the_admission_floor_is_stricter_than_the_eviction_floor_and_never_above_the_head() {
    for head in [0u64, 1, 5, 20, 100, 1000] {
        for behind in [0, 1, 4, 5, 9, 10, 20, 40] {
            let next_needed = (head + 1).saturating_sub(behind);
            for prefetch in [0, 8, 20, 32, 10_000] {
                let f = Freshness {
                    next_needed,
                    head,
                    lag: lag_pieces(prefetch),
                };
                assert!(
                    f.admission_floor() >= f.eviction_floor(),
                    "hysteresis: {f:?}"
                );
                assert!(
                    f.admission_floor() <= head,
                    "a peer at the head is admitted: {f:?}"
                );
            }
        }
    }
    // Cursor far behind the head: the cursor lead decides.
    let f = freshness(80, 100);
    assert_eq!((f.eviction_floor(), f.admission_floor()), (85, 90));
    // Caught up: the gap to the corroborated head decides.
    let f = freshness(101, 100);
    assert_eq!((f.eviction_floor(), f.admission_floor()), (96, 99));
}

#[test]
fn the_victim_is_the_most_lagging_upstream_past_its_tenure_with_a_fresh_peer_covering() {
    let base = Instant::now();
    let now = base + MIN_UPSTREAM_TENURE;
    let f = freshness(80, 100);
    let mut refresh = UpstreamRefresh::starting(base);
    let peers = [view(1, 100), view(2, 84), view(3, 82), view(4, 86)];
    assert_eq!(refresh.lagging_victim(now, f, &peers), Some(3));

    // Within its tenure a peer is left alone; the next lagging one is chosen instead.
    refresh.note_admitted(3, base + Duration::from_secs(5), None, 82, true, |_| true);
    assert_eq!(refresh.lagging_victim(now, f, &peers), Some(2));

    // No peer that is not lagging covers the cursor: keep everyone.
    let mut refresh = UpstreamRefresh::starting(base);
    let uncovered = [
        UpstreamView {
            min_piece: 81,
            ..view(1, 100)
        },
        view(2, 84),
    ];
    assert_eq!(refresh.lagging_victim(now, f, &uncovered), None);

    // Nobody is lagging.
    assert_eq!(
        refresh.lagging_victim(now, f, &[view(1, 100), view(2, 85)]),
        None
    );
}

#[test]
fn only_an_unchoked_productive_fresh_upstream_covers_a_replacement() {
    let base = Instant::now();
    let now = base + MIN_UPSTREAM_TENURE;
    let f = freshness(80, 100);
    let mut refresh = UpstreamRefresh::starting(base);
    // The fresh windows choke us: the lagging upstream at 82 is our only working source
    // of the cursor and stays.
    let peers = [
        choking(view(1, 100)),
        choking(view(2, 100)),
        choking(view(3, 84)),
        view(4, 82),
    ];
    assert_eq!(refresh.lagging_victim(now, f, &peers), None);
    // A fresh window nobody has delivered from does not count either.
    let unproven = UpstreamView {
        produced_output: false,
        ..view(1, 100)
    };
    assert_eq!(
        refresh.lagging_victim(now, f, &[unproven, view(2, 100), view(3, 84)]),
        Some(3),
        "the other fresh upstream is proven"
    );
    assert_eq!(
        refresh.lagging_victim(now, f, &[unproven, view(3, 84)]),
        None
    );
}

#[test]
fn a_lagging_upstream_that_chokes_us_or_is_idle_goes_first() {
    let base = Instant::now();
    let now = base + MIN_UPSTREAM_TENURE;
    let f = freshness(80, 100);
    let mut refresh = UpstreamRefresh::starting(base);
    let busy = |id, max| UpstreamView {
        in_flight: 2,
        ..view(id, max)
    };
    // The oldest window is still delivering; the choking one goes instead.
    let peers = [view(1, 100), busy(2, 82), choking(busy(3, 84))];
    assert_eq!(refresh.lagging_victim(now, f, &peers), Some(3));
    // Unchoked: an idle laggard goes before a busy one with an older window.
    let peers = [view(1, 100), busy(2, 82), view(3, 84)];
    assert_eq!(refresh.lagging_victim(now, f, &peers), Some(3));
}

#[test]
fn replacements_are_rate_limited_and_back_off_when_no_fresh_peer_arrives() {
    let base = Instant::now();
    let check = Duration::from_secs(1);
    let mut refresh = UpstreamRefresh::starting(base);
    assert!(refresh.due(base, check));
    assert!(!refresh.due(base, check), "one scan per check interval");
    refresh.record_eviction(base, 82);
    assert!(refresh.reserved(base));
    assert!(refresh.gate_applies(base, 3, 4));
    assert!(
        !refresh.gate_applies(base, 2, 4),
        "only the last slot is held"
    );
    let at = |s| base + Duration::from_secs(s);
    assert!(!refresh.due(at(9), check));
    // The reservation ends unfilled: the slot opens and the interval doubles.
    let end = refresh.expire(at(30)).expect("expired");
    assert_eq!(end.outcome, ReservationOutcome::Unfilled);
    assert!(!refresh.reserved(at(30)));
    assert!(!refresh.gate_applies(at(30), 3, 4));
    assert!(!refresh.due(at(15), check), "now twice the base interval");
    assert!(refresh.due(at(20), check));

    // A fresh peer filling a reserved slot ends the reservation, and resets the interval
    // once it has unchoked us.
    refresh.record_eviction(at(20), 82);
    let end = refresh
        .note_admitted(9, at(25), Some(freshness(80, 100)), 97, true, |_| true)
        .expect("filled");
    assert_eq!(end.outcome, ReservationOutcome::Filled);
    assert!(!refresh.reserved(at(25)));
    assert_eq!(refresh.interval(), EVICTION_INTERVAL);
    assert!(refresh.due(at(30), check));
}

#[test]
fn a_fresh_peer_that_keeps_choking_us_does_not_reset_the_backoff() {
    let base = Instant::now();
    let at = |s| base + Duration::from_secs(s);
    let mut refresh = UpstreamRefresh::starting(base);
    refresh.record_eviction(at(0), 82);
    refresh.expire(at(15)).expect("expired");
    assert_eq!(refresh.interval(), 2 * EVICTION_INTERVAL);
    refresh.record_eviction(at(20), 82);
    // The slot is taken, but the peer has not unchoked us.
    assert!(refresh
        .note_admitted(9, at(21), Some(freshness(80, 100)), 97, false, |_| true)
        .is_some_and(|end| end.outcome == ReservationOutcome::Filled));
    assert!(!refresh.holding());
    assert_eq!(refresh.interval(), 2 * EVICTION_INTERVAL, "not reset yet");
    refresh.note_unchoked(3);
    assert_eq!(refresh.interval(), 2 * EVICTION_INTERVAL, "another peer");
    refresh.note_unchoked(9);
    assert_eq!(
        refresh.interval(),
        EVICTION_INTERVAL,
        "it delivered on its window"
    );
}

#[test]
fn declined_candidates_are_released_when_the_reservation_ends_or_its_budget_runs_out() {
    let base = Instant::now();
    let at = |s| base + Duration::from_secs(s);
    // Cursor 80, head 100: lagging below 85, admitted from 90.
    let f = freshness(80, 100);
    let mut refresh = UpstreamRefresh::starting(base);
    assert_eq!(
        refresh.screen(f, candidate(0), 50),
        Screening::Admit,
        "no reservation, nothing to hold out for"
    );
    refresh.record_eviction(at(0), 82);
    let until = at(0) + SLOT_RESERVATION;
    assert_eq!(refresh.reserved_until(), Some(until));
    assert_eq!(refresh.screen(f, candidate(50), 90), Screening::Admit);
    for i in 0..3 {
        assert_eq!(
            refresh.screen(f, candidate(i), 80 + u64::from(i)),
            Screening::Decline { until }
        );
    }
    let end = refresh.expire(at(15)).expect("expired");
    assert_eq!(
        end,
        ReservationEnd {
            declined: (0..3).map(candidate).collect(),
            best_declined: Some(82),
            outcome: ReservationOutcome::Unfilled,
        }
    );
    // The budget: once it is used up, a candidate as fresh as the evicted upstream ends
    // the reservation early.
    refresh.record_eviction(at(40), 82);
    let until = at(40) + SLOT_RESERVATION;
    for i in 0..MAX_DECLINES_PER_RESERVATION as u16 - 1 {
        assert_eq!(
            refresh.screen(f, candidate(i), 84),
            Screening::Decline { until }
        );
    }
    let Screening::Opened(end) = refresh.screen(f, candidate(99), 82) else {
        panic!("budget used up");
    };
    assert_eq!(end.declined.len(), MAX_DECLINES_PER_RESERVATION);
    assert_eq!(end.outcome, ReservationOutcome::Unfilled);
    assert!(!refresh.reserved(at(41)));
    assert_eq!(
        refresh.interval(),
        STRETCHED_EVICTION_INTERVALS[0],
        "two reservations in a row found only lagging candidates"
    );
}

#[test]
fn a_used_up_budget_never_hands_the_slot_to_a_peer_worse_than_the_evicted_one() {
    let base = Instant::now();
    let at = |s| base + Duration::from_secs(s);
    let f = freshness(80, 100);
    let mut refresh = UpstreamRefresh::starting(base);
    refresh.record_eviction(at(0), 84);
    let until = at(0) + SLOT_RESERVATION;
    for i in 0..MAX_DECLINES_PER_RESERVATION as u16 - 1 {
        assert_eq!(
            refresh.screen(f, candidate(i), 86),
            Screening::Decline { until }
        );
    }
    // The candidate that uses up the budget, and every later one, is behind the evicted
    // upstream's window end: still declined, and the declined list stays bounded.
    for i in 100..140 {
        assert_eq!(
            refresh.screen(f, candidate(i), 83),
            Screening::Decline { until }
        );
    }
    assert!(refresh.holding());
    // The next one at least as fresh as the evicted upstream takes the slot.
    let Screening::Opened(end) = refresh.screen(f, candidate(200), 84) else {
        panic!("as fresh as the evicted upstream");
    };
    assert_eq!(end.declined.len(), MAX_DECLINES_PER_RESERVATION);
    assert_eq!(end.best_declined, Some(86));

    // With nobody that fresh, the reservation's expiry still opens the slot.
    refresh.record_eviction(at(100), 84);
    for i in 0..2 * MAX_DECLINES_PER_RESERVATION as u16 {
        assert!(matches!(
            refresh.screen(f, candidate(i), 81),
            Screening::Decline { .. }
        ));
    }
    let end = refresh.expire(at(100) + SLOT_RESERVATION).expect("expired");
    assert_eq!(end.outcome, ReservationOutcome::Unfilled);
    assert!(!refresh.gate_applies(at(100) + SLOT_RESERVATION, 3, 4));
}

#[test]
fn reservations_that_only_find_lagging_candidates_stretch_the_interval_until_a_fresh_peer_unchokes()
{
    let base = Instant::now();
    let at = |s| base + Duration::from_secs(s);
    let f = freshness(80, 100);
    let mut refresh = UpstreamRefresh::starting(base);
    let unfilled = |refresh: &mut UpstreamRefresh, t: u64, best: Option<u64>| {
        refresh.record_eviction(at(t), 82);
        if let Some(best) = best {
            refresh.screen(f, candidate(0), best);
        }
        refresh.expire(at(t) + SLOT_RESERVATION).unwrap();
        refresh.interval()
    };
    // The best declined candidate is itself lagging (below 85): the first such
    // reservation only doubles the interval, the second stretches it past the cap.
    assert_eq!(unfilled(&mut refresh, 0, Some(84)), 2 * EVICTION_INTERVAL);
    assert_eq!(
        unfilled(&mut refresh, 100, Some(84)),
        STRETCHED_EVICTION_INTERVALS[0]
    );
    assert_eq!(
        unfilled(&mut refresh, 1000, Some(84)),
        STRETCHED_EVICTION_INTERVALS[1]
    );
    assert_eq!(
        unfilled(&mut refresh, 2000, None),
        STRETCHED_EVICTION_INTERVALS[1],
        "never shrinks without a fresh peer"
    );
    // The stretch survives a rebuild.
    let check = Duration::from_secs(1);
    let mut rebuilt = UpstreamRefresh::resuming(at(2100), refresh.backoff());
    assert_eq!(rebuilt.interval(), STRETCHED_EVICTION_INTERVALS[1]);
    assert!(!rebuilt.due(at(2959), check));
    assert!(rebuilt.due(at(2960), check));

    // A fresh peer that takes a reserved slot and unchokes us resets it.
    rebuilt.record_eviction(at(2960), 82);
    rebuilt.note_admitted(9, at(2961), Some(f), 97, true, |_| true);
    assert_eq!(rebuilt.interval(), EVICTION_INTERVAL);

    // A candidate that was not lagging, only short of the admission floor, breaks the
    // streak: the swarm has fresher peers, just not fresh enough.
    let mut refresh = UpstreamRefresh::starting(base);
    assert_eq!(unfilled(&mut refresh, 0, Some(84)), 2 * EVICTION_INTERVAL);
    assert_eq!(unfilled(&mut refresh, 100, Some(87)), 4 * EVICTION_INTERVAL);
    assert_eq!(unfilled(&mut refresh, 200, Some(84)), 8 * EVICTION_INTERVAL);
    // Reservations that declined nobody neither count nor break it.
    assert_eq!(unfilled(&mut refresh, 300, None), 16 * EVICTION_INTERVAL);
    assert_eq!(
        unfilled(&mut refresh, 400, Some(84)),
        STRETCHED_EVICTION_INTERVALS[0]
    );
}

#[test]
fn a_candidate_is_judged_lagging_against_the_floor_when_it_was_declined() {
    // The cursor moves about two lags during one reservation. A candidate declined at
    // its start, past the eviction floor then (85) but short of the admission floor
    // (90), is not lagging, even though its window end is below the floor once the
    // reservation expires (97). Two such reservations must not stretch the interval.
    let base = Instant::now();
    let at = |s| base + Duration::from_secs(s);
    let then = freshness(80, 100);
    let later = freshness(92, 112);
    assert!(87 >= then.eviction_floor() && 87 < then.admission_floor());
    assert!(87 < later.eviction_floor());
    let mut refresh = UpstreamRefresh::starting(base);
    for (i, t) in [0, 100].into_iter().enumerate() {
        refresh.record_eviction(at(t), 82);
        assert!(matches!(
            refresh.screen(then, candidate(0), 87),
            Screening::Decline { .. }
        ));
        let end = refresh.expire(at(t) + SLOT_RESERVATION).expect("expired");
        assert_eq!(end.best_declined, Some(87));
        assert_eq!(refresh.interval(), (2 << i) * EVICTION_INTERVAL, "{i}");
    }
}

#[test]
fn colluding_hosts_cannot_lift_the_eviction_head_past_the_pieces_we_received() {
    // Two hosts corroborate a head of 1000, but the highest piece anyone delivered is 100:
    // an upstream ending at 100 is not lagging, whatever they claim.
    let f = Freshness::new(98, 1000, 100, PREFETCH);
    assert_eq!(f.head, 100);
    assert_eq!(f.eviction_floor(), 100 + 1 - lag_pieces(PREFETCH), "{f:?}");
    assert!(
        f.admission_floor() <= 100,
        "a peer at the real edge is admitted: {f:?}"
    );
    // An honest head at or below what we received is used as is.
    assert_eq!(Freshness::new(80, 100, 100, PREFETCH).head, 100);
    assert_eq!(Freshness::new(80, 100, 120, PREFETCH).head, 100);
    assert_eq!(Freshness::new(80, 100, 90, PREFETCH).head, 90);
    // Never behind the piece before the cursor.
    assert_eq!(Freshness::new(200, 100, 50, PREFETCH).head, 199);
}

#[test]
fn the_pacing_survives_a_pool_rebuild() {
    let base = Instant::now();
    let at = |s| base + Duration::from_secs(s);
    let check = Duration::from_secs(1);
    let mut refresh = UpstreamRefresh::starting(base);
    refresh.record_eviction(at(0), 82);
    // Rebuilt while the slot is still reserved: that counts as no fresh peer.
    let mut rebuilt = UpstreamRefresh::resuming(at(5), refresh.backoff());
    assert_eq!(rebuilt.interval(), 2 * EVICTION_INTERVAL);
    assert!(
        !rebuilt.holding(),
        "the reservation belonged to the old pool"
    );
    assert!(
        !rebuilt.due(at(19), check),
        "the last replacement still counts"
    );
    assert!(rebuilt.due(at(20), check));
}

/// A synthetic live swarm, driven once per second through the policy above. The live edge
/// advances 0.75 pieces/s. Each peer's window ends `lag` pieces behind the edge and, unless
/// it chokes us, it delivers `rate` milli-pieces per second of the pieces we need while its
/// window still covers our cursor, and requests run ahead to its window end, so the
/// highest received piece follows the freshest delivering window. Refill dials up to
/// [`SIM_PARALLEL`] candidates per second, round robin, as background refill does with
/// `max_parallel_connect`.
///
/// Every reserved-slot decision goes through the actor's own functions (`expire`,
/// `lagging_victim`, `record_eviction`, `gate_applies`, `screen`, `note_admitted`), so a
/// regression in them fails these simulations too (#606).
#[derive(Clone, Copy)]
struct SimPeer {
    lag: u64,
    rate: u64,
    chokes: bool,
}

const FRESH: SimPeer = SimPeer {
    lag: 0,
    rate: 250,
    chokes: false,
};
const LAGGING: SimPeer = SimPeer {
    lag: 19,
    rate: 100,
    chokes: false,
};
/// A fresh window that never unchokes us.
const CHOKER: SimPeer = SimPeer {
    chokes: true,
    ..FRESH
};
const SIM_MAX_ACTIVE: usize = 4;
const SIM_PARALLEL: usize = 4;
const EDGE_RATE: u64 = 750;

#[derive(Debug, Default)]
struct Sim {
    evictions: usize,
    last_eviction_at: Option<u64>,
    min_pool: usize,
    /// The longest run of seconds the pool was short of its maximum.
    longest_short: u64,
    /// Seconds a pool window covered the cursor but none of an upstream that unchoked us.
    uncovered: u64,
    /// Replacements after the first two minutes.
    late_evictions: usize,
    final_gap: u64,
    max_gap: u64,
}

fn sim_addr(candidate: usize) -> SocketAddrV4 {
    SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, candidate as u16 + 1)
}

struct SimSlot {
    peer: usize,
    id: u64,
    produced: bool,
}

fn simulate(swarm: &[SimPeer], initial: &[usize], replace: bool, secs: u64) -> Sim {
    let base = Instant::now();
    let mut refresh = UpstreamRefresh::starting(base);
    let mut edge: u64 = 1_000_000;
    let mut cursor = edge - PREFETCH * 1000;
    let mut head = edge / 1000;
    let mut received = head;
    let mut pool: Vec<SimSlot> = initial
        .iter()
        .map(|&peer| SimSlot {
            peer,
            id: peer as u64,
            produced: false,
        })
        .collect();
    let mut next_id = swarm.len() as u64;
    let mut cooldown = vec![base; swarm.len()];
    let mut next_candidate = 0;
    let mut short = 0;
    let mut sim = Sim {
        min_pool: usize::MAX,
        ..Default::default()
    };
    let release = |cooldown: &mut [Instant], end: ReservationEnd, now: Instant| {
        for addr in end.declined {
            let c = usize::from(addr.port() - 1);
            cooldown[c] = cooldown[c].min(now);
        }
    };
    for t in 1..=secs {
        let now = base + Duration::from_secs(t);
        edge += EDGE_RATE;
        let edge_piece = edge / 1000;
        let max_of = |p: usize| edge_piece.saturating_sub(swarm[p].lag);
        let next = cursor / 1000;
        if t > 5
            && pool.iter().any(|s| max_of(s.peer) >= next)
            && !pool
                .iter()
                .any(|s| !swarm[s.peer].chokes && max_of(s.peer) >= next)
        {
            sim.uncovered += 1;
        }
        let mut served = 0;
        for slot in &mut pool {
            if !swarm[slot.peer].chokes && max_of(slot.peer) >= next {
                served += swarm[slot.peer].rate;
                slot.produced = true;
                received = received.max(max_of(slot.peer));
            }
        }
        let cap = pool.iter().map(|s| max_of(s.peer)).max().unwrap_or(0) + 1;
        cursor = (cursor + served).min(cap * 1000).max(cursor);
        let mut edges: Vec<u64> = pool.iter().map(|s| max_of(s.peer)).collect();
        edges.sort_unstable();
        if edges.len() >= 2 {
            head = head.max(edges[edges.len() - 2]);
        }
        let next = cursor / 1000;
        let f = Freshness::new(next, head, received, PREFETCH);
        let in_pool = |pool: &[SimSlot], c: usize| pool.iter().any(|s| s.peer == c);
        if replace {
            if let Some(end) = refresh.expire(now) {
                release(&mut cooldown, end, now);
            }
            if pool.len() >= SIM_MAX_ACTIVE && refresh.due(now, Duration::from_secs(1)) {
                let views: Vec<_> = pool
                    .iter()
                    .map(|s| UpstreamView {
                        unchoked: !swarm[s.peer].chokes,
                        produced_output: s.produced,
                        ..view(s.id, max_of(s.peer))
                    })
                    .collect();
                let untried = (0..swarm.len()).any(|c| cooldown[c] <= now && !in_pool(&pool, c));
                if let Some(victim) = refresh.lagging_victim(now, f, &views).filter(|_| untried) {
                    let at = pool.iter().position(|s| s.id == victim).unwrap();
                    let slot = pool.remove(at);
                    cooldown[slot.peer] = now + LAGGING_PEER_COOLDOWN;
                    refresh.record_eviction(now, max_of(slot.peer));
                    sim.evictions += 1;
                    sim.late_evictions += usize::from(t > 120);
                    sim.last_eviction_at = Some(t);
                }
            }
        }
        let mut dials = 0;
        while pool.len() < SIM_MAX_ACTIVE && dials < SIM_PARALLEL {
            let Some(c) = (0..swarm.len())
                .map(|i| (next_candidate + i) % swarm.len())
                .find(|&c| cooldown[c] <= now && !in_pool(&pool, c))
            else {
                break;
            };
            dials += 1;
            next_candidate = c + 1;
            let max = max_of(c);
            let resumable = max >= next || (next > f.head && max >= f.head);
            if !resumable {
                cooldown[c] = now + Duration::from_secs(8);
                continue;
            }
            let gate =
                (replace && refresh.gate_applies(now, pool.len(), SIM_MAX_ACTIVE)).then_some(f);
            if let Some(f) = gate {
                match refresh.screen(f, sim_addr(c), max) {
                    Screening::Admit => (),
                    Screening::Decline { until } => {
                        cooldown[c] = until;
                        continue;
                    }
                    Screening::Opened(end) => release(&mut cooldown, end, now),
                }
            }
            pool.push(SimSlot {
                peer: c,
                id: next_id,
                produced: false,
            });
            let ids: Vec<u64> = pool.iter().map(|s| s.id).collect();
            if let Some(end) =
                refresh.note_admitted(next_id, now, gate, max, !swarm[c].chokes, |id| {
                    ids.contains(&id)
                })
            {
                release(&mut cooldown, end, now);
            }
            next_id += 1;
        }
        let gap = edge_piece.saturating_sub(cursor / 1000);
        sim.max_gap = sim.max_gap.max(gap);
        sim.final_gap = gap;
        if t > 5 {
            sim.min_pool = sim.min_pool.min(pool.len());
            short = if pool.len() < SIM_MAX_ACTIVE {
                short + 1
            } else {
                0
            };
            sim.longest_short = sim.longest_short.max(short);
        }
    }
    sim
}

/// Two fresh and two lagging upstreams, with fresh and lagging candidates interleaved.
fn mixed_swarm() -> Vec<SimPeer> {
    let mut swarm = vec![FRESH, FRESH, LAGGING, LAGGING];
    for i in 0..24 {
        swarm.push(if i % 6 == 5 { FRESH } else { LAGGING });
    }
    swarm
}

#[test]
fn with_fresher_peers_available_the_cursor_keeps_up_with_the_live_edge() {
    let swarm = mixed_swarm();
    let before = simulate(&swarm, &[0, 1, 2, 3], false, 600);
    let after = simulate(&swarm, &[0, 1, 2, 3], true, 600);
    // Without replacement the pool keeps delivering 0.70 pieces/s against a 0.75 edge.
    assert!(
        before.final_gap > PREFETCH + 20,
        "the old policy falls behind: {before:?}"
    );
    assert_eq!(before.evictions, 0);
    // With it, both lagging upstreams are replaced by fresh ones and the cursor catches up.
    assert!(after.final_gap <= 2, "the cursor keeps up: {after:?}");
    assert!(after.max_gap <= PREFETCH + 2, "{after:?}");
    assert_eq!(after.evictions, 2, "{after:?}");
    assert!(after.last_eviction_at.is_some_and(|t| t <= 60), "{after:?}");
    assert!(after.min_pool >= SIM_MAX_ACTIVE - 1, "{after:?}");
    assert_eq!(after.uncovered, 0, "{after:?}");
}

/// What replacement may cost, in pieces of cursor progress: per eviction, one lagging
/// peer's delivery for the reservation plus the one-second refill step of the model.
fn reservation_cost(evictions: usize) -> u64 {
    (evictions as u64 * LAGGING.rate * (SLOT_RESERVATION.as_secs() + 1)).div_ceil(1000)
}

/// The most replacements the eviction interval allows in `secs`: doubling from 10 s to
/// the 320 s cap takes six, then one per cap.
fn churn_bound(secs: u64) -> usize {
    6 + (secs / MAX_EVICTION_INTERVAL.as_secs()) as usize
}

#[test]
fn without_fresher_peers_churn_is_bounded_and_the_pool_keeps_its_slots() {
    let mut swarm = vec![FRESH, FRESH, LAGGING, LAGGING];
    swarm.extend(std::iter::repeat_n(LAGGING, 24));
    let before = simulate(&swarm, &[0, 1, 2, 3], false, 3600);
    let after = simulate(&swarm, &[0, 1, 2, 3], true, 3600);
    // As the cursor falls behind, the lagging peers' windows cover more of what it needs,
    // so they soon stop counting as lagging.
    assert!(after.evictions <= churn_bound(3600), "{after:?}");
    assert!(
        after.last_eviction_at.is_some_and(|t| t <= 120),
        "{after:?}"
    );
    assert!(after.min_pool >= SIM_MAX_ACTIVE - 1, "{after:?}");
    assert!(
        after.final_gap <= before.final_gap + reservation_cost(after.evictions),
        "before {before:?}, after {after:?}"
    );
}

#[test]
fn a_steady_pool_without_fresher_peers_loses_at_most_its_reservations() {
    // The fresh upstreams exactly hold the cursor's distance to the edge, so the lagging
    // ones stay lagging, and no candidate is fresher: the worst case for churn. Each
    // replacement leaves one slot short for at most one reservation (here only until the
    // decline budget runs out), and the interval backs off to its cap: after the first
    // couple of minutes, at most one replacement per cap.
    const STEADY: SimPeer = SimPeer {
        lag: 0,
        rate: 275,
        chokes: false,
    };
    let mut swarm = vec![STEADY, STEADY, LAGGING, LAGGING];
    swarm.extend(std::iter::repeat_n(LAGGING, 24));
    let before = simulate(&swarm, &[0, 1, 2, 3], false, 3600);
    let after = simulate(&swarm, &[0, 1, 2, 3], true, 3600);
    assert_eq!(before.final_gap, PREFETCH, "{before:?}");
    assert!(after.evictions <= churn_bound(3600), "{after:?}");
    assert!(
        after.late_evictions <= (3600 / MAX_EVICTION_INTERVAL.as_secs()) as usize,
        "{after:?}"
    );
    // Every reservation declines only lagging candidates, so after two the interval is
    // stretched past the cap (#606): 13 replacements an hour without the stretch, 6 with.
    assert!(
        after.late_evictions <= (3600 / STRETCHED_EVICTION_INTERVALS[0].as_secs()) as usize,
        "{after:?}"
    );
    assert!(
        after.longest_short <= SLOT_RESERVATION.as_secs(),
        "{after:?}"
    );
    assert!(after.min_pool >= SIM_MAX_ACTIVE - 1, "{after:?}");
    assert!(
        after.final_gap <= before.final_gap + reservation_cost(after.evictions),
        "before {before:?}, after {after:?}"
    );
}

#[test]
fn a_reserved_slot_is_refilled_as_soon_as_its_reservation_ends() {
    // Few candidates, all lagging: each is dialled and declined early in the reservation,
    // and must be dialable again the moment it ends.
    let mut few = vec![FRESH, FRESH, LAGGING, LAGGING];
    few.extend(std::iter::repeat_n(LAGGING, 6));
    let after = simulate(&few, &[0, 1, 2, 3], true, 600);
    assert!(after.evictions >= 1, "{after:?}");
    assert!(
        after.longest_short <= SLOT_RESERVATION.as_secs(),
        "the slot waits at most one reservation: {after:?}"
    );
    // Many lagging candidates: the decline budget ends the reservation early.
    let mut many = vec![FRESH, FRESH, LAGGING, LAGGING];
    many.extend(std::iter::repeat_n(LAGGING, 40));
    let after = simulate(&many, &[0, 1, 2, 3], true, 600);
    assert!(after.evictions >= 1, "{after:?}");
    assert!(
        after.longest_short <= (MAX_DECLINES_PER_RESERVATION / SIM_PARALLEL) as u64 + 1,
        "{after:?}"
    );
}

#[test]
fn fresh_windows_that_choke_us_never_get_our_working_upstreams_replaced() {
    // The fresh windows set the corroborated head but never unchoke us: the lagging
    // upstreams are all that serves the cursor, fast enough to hold it just behind their
    // windows, so they stay lagging. None is replaced for the choking windows.
    const HOLDING: SimPeer = SimPeer {
        lag: 19,
        rate: 375,
        chokes: false,
    };
    let mut swarm = vec![CHOKER, CHOKER, HOLDING, HOLDING];
    swarm.extend(std::iter::repeat_n(LAGGING, 24));
    let before = simulate(&swarm, &[0, 1, 2, 3], false, 600);
    let after = simulate(&swarm, &[0, 1, 2, 3], true, 600);
    assert_eq!(after.evictions, 0, "{after:?}");
    assert_eq!(after.uncovered, before.uncovered, "{after:?}");
    assert_eq!(after.final_gap, before.final_gap, "{after:?}");
}

#[test]
fn one_fresh_upstream_alone_never_marks_the_others_lagging() {
    // A single fresh window is one peer's claim: the corroborated head stays with the
    // second-highest edge, so nobody is replaced on its word (#560).
    let mut swarm = vec![FRESH, LAGGING, LAGGING, LAGGING];
    swarm.extend(std::iter::repeat_n(FRESH, 8));
    let after = simulate(&swarm, &[0, 1, 2, 3], true, 600);
    assert_eq!(after.evictions, 0, "{after:?}");
}

// --- Actor level -----------------------------------------------------------------------

fn info() -> StreamInfo {
    StreamInfo {
        protection: None,
        infohash: [0; 20],
        piece_length: 4,
        chunk_length: 2,
        trackers: vec![],
        metadata: Default::default(),
        sig_len: 0,
        source_pubkey: vec![],
    }
}

fn window(min_piece: u64, max_piece: u64) -> WireLivePosition {
    WireLivePosition {
        min_piece: min_piece as i64,
        max_piece: max_piece as i64,
        position: -1,
        distance_from_source: 1,
    }
}

fn addr(id: u16) -> SocketAddrV4 {
    SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 0, id as u8), 7000)
}

struct Fixture {
    info: StreamInfo,
    identity: Identity,
    policy: LiveRecoveryConfig,
    seed: SeedConfig,
    store: Arc<tokio::sync::Mutex<PieceStore>>,
    tx: mpsc::Sender<LiveOutput>,
    _output: mpsc::Receiver<LiveOutput>,
    downloaded: Arc<AtomicU64>,
    uploaded: Arc<AtomicU64>,
    served: Arc<AtomicU32>,
    count: Arc<AtomicU32>,
    continuity: Continuity,
    candidates: SessionCandidates,
    discovery: Option<DiscoveryRun>,
    windows: Vec<(u64, u64)>,
    /// Upstreams that have not produced output yet.
    unproductive: Vec<u64>,
}

impl Fixture {
    /// A pool after output, cursor at `cursor`, with one upstream per `(min, max)` window
    /// (ids from 1), and a default `max_active_upstreams` of 4.
    fn new(head: u64, cursor: u64, windows: &[(u64, u64)]) -> Self {
        let info = info();
        let policy = LiveRecoveryConfig::default();
        let (mut continuity, start) = Continuity::fresh(&info, 0, head, PREFETCH, policy);
        assert!(cursor >= start);
        continuity.reasm.skip_to(cursor);
        continuity.emitted = 1;
        for (i, &(min, max)) in windows.iter().enumerate() {
            let id = i as u64 + 1;
            continuity.register_active_peer(id, addr(id as u16), window(min, max));
            continuity.set_peer_unchoked(id, true);
        }
        continuity.refresh_trusted_head();
        let (tx, output) = mpsc::channel(1);
        Self {
            seed: SeedConfig {
                peer_policy: Default::default(),
                metrics: None,
                registry: SeedRegistry::new(),
                store_factory: test_store_factory(4096, None),
                enabled: false,
                prefetch_pieces: PREFETCH,
                live_recovery: policy,
                warm_peers: WarmPeerCache::memory(),
            },
            store: Arc::new(tokio::sync::Mutex::new(PieceStore::new(4, 2, 4096))),
            info,
            identity: Identity::generate(),
            policy,
            tx,
            _output: output,
            downloaded: Default::default(),
            uploaded: Default::default(),
            served: Default::default(),
            count: Default::default(),
            continuity,
            candidates: SessionCandidates::default(),
            discovery: None,
            windows: windows.to_vec(),
            unproductive: Vec::new(),
        }
    }

    /// These upstreams have not unchoked us.
    fn choke(&mut self, ids: &[u64]) {
        for &id in ids {
            self.continuity.set_peer_unchoked(id, false);
        }
    }

    /// The actor, its upstreams admitted `tenure` ago.
    fn actor(&mut self, tenure: Duration) -> PoolActor<'_> {
        let peers = self
            .windows
            .iter()
            .enumerate()
            .map(|(i, &(min, max))| {
                let id = i as u64 + 1;
                let (commands, _) = mpsc::channel(64);
                let peer = PeerRuntime {
                    addr: addr(id as u16),
                    min_piece: min,
                    max_piece: max,
                    unchoked_peer: false,
                    produced_output: !self.unproductive.contains(&id),
                    seen_ids: HashSet::new(),
                    commands,
                    worker: tokio::spawn(std::future::pending()),
                };
                (id, peer)
            })
            .collect::<BTreeMap<_, _>>();
        let (event_tx, event_rx) = mpsc::channel(128);
        let (pex_tx, refill_rx) = mpsc::channel(2);
        PoolActor {
            output_reservation: None,
            activation: None,
            reciprocal: Default::default(),
            refresh: UpstreamRefresh::resuming(
                Instant::now() - tenure,
                self.continuity.refresh_backoff,
            ),
            publication: None,
            gossip: None,
            closed_peer_events: BTreeMap::new(),
            observed_retry: Instant::now(),
            observed_capacity: (peers.len(), 0),
            refill_closed: true,
            next_peer_id: peers.len() as u64 + 1,
            loss_count: 0,
            peers,
            learned_pending: HashSet::new(),
            learned_connects: tokio::task::JoinSet::new(),
            inbound: Default::default(),
            pex_tx,
            refill_rx,
            event_rx,
            event_tx,
            _stats_guard: LiveStatsGuard(None),
            live_recovery: self.policy,
            info: &self.info,
            identity: &self.identity,
            chunks_per_piece: 2,
            tx: &self.tx,
            downloaded: &self.downloaded,
            uploaded: &self.uploaded,
            peers_served: &self.served,
            seed: &self.seed,
            store: &self.store,
            candidates: &mut self.candidates,
            peer_count: &self.count,
            reachability: None,
            discovery_run: &mut self.discovery,
            continuity: &mut self.continuity,
        }
    }
}

const CANDIDATE: SocketAddrV4 = SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 1, 1), 7000);

/// A dialled candidate at `max_piece`, delivered to the actor as background refill. The
/// remote end is returned so an activation can complete.
async fn refill(actor: &mut PoolActor<'_>, candidate: SocketAddrV4, max_piece: u64) -> TcpStream {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ours = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (remote, _) = listener.accept().await.unwrap();
    actor.candidates.learn(candidate, CandidateKind::Pex);
    actor.learned_pending.insert(candidate);
    let upstream = ConnectedUpstream {
        session: PeerSession::new(ours),
        addr: candidate,
        window: window(0, max_piece),
        unchoked: false,
        yourip: None,
    };
    assert!(matches!(
        actor.on_refill(PoolRefill::Learned(upstream)).await,
        WakeOutcome::Continue
    ));
    remote
}

/// Complete the pending activation.
async fn finish(actor: &mut PoolActor<'_>) {
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        actor
            .activation
            .as_mut()
            .expect("activation started")
            .write
            .as_mut(),
    )
    .await
    .expect("activation write");
    actor.finish_activation(result).await;
}

const LAGGARD: SocketAddrV4 = SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 1, 2), 7000);

#[tokio::test]
async fn a_full_pool_replaces_its_most_lagging_upstream_and_holds_the_slot_for_a_fresh_peer() {
    // Corroborated head 100, cursor 80, lag 5: lagging below 85, admitted from 90.
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84), (0, 82)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    f.candidates.learn(addr(4), CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    assert_eq!(actor.continuity.trusted_head(), 100);
    let now = Instant::now();
    actor.replace_lagging_upstream(now);
    assert_eq!(
        actor.peers.keys().copied().collect::<Vec<_>>(),
        [1, 2, 3],
        "the upstream with the oldest window end goes"
    );
    assert_eq!(actor.refresh.evictions, 1);
    assert!(actor.refresh.reserved(now));

    // The evicted upstream is not dialled again for the cooldown.
    let (_, retry_at) = actor.candidates.failure_snapshot(addr(4)).unwrap();
    assert!(retry_at >= now + LAGGING_PEER_COOLDOWN);

    // A candidate that could serve the cursor but lags is declined, and held back only
    // until the reservation ends.
    let _remote = refill(&mut actor, LAGGARD, 86).await;
    assert!(actor.activation.is_none(), "declined for the reserved slot");
    let (failures, retry_at) = actor.candidates.failure_snapshot(LAGGARD).unwrap();
    assert_eq!(failures, 0);
    assert_eq!(Some(retry_at), actor.refresh.reserved_until());
    assert_eq!(actor.candidates.explorations(LAGGARD), 0);
    assert_eq!(
        actor.admission_floor(now),
        90,
        "inbound adoption is offered the same floor"
    );

    // A fresh one takes it.
    let _fresh = refill(&mut actor, CANDIDATE, 97).await;
    assert!(actor.activation.is_some(), "a fresh peer is admitted");

    // Even refilled, the next replacement waits for the eviction interval.
    actor.activation = None;
    let (commands, _) = mpsc::channel(64);
    actor.peers.insert(
        9,
        PeerRuntime {
            addr: addr(9),
            min_piece: 0,
            max_piece: 100,
            unchoked_peer: false,
            produced_output: true,
            seen_ids: HashSet::new(),
            commands,
            worker: tokio::spawn(std::future::pending()),
        },
    );
    actor.replace_lagging_upstream(now + Duration::from_secs(5));
    assert_eq!(actor.refresh.evictions, 1, "rate-limited");
    actor.replace_lagging_upstream(now + EVICTION_INTERVAL);
    assert_eq!(actor.refresh.evictions, 2);
    assert!(!actor.peers.contains_key(&3));
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn without_a_replacement_reservation_refill_admits_any_peer_that_can_resume() {
    // Three of four slots used, no eviction made: refill behaves as before #601.
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84)]);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    assert_eq!(
        actor.admission_floor(Instant::now()),
        actor.continuity.resume_floor()
    );
    let _remote = refill(&mut actor, CANDIDATE, 86).await;
    assert!(actor.activation.is_some());
    actor.activation = None;
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn replacement_needs_tenure_output_a_fresh_cover_and_somewhere_to_go() {
    let lagging = [(0, 100), (0, 100), (0, 84), (0, 82)];
    // No candidate to take the slot.
    let mut f = Fixture::new(100, 80, &lagging);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // Within the minimum tenure.
    let mut f = Fixture::new(100, 80, &lagging);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(Duration::from_secs(1));
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // Before the first output.
    let mut f = Fixture::new(100, 80, &lagging);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    f.continuity.emitted = 0;
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // The fresh upstreams do not cover the cursor.
    let mut f = Fixture::new(100, 80, &[(90, 100), (90, 100), (0, 84), (0, 82)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // The pool has a free slot: refill handles it.
    let mut f = Fixture::new(100, 80, &lagging[..3]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 3);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn a_lagging_upstream_stays_while_only_choking_or_unproven_peers_cover_the_cursor() {
    let windows = [(0, 100), (0, 100), (0, 84), (0, 82)];
    // The fresh windows choke us: upstream 4 is our only unchoked source of the cursor.
    let mut f = Fixture::new(100, 80, &windows);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    f.choke(&[1, 2, 3]);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    assert!(actor
        .continuity
        .active_peers
        .any_unchoked_covers(actor.continuity.reasm.next_needed()));
    shutdown_peer_runtimes(&mut actor.peers).await;

    // Unchoked, but nothing delivered from them yet.
    let mut f = Fixture::new(100, 80, &windows);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    f.unproductive = vec![1, 2];
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // One working fresh cover: a choking laggard goes before an older working one.
    let mut f = Fixture::new(100, 80, &windows);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    f.choke(&[2, 3]);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.keys().copied().collect::<Vec<_>>(), [1, 2, 4]);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn a_declined_laggard_takes_the_slot_once_the_reservation_ends() {
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84), (0, 82)]);
    f.candidates.learn(LAGGARD, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    let now = Instant::now();
    actor.replace_lagging_upstream(now);
    assert_eq!(actor.peers.len(), 3);
    let _remote = refill(&mut actor, LAGGARD, 86).await;
    assert!(actor.activation.is_none(), "declined while reserved");
    let until = actor.refresh.reserved_until().unwrap();

    // The reservation ends unfilled: the laggard may be dialled again at once and is
    // admitted, and the next replacement waits twice as long.
    let after = until + Duration::from_millis(1);
    actor.replace_lagging_upstream(after);
    assert!(!actor.refresh.holding());
    assert_eq!(actor.refresh.interval(), 2 * EVICTION_INTERVAL);
    let (_, retry_at) = actor.candidates.failure_snapshot(LAGGARD).unwrap();
    assert!(retry_at <= after, "dialable when the reservation ends");
    assert_eq!(
        actor.admission_floor(after),
        actor.continuity.resume_floor()
    );
    let _remote = refill(&mut actor, LAGGARD, 86).await;
    assert!(actor.activation.is_some(), "the laggard is admitted");
    actor.activation = None;
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn a_reservation_stops_declining_after_its_budget() {
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84), (0, 82)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    let lagging = |i: usize| SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 2, i as u8), 7000);
    let mut remotes = Vec::new();
    for i in 0..MAX_DECLINES_PER_RESERVATION - 1 {
        remotes.push(refill(&mut actor, lagging(i), 86).await);
        assert!(actor.activation.is_none(), "declined {i}");
    }
    // The last one in the budget opens the slot and takes it; the others may be dialled.
    let last = lagging(MAX_DECLINES_PER_RESERVATION);
    remotes.push(refill(&mut actor, last, 86).await);
    assert!(actor
        .activation
        .as_ref()
        .is_some_and(|job| job.addr == last));
    assert!(!actor.refresh.holding());
    let now = Instant::now();
    for i in 0..MAX_DECLINES_PER_RESERVATION - 1 {
        let (_, retry_at) = actor.candidates.failure_snapshot(lagging(i)).unwrap();
        assert!(retry_at <= now, "{i} released");
    }
    actor.activation = None;
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn a_used_up_budget_still_declines_candidates_behind_the_evicted_upstream() {
    // The upstream evicted ends at 82; every candidate ends at 81, one piece further
    // behind. None of them takes the slot, however many are dialled (#606).
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84), (0, 82)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 3);
    let worse = |i: usize| SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 3, i as u8), 7000);
    let mut remotes = Vec::new();
    for i in 0..MAX_DECLINES_PER_RESERVATION + 4 {
        remotes.push(refill(&mut actor, worse(i), 81).await);
        assert!(actor.activation.is_none(), "declined {i}");
        let (failures, retry_at) = actor.candidates.failure_snapshot(worse(i)).unwrap();
        assert_eq!(failures, 0);
        assert_eq!(Some(retry_at), actor.refresh.reserved_until());
    }
    assert!(actor.refresh.holding());
    // One as fresh as the evicted upstream opens the slot and takes it.
    remotes.push(refill(&mut actor, LAGGARD, 82).await);
    assert!(actor
        .activation
        .as_ref()
        .is_some_and(|job| job.addr == LAGGARD));
    assert!(!actor.refresh.holding());
    actor.activation = None;
    shutdown_peer_runtimes(&mut actor.peers).await;

    // With nobody that fresh, the reservation's expiry opens the slot to them.
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84), (0, 82)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    for i in 0..MAX_DECLINES_PER_RESERVATION + 1 {
        remotes.push(refill(&mut actor, worse(i), 81).await);
        assert!(actor.activation.is_none(), "declined {i}");
    }
    let after = actor.refresh.reserved_until().unwrap() + Duration::from_millis(1);
    actor.replace_lagging_upstream(after);
    assert!(!actor.refresh.holding());
    for i in 0..MAX_DECLINES_PER_RESERVATION + 1 {
        let (_, retry_at) = actor.candidates.failure_snapshot(worse(i)).unwrap();
        assert!(retry_at <= after, "{i} dialable when the reservation ends");
    }
    remotes.push(refill(&mut actor, worse(0), 81).await);
    assert!(actor.activation.is_some(), "the slot is open to any peer");
    actor.activation = None;
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn a_fresh_admission_resets_the_backoff_only_once_it_unchokes_us() {
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84), (0, 82)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    // One reservation already went unfilled.
    let now = Instant::now();
    actor
        .refresh
        .record_eviction(now - Duration::from_secs(40), 82);
    actor.refresh.expire(now - Duration::from_secs(25)).unwrap();
    assert_eq!(actor.refresh.interval(), 2 * EVICTION_INTERVAL);
    actor.replace_lagging_upstream(now);
    assert_eq!(actor.peers.len(), 3);

    let _remote = refill(&mut actor, CANDIDATE, 97).await;
    let peer_id = actor.activation.as_ref().expect("fresh peer").peer_id;
    finish(&mut actor).await;
    assert!(actor.peers.contains_key(&peer_id), "admitted");
    assert!(!actor.refresh.holding(), "the slot is filled");
    assert_eq!(
        actor.refresh.interval(),
        2 * EVICTION_INTERVAL,
        "a fresh window that keeps us choked is not a successful replacement yet"
    );
    actor
        .on_message(peer_id, CANDIDATE, PeerMessage::Unchoke)
        .await;
    assert_eq!(actor.refresh.interval(), EVICTION_INTERVAL);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn a_rebuilt_pool_keeps_the_replacement_pacing() {
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84), (0, 82)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    // The consumer is gone, so the pool ends on its first turn, with the slot of a
    // replacement still reserved.
    let (tx, _) = mpsc::channel(1);
    f.tx = tx;
    f.candidates.learn(LAGGARD, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.refresh.record_eviction(Instant::now(), 82);
    let until = actor.refresh.reserved_until().unwrap();
    actor.candidates.cool_down(LAGGARD, until);
    assert_eq!(
        actor.refresh.screen(freshness(80, 100), LAGGARD, 86),
        Screening::Decline { until }
    );
    let end = tokio::time::timeout(Duration::from_secs(5), actor.run())
        .await
        .unwrap();
    assert!(matches!(end, FollowEnd::ConsumerGone));
    // The pool's end also ends the reservation, with its summary: what it declined may
    // be dialled again at once.
    let (_, retry_at) = f.candidates.failure_snapshot(LAGGARD).unwrap();
    assert!(retry_at < until, "released with the pool");
    // The open reservation ended with the pool: that counts as no fresh peer, and the
    // next pool starts from the doubled interval and the same last replacement.
    let rebuilt = UpstreamRefresh::resuming(Instant::now(), f.continuity.refresh_backoff);
    assert_eq!(rebuilt.interval(), 2 * EVICTION_INTERVAL);
    let mut rebuilt = rebuilt;
    assert!(!rebuilt.due(Instant::now(), Duration::from_secs(1)));
}

#[tokio::test]
async fn the_last_outbound_upstream_stays_when_only_an_adopted_inbound_peer_covers() {
    // Two slots: upstream 1 is fresh but an adopted inbound peer, upstream 2 lags. Alone,
    // the inbound peer would be closed on the same turn and the pool would end.
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 82)]);
    f.policy.max_active_upstreams = 2;
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    assert_eq!(actor.continuity.trusted_head(), 100);
    actor.inbound.adopted = Some((1, addr(1)));
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 2);
    assert_eq!(actor.refresh.evictions, 0);

    // With an outbound cover the laggard is replaced as usual.
    actor.inbound.adopted = None;
    actor.refresh = UpstreamRefresh::starting(Instant::now() - MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.keys().copied().collect::<Vec<_>>(), [1]);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn a_candidate_the_floor_overtook_during_activation_does_not_take_the_reserved_slot() {
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84), (0, 82)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 3);
    // At the admission floor (90) when it was dialled...
    let _remote = refill(&mut actor, CANDIDATE, 90).await;
    assert!(actor.activation.is_some());
    // ...but the cursor moved on while the handshake writes were pending: floor 92.
    actor.continuity.reasm.skip_to(82);
    finish(&mut actor).await;
    assert_eq!(actor.peers.len(), 3, "not committed into the reserved slot");
    assert!(actor.refresh.holding());
    let (failures, retry_at) = actor.candidates.failure_snapshot(CANDIDATE).unwrap();
    assert_eq!(failures, 0);
    assert_eq!(Some(retry_at), actor.refresh.reserved_until());
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn a_fresh_peer_filling_an_ordinary_vacancy_leaves_the_reserved_slot_held() {
    let mut f = Fixture::new(100, 80, &[(0, 100), (0, 100), (0, 84), (0, 82)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    // Another upstream leaves: two of four slots are used.
    drop_peer_runtime(3, &mut actor.peers, actor.continuity).unwrap();
    let _remote = refill(&mut actor, CANDIDATE, 97).await;
    finish(&mut actor).await;
    assert_eq!(actor.peers.len(), 3);
    assert!(
        actor.refresh.holding(),
        "the fresh peer took the ordinary vacancy, not the reserved slot"
    );
    // The last slot still waits for a fresh peer.
    let _laggard = refill(&mut actor, LAGGARD, 86).await;
    assert!(actor.activation.is_none());
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn one_peer_claiming_a_far_head_cannot_get_the_others_replaced() {
    // The far claim is the highest edge; the corroborated head is the second-highest, so
    // the honest upstreams at 100 are not lagging (#560).
    let mut f = Fixture::new(100, 100, &[(0, 1_000_000), (0, 100), (0, 100), (0, 99)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    assert_eq!(actor.continuity.trusted_head(), 100);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[tokio::test]
async fn two_colluding_hosts_cannot_get_upstreams_at_the_real_edge_replaced() {
    // Two hosts on different IPs deliver real pieces (they cover the cursor, unchoked and
    // productive) but advertise an edge of 1000, so they corroborate each other. The
    // highest piece anyone delivered is 100: the honest upstreams at 100 are at the real
    // edge and stay (#606).
    let mut f = Fixture::new(100, 100, &[(0, 1000), (0, 1000), (0, 100), (0, 100)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    assert_eq!(actor.continuity.trusted_head(), 1000, "corroborated");
    assert_eq!(actor.continuity.received_edge(), 100);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.len(), 4);
    assert_eq!(actor.refresh.evictions, 0);
    shutdown_peer_runtimes(&mut actor.peers).await;

    // An upstream truly behind what we received is still replaced.
    let mut f = Fixture::new(100, 92, &[(0, 1000), (0, 1000), (0, 100), (0, 94)]);
    f.candidates.learn(CANDIDATE, CandidateKind::Pex);
    let mut actor = f.actor(MIN_UPSTREAM_TENURE);
    actor.replace_lagging_upstream(Instant::now());
    assert_eq!(actor.peers.keys().copied().collect::<Vec<_>>(), [1, 2, 3]);
    shutdown_peer_runtimes(&mut actor.peers).await;
}

#[test]
#[ignore = "bounded synthetic measurement; run in release with --ignored --nocapture"]
fn upstream_refresh_measurement() {
    use std::hint::black_box;
    const ITERS: u32 = 200_000;
    let base = Instant::now();
    let now = base + MIN_UPSTREAM_TENURE;
    let check = Duration::from_secs(1);
    for peers in [4usize, 16, 256] {
        // Every other upstream lags, so the scan finds a victim and checks the cover.
        let views: Vec<_> = (0..peers)
            .map(|i| view(i as u64, if i % 2 == 0 { 100 } else { 82 }))
            .collect();
        for trial in 0..=5 {
            let mut refresh = UpstreamRefresh::starting(base);
            let start = Instant::now();
            for _ in 0..ITERS {
                black_box(refresh.lagging_victim(
                    black_box(now),
                    black_box(freshness(80, 100)),
                    black_box(&views),
                ));
            }
            let scan = start.elapsed().as_nanos() as f64 / f64::from(ITERS);
            // The per-turn cost on a full pool between scans: expire, then `due` refuses.
            let mut refresh = UpstreamRefresh::starting(base);
            refresh.due(now, Duration::from_secs(3600));
            let start = Instant::now();
            for _ in 0..ITERS {
                refresh.expire(black_box(now));
                black_box(refresh.due(black_box(now), check));
            }
            let idle = start.elapsed().as_nanos() as f64 / f64::from(ITERS);
            if trial > 0 {
                eprintln!(
                    "upstream_refresh peers={peers} trial={trial}: scan {scan:.1} ns/decision, idle {idle:.2} ns/turn"
                );
            }
        }
    }
}
