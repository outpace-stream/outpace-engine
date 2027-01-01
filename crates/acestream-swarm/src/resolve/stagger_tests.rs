use super::catalog::{
    catalog_host_attempts, catalog_lookup_error, CatalogHostFailure, CatalogTiming,
    CATALOG_HOST_STAGGER, CATALOG_HOST_TIMEOUT, CATALOG_LOOKUP_DEADLINE,
};
use super::failure_cause_tests::local;
use super::*;
use crate::catalog_hosts::CatalogEndpoint;
use std::cell::RefCell;
use std::time::Duration;
use tokio::time::Instant;

const MS: Duration = Duration::from_millis(1);

#[derive(Clone, Copy)]
enum Fake {
    /// Never answers, like a host whose packets are dropped.
    Silent,
    /// A signed transport after this many milliseconds.
    Valid(u64),
    /// A refused or reset connection after this many milliseconds.
    Unavailable(u64),
    /// A reply that fails validation after this many milliseconds.
    Rejected(u64),
}

async fn fake(behaviour: Fake) -> Result<Vec<u8>, CatalogHostFailure> {
    let after = |ms| tokio::time::sleep(Duration::from_millis(ms));
    match behaviour {
        Fake::Silent => std::future::pending().await,
        Fake::Valid(ms) => {
            after(ms).await;
            Ok(b"abc".to_vec())
        }
        Fake::Unavailable(ms) => {
            after(ms).await;
            Err(CatalogHostFailure::Unavailable(
                ResolveError::CatalogNetwork("catalog connect failed"),
            ))
        }
        Fake::Rejected(ms) => {
            after(ms).await;
            Err(CatalogHostFailure::Rejected(ResolveError::Catalog(
                "bad catalog xml",
            )))
        }
    }
}

struct Run {
    result: Result<Vec<u8>, Vec<CatalogHostFailure>>,
    elapsed: Duration,
    /// When each asked host started, in the order asked.
    starts: Vec<Duration>,
}

async fn lookup(behaviour: &[Fake], timing: CatalogTiming) -> Run {
    let hosts: Vec<_> = (1..=behaviour.len() as u16).map(local).collect();
    let begin = Instant::now();
    let starts = RefCell::new(Vec::new());
    let result = catalog_host_attempts(&hosts, timing, |endpoint| {
        let CatalogEndpoint::Ip(address) = endpoint else {
            unreachable!()
        };
        starts.borrow_mut().push(begin.elapsed());
        fake(behaviour[usize::from(address.port()) - 1])
    })
    .await;
    Run {
        result,
        elapsed: begin.elapsed(),
        starts: starts.into_inner(),
    }
}

fn failed(run: Run) -> Vec<CatalogHostFailure> {
    run.result.expect_err("every host failed")
}

#[tokio::test(start_paused = true)]
async fn a_blocked_host_delays_a_working_later_host_by_at_most_the_stagger() {
    let run = lookup(&[Fake::Silent, Fake::Valid(30)], CatalogTiming::PRODUCTION).await;
    assert_eq!(run.result.unwrap(), b"abc");
    assert_eq!(run.elapsed, CATALOG_HOST_STAGGER + 30 * MS);

    // An operator host listed after four blocked hosts is reached, well inside the
    // deadline that used to skip it.
    let blocked = [Fake::Silent; 4];
    let run = lookup(
        &[&blocked[..], &[Fake::Valid(30)]].concat(),
        CatalogTiming::PRODUCTION,
    )
    .await;
    assert_eq!(run.result.unwrap(), b"abc");
    assert_eq!(run.elapsed, 4 * CATALOG_HOST_STAGGER + 30 * MS);
    let expected: Vec<_> = (0..5).map(|i| i * CATALOG_HOST_STAGGER).collect();
    assert_eq!(run.starts, expected);
}

#[tokio::test(start_paused = true)]
async fn a_failed_host_starts_the_next_without_waiting_for_the_stagger() {
    let run = lookup(
        &[Fake::Unavailable(5), Fake::Unavailable(5), Fake::Valid(30)],
        CatalogTiming::PRODUCTION,
    )
    .await;
    assert_eq!(run.result.unwrap(), b"abc");
    assert_eq!(run.starts, [Duration::ZERO, 5 * MS, 10 * MS]);
    assert_eq!(run.elapsed, 40 * MS);
}

#[tokio::test(start_paused = true)]
async fn the_first_valid_reply_wins_and_earlier_attempts_keep_running() {
    // The first host is slow but not dead: the hedge answers first, and the first host's
    // reply is not waited for.
    let run = lookup(
        &[Fake::Valid(2000), Fake::Valid(100)],
        CatalogTiming::PRODUCTION,
    )
    .await;
    assert_eq!(run.result.unwrap(), b"abc");
    assert_eq!(run.elapsed, CATALOG_HOST_STAGGER + 100 * MS);
    // An earlier attempt that is still running answers after a later host fails.
    let run = lookup(
        &[Fake::Valid(1000), Fake::Unavailable(10)],
        CatalogTiming::PRODUCTION,
    )
    .await;
    assert_eq!(run.result.unwrap(), b"abc");
    assert_eq!(run.elapsed, 1000 * MS);
}

#[tokio::test(start_paused = true)]
async fn silent_hosts_all_start_and_time_out_without_the_deadline() {
    let run = lookup(&[Fake::Silent; 8], CatalogTiming::PRODUCTION).await;
    // Six hosts start on the stagger; the first two timeouts (4 and 4.75 s) start the
    // last two at once, and the last of them times out at 8.75 s.
    let expected = [0, 1, 2, 3, 4, 5].map(|i| i * CATALOG_HOST_STAGGER);
    assert_eq!(run.starts[..6], expected);
    assert_eq!(
        run.starts[6..],
        [
            CATALOG_HOST_TIMEOUT,
            CATALOG_HOST_TIMEOUT + CATALOG_HOST_STAGGER
        ]
    );
    assert_eq!(run.elapsed, 8750 * MS);
    assert!(run.elapsed < CATALOG_LOOKUP_DEADLINE);
    let failures = failed(run);
    assert_eq!(failures.len(), 8, "every host is asked once");
    let error = catalog_lookup_error(failures);
    assert_eq!(format!("{error:?}"), "Catalog(\"catalog timeout\")");
    assert!(error.is_catalog_outage());
}

#[tokio::test(start_paused = true)]
async fn the_deadline_bounds_a_lookup_and_counts_hosts_in_flight() {
    let timing = CatalogTiming {
        host: Duration::from_secs(10),
        stagger: CATALOG_HOST_STAGGER,
        overall: Duration::from_secs(2),
    };
    let run = lookup(&[Fake::Silent; 8], timing).await;
    assert_eq!(run.elapsed, timing.overall);
    // Three hosts started before the deadline (0, 0.75 and 1.5 s): all three are reported
    // as timed out, and the other five as never asked.
    assert_eq!(run.starts.len(), 3);
    let failures = failed(run);
    assert_eq!(failures.len(), 3);
    assert_eq!(
        format!("{:?}", catalog_lookup_error(failures)),
        "Catalog(\"catalog timeout\")"
    );

    // A host that would answer after the deadline does not extend it.
    let run = lookup(&[Fake::Silent, Fake::Valid(5000)], timing).await;
    assert_eq!(run.elapsed, timing.overall);
    assert_eq!(failed(run).len(), 2);
}

#[tokio::test(start_paused = true)]
async fn staggering_keeps_the_failure_classification() {
    // #526: a rejected reply wins over network failures and unusable replies, whatever
    // order the attempts end in.
    let status = || Fake::Unavailable(1);
    for hosts in [
        vec![Fake::Silent, Fake::Rejected(10), status()],
        vec![Fake::Rejected(3000), Fake::Silent, status()],
        vec![status(), Fake::Silent, Fake::Rejected(10)],
    ] {
        let error = catalog_lookup_error(failed(lookup(&hosts, CatalogTiming::PRODUCTION).await));
        assert_eq!(format!("{error:?}"), "Catalog(\"bad catalog xml\")");
        assert_eq!(error.failure_kind(), ResolveFailureKind::RejectedMetadata);
        assert!(!error.is_catalog_outage());
    }
    // #575: a rejection is about one host's reply; a later valid reply still wins.
    let run = lookup(
        &[Fake::Rejected(10), Fake::Silent, Fake::Valid(100)],
        CatalogTiming::PRODUCTION,
    )
    .await;
    assert_eq!(run.result.unwrap(), b"abc");
    assert_eq!(
        run.starts,
        [Duration::ZERO, 10 * MS, 10 * MS + CATALOG_HOST_STAGGER]
    );
}
