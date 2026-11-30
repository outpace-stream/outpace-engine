use super::*;
use std::sync::{Arc, Mutex};

const MS: Duration = Duration::from_millis(1);

#[derive(Clone, Copy, Debug)]
enum Script {
    Found(u32),
    NotFound(Option<Duration>),
    Unavailable,
    /// The chain must never ask this source.
    Never,
}

/// A source that answers `script` after `delay`, logging when it starts.
struct Scripted {
    id: &'static str,
    trust: Trust,
    delay: Duration,
    script: Script,
    /// What a retry yields, and after how long. `None` yields no outcome.
    retry: Option<(Duration, Option<Script>)>,
    log: Arc<Mutex<Vec<String>>>,
}

impl Scripted {
    fn new(
        id: &'static str,
        delay: Duration,
        script: Script,
        log: &Arc<Mutex<Vec<String>>>,
    ) -> Self {
        Self {
            id,
            trust: Trust::Trusted,
            delay,
            script,
            retry: None,
            log: Arc::clone(log),
        }
    }
}

impl Source for Scripted {
    type Answer = u32;
    type Error = &'static str;

    fn id(&self) -> SourceId {
        SourceId(self.id)
    }

    fn serves(&self, namespace: Namespace) -> bool {
        namespace != Namespace::Key
    }

    fn trust(&self, _namespace: Namespace) -> Trust {
        self.trust
    }

    async fn resolve(self, _name: &Name) -> Outcome<u32, &'static str> {
        self.log
            .lock()
            .unwrap()
            .push(format!("{} started", self.id));
        tokio::time::sleep(self.delay).await;
        play(self.id, self.script)
    }

    async fn retry(self, _name: &Name) -> Option<Outcome<u32, &'static str>> {
        self.log
            .lock()
            .unwrap()
            .push(format!("{} retried", self.id));
        let (delay, script) = self.retry.expect("this source has a retry script");
        tokio::time::sleep(delay).await;
        script.map(|script| play(self.id, script))
    }

    fn attested(answer: &u32) -> bool {
        // Scripted answers of 100 and above carry a trusted attestation.
        *answer >= 100
    }
}

fn play(id: &str, script: Script) -> Outcome<u32, &'static str> {
    match script {
        Script::Found(answer) => Outcome::Found(answer),
        Script::NotFound(ttl) => Outcome::NotFound {
            ttl,
            reason: "not found",
        },
        Script::Unavailable => Outcome::Unavailable("unavailable"),
        Script::Never => panic!("{id} must not be asked"),
    }
}

/// Saved copies holding at most one answer.
struct Copies {
    copy: Option<(u32, Duration)>,
    fail: bool,
    lookups: Mutex<usize>,
}

impl Copies {
    fn holding(answer: u32) -> Self {
        Self {
            copy: Some((answer, Duration::from_secs(120))),
            fail: false,
            lookups: Mutex::new(0),
        }
    }

    fn empty() -> Self {
        Self {
            copy: None,
            fail: false,
            lookups: Mutex::new(0),
        }
    }

    fn lookups(&self) -> usize {
        *self.lookups.lock().unwrap()
    }
}

impl SavedCopies for Copies {
    type Answer = u32;
    type Error = &'static str;

    fn lookup(
        &self,
        _name: &Name,
    ) -> impl Future<Output = Result<Option<Saved<u32>>, &'static str>> + Send {
        *self.lookups.lock().unwrap() += 1;
        let result = if self.fail {
            Err("store failed")
        } else {
            Ok(self.copy.map(|(answer, age)| Saved { answer, age }))
        };
        std::future::ready(result)
    }
}

fn acestream() -> Name {
    Name::AceStream([7; 20])
}

fn log() -> Arc<Mutex<Vec<String>>> {
    Arc::default()
}

fn accept_all(_: &Name, _: &u32) -> Result<(), &'static str> {
    Ok(())
}

fn found<const N: usize>(resolution: Resolution<u32, &'static str, N>) -> (u32, Provenance) {
    match resolution {
        Resolution::Found(answered) => (answered.answer, answered.provenance),
        Resolution::Failed(failed) => panic!("expected an answer, got {failed:?}"),
    }
}

fn failed<const N: usize>(resolution: Resolution<u32, &'static str, N>) -> Failed<&'static str, N> {
    match resolution {
        Resolution::Failed(failed) => failed,
        Resolution::Found(answered) => panic!("expected a failure, got {answered:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn the_first_acceptable_answer_wins_and_staggered_sources_start_late() {
    let log = log();
    let name = acestream();
    let began = Instant::now();
    let chain = Chain::new(
        &name,
        [
            Some(Entry::new(
                Scripted::new("slow", 500 * MS, Script::Found(1), &log),
                Start::Now,
            )),
            Some(Entry::new(
                Scripted::new("staggered", 50 * MS, Script::Found(2), &log),
                Start::After(100 * MS),
            )),
        ],
    );
    let (answer, provenance) = found(chain.resolve(accept_all).await);
    assert_eq!(answer, 2);
    assert_eq!(
        provenance,
        Provenance::fresh(SourceId("staggered"), Namespace::AceStream)
    );
    assert_eq!(
        began.elapsed(),
        150 * MS,
        "started at its stagger, not after the slow source"
    );
    assert_eq!(*log.lock().unwrap(), ["slow started", "staggered started"]);
}

#[tokio::test(start_paused = true)]
async fn a_staggered_source_is_not_started_when_an_earlier_one_answers_first() {
    let log = log();
    let name = acestream();
    let chain = Chain::new(
        &name,
        [
            Some(Entry::new(
                Scripted::new("fast", 10 * MS, Script::Found(1), &log),
                Start::Now,
            )),
            Some(Entry::new(
                Scripted::new("late", Duration::ZERO, Script::Never, &log),
                Start::After(100 * MS),
            )),
        ],
    );
    assert_eq!(found(chain.resolve(accept_all).await).0, 1);
    assert_eq!(*log.lock().unwrap(), ["fast started"]);
}

#[tokio::test(start_paused = true)]
async fn a_staggered_source_starts_early_once_everything_before_it_failed() {
    let log = log();
    let name = acestream();
    let began = Instant::now();
    let chain = Chain::new(
        &name,
        [
            Some(Entry::new(
                Scripted::new("down", 10 * MS, Script::Unavailable, &log),
                Start::Now,
            )),
            Some(Entry::new(
                Scripted::new("next", 10 * MS, Script::Found(2), &log),
                Start::After(Duration::from_secs(5)),
            )),
        ],
    );
    assert_eq!(found(chain.resolve(accept_all).await).0, 2);
    assert_eq!(began.elapsed(), 20 * MS);
}

#[tokio::test(start_paused = true)]
async fn vouched_names_ignore_untrusted_sources_but_self_checking_names_do_not() {
    let log = log();
    let mut untrusted = Scripted::new("relay", Duration::ZERO, Script::Found(1), &log);
    untrusted.trust = Trust::Untrusted;
    let name = acestream();
    let failure = failed(
        Chain::new(&name, [Some(Entry::new(untrusted, Start::Now))])
            .resolve(accept_all)
            .await,
    );
    assert!(matches!(failure.ended, [Ended::NotApplicable]));
    assert_eq!(
        failure.combined(),
        Combined::Unavailable,
        "no applicable source"
    );

    let mut untrusted = Scripted::new("relay", Duration::ZERO, Script::Found(1), &log);
    untrusted.trust = Trust::Untrusted;
    let btih = Name::Btih([7; 20]);
    let chain = Chain::new(&btih, [Some(Entry::new(untrusted, Start::Now))]);
    let (answer, provenance) = found(chain.resolve(accept_all).await);
    assert_eq!(answer, 1);
    assert_eq!(provenance.namespace, Namespace::Btih);
}

#[tokio::test(start_paused = true)]
async fn an_answer_that_fails_its_check_is_ignored() {
    let log = log();
    let name = Name::Btih([7; 20]);
    let chain = Chain::new(
        &name,
        [
            Some(Entry::new(
                Scripted::new("liar", Duration::ZERO, Script::Found(13), &log),
                Start::Now,
            )),
            Some(Entry::new(
                Scripted::new("honest", 10 * MS, Script::Found(7), &log),
                Start::Now,
            )),
        ],
    );
    let check = |_: &Name, answer: &u32| {
        if *answer == 7 {
            Ok(())
        } else {
            Err("mismatch")
        }
    };
    assert_eq!(found(chain.resolve(check).await).0, 7);

    let chain = Chain::new(
        &name,
        [Some(Entry::new(
            Scripted::new("liar", Duration::ZERO, Script::Found(13), &log),
            Start::Now,
        ))],
    );
    let failure = failed(chain.resolve(check).await);
    assert!(matches!(failure.ended, [Ended::Rejected("mismatch")]));
}

#[tokio::test(start_paused = true)]
async fn a_fallback_starts_only_after_every_earlier_source_failed() {
    let log = log();
    let name = acestream();
    let chain = Chain::new(
        &name,
        [
            Some(Entry::new(
                Scripted::new("catalog", 30 * MS, Script::NotFound(None), &log),
                Start::Now,
            )),
            Some(Entry::new(
                Scripted::new("peer", 10 * MS, Script::Found(2), &log),
                Start::OnFailure,
            )),
        ],
    );
    let (answer, provenance) = found(chain.resolve(accept_all).await);
    assert_eq!((answer, provenance.source), (2, SourceId("peer")));

    let chain = Chain::new(
        &name,
        [
            Some(Entry::new(
                Scripted::new("catalog", Duration::ZERO, Script::Found(1), &log),
                Start::Now,
            )),
            Some(Entry::new(
                Scripted::new("peer", Duration::ZERO, Script::Never, &log),
                Start::OnFailure,
            )),
        ],
    );
    assert_eq!(found(chain.resolve(accept_all).await).0, 1);
}

#[tokio::test(start_paused = true)]
async fn saved_copies_answer_after_unavailability_only_and_before_fallbacks() {
    let log = log();
    let name = acestream();
    let copies = Copies::holding(9);
    let chain = Chain::new(
        &name,
        [
            Some(Entry::new(
                Scripted::new("catalog", Duration::ZERO, Script::Unavailable, &log),
                Start::Now,
            )),
            Some(Entry::new(
                Scripted::new("peer", Duration::ZERO, Script::Never, &log),
                Start::OnFailure,
            )),
        ],
    )
    .with_saved(Stale {
        entry: 0,
        copies: &copies,
        down: None,
    });
    let (answer, provenance) = found(chain.resolve(accept_all).await);
    assert_eq!(answer, 9);
    assert_eq!(provenance.source, SourceId("catalog"));
    assert_eq!(
        provenance.freshness,
        Freshness::Saved {
            age: Duration::from_secs(120)
        }
    );
    assert!(
        !provenance.is_fresh_from(SourceId("catalog")),
        "a saved copy is never re-stored"
    );

    // A definitive not-found never falls back to the copy.
    let copies = Copies::holding(9);
    let chain = Chain::new(
        &name,
        [
            Some(Entry::new(
                Scripted::new("catalog", Duration::ZERO, Script::NotFound(None), &log),
                Start::Now,
            )),
            Some(Entry::new(
                Scripted::new("peer", Duration::ZERO, Script::Unavailable, &log),
                Start::OnFailure,
            )),
        ],
    )
    .with_saved(Stale {
        entry: 0,
        copies: &copies,
        down: None,
    });
    let failure = failed(chain.resolve(accept_all).await);
    assert_eq!(copies.lookups(), 0);
    assert!(matches!(
        failure.ended,
        [
            Ended::NotFound { .. },
            Ended::Unavailable(Some("unavailable"))
        ]
    ));
}

#[tokio::test(start_paused = true)]
async fn a_failing_saved_copy_store_ends_the_lookup() {
    let log = log();
    let name = acestream();
    let mut copies = Copies::holding(9);
    copies.fail = true;
    let chain = Chain::new(
        &name,
        [
            Some(Entry::new(
                Scripted::new("catalog", Duration::ZERO, Script::Unavailable, &log),
                Start::Now,
            )),
            Some(Entry::new(
                Scripted::new("peer", Duration::ZERO, Script::Never, &log),
                Start::OnFailure,
            )),
        ],
    )
    .with_saved(Stale {
        entry: 0,
        copies: &copies,
        down: None,
    });
    let failure = failed(chain.resolve(accept_all).await);
    assert_eq!(failure.saved_error, Some("store failed"));
}

#[tokio::test(start_paused = true)]
async fn a_source_remembered_down_is_skipped_for_names_with_a_saved_copy() {
    let log = log();
    let name = acestream();
    let down = DownMemory::default();
    down.note(down.epoch());
    let copies = Copies::holding(9);
    let chain = Chain::new(
        &name,
        [Some(Entry::new(
            Scripted::new("catalog", Duration::ZERO, Script::Never, &log),
            Start::Now,
        ))],
    )
    .with_saved(Stale {
        entry: 0,
        copies: &copies,
        down: Some(&down),
    });
    let (answer, provenance) = found(chain.resolve(accept_all).await);
    assert_eq!(answer, 9);
    assert!(matches!(provenance.freshness, Freshness::Saved { .. }));
    assert_eq!(
        copies.lookups(),
        1,
        "the held copy is served without a second read"
    );

    // A name with nothing saved still asks the source in the foreground.
    let empty = Copies::empty();
    let chain = Chain::new(
        &name,
        [Some(Entry::new(
            Scripted::new("catalog", Duration::ZERO, Script::Found(4), &log),
            Start::Now,
        ))],
    )
    .with_saved(Stale {
        entry: 0,
        copies: &empty,
        down: Some(&down),
    });
    assert_eq!(found(chain.resolve(accept_all).await).0, 4);
}

#[tokio::test(start_paused = true)]
async fn a_due_retry_serves_fresh_answers_within_its_budget_and_saved_copies_otherwise() {
    let name = acestream();
    let down = DownMemory::default();
    down.note(down.epoch());
    down.age_for_test(down.backoff_for_test().unwrap());
    let copies = Copies::holding(9);
    let log = log();
    let mut source = Scripted::new("catalog", Duration::ZERO, Script::Never, &log);
    source.retry = Some((200 * MS, Some(Script::Found(5))));
    let chain = Chain::new(&name, [Some(Entry::new(source, Start::Now))]).with_saved(Stale {
        entry: 0,
        copies: &copies,
        down: Some(&down),
    });
    let (answer, provenance) = found(chain.resolve(accept_all).await);
    assert_eq!((answer, provenance.freshness), (5, Freshness::Fresh));

    // The next window's retry finds the source still down: the saved copy, after the budget.
    down.note(down.epoch());
    down.age_for_test(down.backoff_for_test().unwrap());
    let mut source = Scripted::new("catalog", Duration::ZERO, Script::Never, &log);
    source.retry = Some((Duration::from_secs(10), Some(Script::Found(5))));
    let began = Instant::now();
    let chain = Chain::new(&name, [Some(Entry::new(source, Start::Now))]).with_saved(Stale {
        entry: 0,
        copies: &copies,
        down: Some(&down),
    });
    let (answer, _) = found(chain.resolve(accept_all).await);
    assert_eq!(answer, 9);
    assert_eq!(began.elapsed(), RETRY_BUDGET);
    assert_eq!(*log.lock().unwrap(), ["catalog retried", "catalog retried"]);
}

#[tokio::test(start_paused = true)]
async fn a_retry_that_gets_a_definitive_answer_never_serves_the_saved_copy() {
    let name = acestream();
    let copies = Copies::holding(9);
    let log = log();
    for (script, ended_as) in [
        (Script::NotFound(None), "not found"),
        (Script::Unavailable, "unavailable"),
    ] {
        let down = DownMemory::default();
        down.note(down.epoch());
        down.age_for_test(down.backoff_for_test().unwrap());
        let mut source = Scripted::new("catalog", Duration::ZERO, Script::Never, &log);
        source.retry = Some((10 * MS, Some(script)));
        let chain = Chain::new(&name, [Some(Entry::new(source, Start::Now))]).with_saved(Stale {
            entry: 0,
            copies: &copies,
            down: Some(&down),
        });
        let resolution = chain.resolve(accept_all).await;
        match ended_as {
            // A definitive refusal ends the entry like a foreground one.
            "not found" => assert!(matches!(failed(resolution).ended, [Ended::NotFound { .. }])),
            // Only an outage lets the held copy answer.
            _ => assert_eq!(found(resolution).0, 9),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_trusted_attestation_makes_an_untrusted_source_apply() {
    let log = log();
    let name = acestream();
    let mut relay = Scripted::new("relay", Duration::ZERO, Script::Found(100), &log);
    relay.trust = Trust::Untrusted;
    let (answer, provenance) = found(
        Chain::new(&name, [Some(Entry::new(relay, Start::Now))])
            .resolve(accept_all)
            .await,
    );
    assert_eq!((answer, provenance.source), (100, SourceId("relay")));
    // An unattested answer from it is still ignored, not reported.
    let mut relay = Scripted::new("relay", Duration::ZERO, Script::Found(1), &log);
    relay.trust = Trust::Untrusted;
    let failure = failed(
        Chain::new(&name, [Some(Entry::new(relay, Start::Now))])
            .resolve(accept_all)
            .await,
    );
    assert!(matches!(failure.ended, [Ended::NotApplicable]));
}

#[tokio::test(start_paused = true)]
async fn absent_and_unserved_sources_are_skipped() {
    let log = log();
    let name = Name::Key {
        key: [1; 32],
        label: None,
    };
    let chain: Chain<'_, Scripted, _, 2> = Chain::new(
        &name,
        [
            None,
            Some(Entry::new(
                Scripted::new("catalog", Duration::ZERO, Script::Never, &log),
                Start::Now,
            )),
        ],
    );
    let failure = failed(chain.resolve(accept_all).await);
    assert!(matches!(failure.ended, [Ended::Absent, Ended::Absent]));
    assert!(!failure.ended[1].ran());
}

#[test]
fn combined_outcomes_follow_the_spec() {
    let not_found = |ttl| Ended::NotFound { ttl, reason: "nf" };
    let both = Failed {
        ended: [
            not_found(Some(Duration::from_secs(60))),
            not_found(Some(Duration::from_secs(30))),
        ],
        saved_error: None,
    };
    assert_eq!(
        both.combined(),
        Combined::NotFound {
            ttl: Some(Duration::from_secs(30))
        }
    );
    let mixed = Failed {
        ended: [not_found(None), Ended::Unavailable(Some("down"))],
        saved_error: None,
    };
    assert_eq!(mixed.combined(), Combined::Unavailable);
    let untrusted_ignored = Failed {
        ended: [not_found(None), Ended::NotApplicable],
        saved_error: None,
    };
    assert_eq!(
        untrusted_ignored.combined(),
        Combined::NotFound { ttl: None }
    );
}

#[tokio::test(start_paused = true)]
async fn untrusted_sources_do_not_count_toward_a_vouched_outcome() {
    let log = log();
    let name = acestream();
    let mut relay = Scripted::new("relay", Duration::ZERO, Script::Unavailable, &log);
    relay.trust = Trust::Untrusted;
    let chain = Chain::new(
        &name,
        [
            Some(Entry::new(
                Scripted::new(
                    "catalog",
                    Duration::ZERO,
                    Script::NotFound(Some(60 * MS)),
                    &log,
                ),
                Start::Now,
            )),
            Some(Entry::new(relay, Start::Now)),
        ],
    );
    let failure = failed(chain.resolve(accept_all).await);
    assert!(matches!(
        failure.ended,
        [Ended::NotFound { .. }, Ended::NotApplicable]
    ));
    assert_eq!(
        failure.combined(),
        Combined::NotFound { ttl: Some(60 * MS) },
        "an untrusted source's unavailability does not make a vouched name unavailable"
    );

    // For a self-checking name the same source applies, and its unavailability counts.
    let mut relay = Scripted::new("relay", Duration::ZERO, Script::Unavailable, &log);
    relay.trust = Trust::Untrusted;
    let btih = Name::Btih([7; 20]);
    let chain = Chain::new(
        &btih,
        [
            Some(Entry::new(
                Scripted::new("catalog", Duration::ZERO, Script::NotFound(None), &log),
                Start::Now,
            )),
            Some(Entry::new(relay, Start::Now)),
        ],
    );
    assert_eq!(
        failed(chain.resolve(accept_all).await).combined(),
        Combined::Unavailable
    );
}

#[tokio::test(start_paused = true)]
async fn a_held_copy_waits_for_other_sources_only_for_its_hold() {
    let name = acestream();
    let copies = Copies::holding(9);
    let slow = Duration::from_secs(8);
    for (resolver_delay, late_delay, retry_due, expect, elapsed) in [
        // Other sources slower than the hold: the copy answers at the hold and cancels them.
        (slow, slow, false, (9, false), SAVED_COPY_HOLD),
        // Also after a retry of the down source that does not answer within its budget.
        (slow, slow, true, (9, false), SAVED_COPY_HOLD),
        // A fresh answer inside the hold wins over the copy.
        (500 * MS, slow, false, (5, true), 500 * MS),
        // A later source is asked at once too, so a hung earlier one cannot cost it its turn.
        (slow, 100 * MS, false, (6, true), 100 * MS),
    ] {
        let log = log();
        let down = DownMemory::default();
        down.note(down.epoch());
        if retry_due {
            down.age_for_test(down.backoff_for_test().unwrap());
        }
        let mut catalog = Scripted::new("catalog", Duration::ZERO, Script::Never, &log);
        catalog.retry = Some((Duration::from_secs(10), Some(Script::Found(1))));
        let chain = Chain::new(
            &name,
            [
                Some(Entry::new(catalog, Start::Now)),
                Some(Entry::new(
                    Scripted::new("resolver", resolver_delay, Script::Found(5), &log),
                    Start::After(Duration::from_secs(1)),
                )),
                Some(Entry::new(
                    Scripted::new("late", late_delay, Script::Found(6), &log),
                    Start::After(Duration::from_secs(4)),
                )),
            ],
        )
        .with_saved(Stale {
            entry: 0,
            copies: &copies,
            down: Some(&down),
        });
        let began = Instant::now();
        let (answer, provenance) = found(chain.resolve(accept_all).await);
        assert_eq!(
            (answer, provenance.freshness == Freshness::Fresh),
            expect,
            "resolver after {resolver_delay:?}, retry due {retry_due}"
        );
        assert_eq!(began.elapsed(), elapsed);
        assert!(
            log.lock()
                .unwrap()
                .iter()
                .any(|line| line == "late started"),
            "every staggered source is asked while the copy is held"
        );
    }
}
