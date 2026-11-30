//! The chain policy (spec §7.2, §7.3): how several sources resolve one name together.
//!
//! - Sources start in their configured order, at once, after a stagger delay, or only as a
//!   fallback once everything before them failed ([`Start`]). Started sources run
//!   concurrently.
//! - The first **acceptable** answer wins and cancels the rest: it passes the caller's check
//!   for the namespace, and for a vouched namespace (`acestream:`) it comes from a source
//!   trusted for it or carries an attestation by a trusted key ([`Source::attested`]). An
//!   unacceptable answer is ignored, not fatal.
//! - A source remembered as down ([`DownMemory`]) is skipped when a saved copy can answer
//!   instead, and retried at most once per backoff window within [`RETRY_BUDGET`].
//! - Saved copies answer only after errors: once their source was unavailable (an outage or a
//!   retry that timed out), never after a definitive not-found or refusal, and before any
//!   fallback source starts. They belong to one entry: another entry's not-found does not
//!   withhold them, because it speaks only for that source. A copy read because its source is
//!   remembered down waits at most [`SAVED_COPY_HOLD`] for a fresh answer from the other
//!   sources, then answers and cancels them.
//! - Every answer carries its [`Provenance`]. A saved copy keeps the provenance of the source
//!   that delivered it, marked [`Freshness::Saved`]; callers store an answer only in stores of
//!   the same or lower trust, never a more trusted one ([`Provenance::is_fresh_from`]).
//!
//! The driver runs inside the caller's task: it spawns nothing, and starting a lookup costs
//! one small allocation per source started.

use crate::down::{DownMemory, Remembered, RETRY_BUDGET};
use crate::name::{Name, Namespace, TrustClass};
use crate::source::{Entry, Outcome, Source, SourceId, Start, Trust};
use futures_util::future::Either;
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::future::Future;
use std::marker::PhantomData;
use std::task::Poll;
use std::time::Duration;
use tokio::time::Instant;

/// How long a saved copy, read because its source is remembered down, waits for another
/// source's fresh answer before it answers. Longer than [`RETRY_BUDGET`], so the source's own
/// retry always finishes first; without it, slow or unreachable other sources would hold the
/// copy back for their whole deadlines.
pub const SAVED_COPY_HOLD: Duration = Duration::from_secs(2);

/// Whether an answer is fresh from its source or a saved copy of an earlier answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Freshness {
    Fresh,
    /// Served after the source failed; `age` is how long ago the source gave it.
    Saved {
        age: Duration,
    },
}

/// Where an answer came from (spec §7.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Provenance {
    /// The source that delivered the answer.
    pub source: SourceId,
    /// The namespace of the name it answered.
    pub namespace: Namespace,
    pub freshness: Freshness,
}

impl Provenance {
    pub fn fresh(source: SourceId, namespace: Namespace) -> Self {
        Self {
            source,
            namespace,
            freshness: Freshness::Fresh,
        }
    }

    /// Whether this answer may enter a store that holds only fresh answers from `source`.
    /// A saved copy is never re-stored, and an answer from another source never enters it,
    /// whatever it claims: provenance is never promoted.
    pub fn is_fresh_from(&self, source: SourceId) -> bool {
        self.source == source && self.freshness == Freshness::Fresh
    }
}

/// An accepted answer and its provenance.
#[derive(Debug)]
pub struct Answered<A> {
    pub answer: A,
    pub provenance: Provenance,
}

/// A saved copy of an earlier answer.
#[derive(Debug)]
pub struct Saved<A> {
    pub answer: A,
    /// How long ago the source gave the answer.
    pub age: Duration,
}

/// A store of saved answers from one source, used only after that source fails.
pub trait SavedCopies {
    type Answer: Send;
    type Error: Send;

    /// The saved copy for `name`, if any. An error ends the lookup: the store holds a copy it
    /// cannot serve.
    fn lookup(
        &self,
        name: &Name,
    ) -> impl Future<Output = Result<Option<Saved<Self::Answer>>, Self::Error>> + Send;
}

/// A chain without saved copies.
pub struct NoSavedCopies<A, E>(PhantomData<fn() -> (A, E)>);

impl<A: Send, E: Send> SavedCopies for NoSavedCopies<A, E> {
    type Answer = A;
    type Error = E;

    fn lookup(&self, _name: &Name) -> impl Future<Output = Result<Option<Saved<A>>, E>> + Send {
        std::future::ready(Ok(None))
    }
}

/// The saved copies and down-memory of one entry of the chain.
pub struct Stale<'a, C> {
    /// The index of the entry whose answers `copies` holds.
    pub entry: usize,
    pub copies: &'a C,
    /// The process-wide memory of that source being down, if it keeps one.
    pub down: Option<&'a DownMemory>,
}

/// How one entry of a failed lookup ended.
#[derive(Debug)]
pub enum Ended<E> {
    /// No source in this slot, or it does not serve the namespace.
    Absent,
    /// Never started: a fallback still waiting when the lookup had nothing else left to run.
    NotStarted,
    /// The source is not trusted for this vouched namespace, so it does not apply (spec
    /// §7.2): a found answer from it is ignored, and its not-found or unavailable answer does
    /// not count toward the combined outcome.
    NotApplicable,
    /// It found an answer that failed the check.
    Rejected(E),
    NotFound {
        ttl: Option<Duration>,
        reason: E,
    },
    /// Unavailable. `None`: remembered as down and not asked, or a retry that did not answer
    /// within its budget.
    Unavailable(Option<E>),
}

impl<E> Ended<E> {
    /// Whether the entry took part in the lookup.
    pub fn ran(&self) -> bool {
        !matches!(self, Self::Absent | Self::NotStarted)
    }
}

/// The combined outcome of a failed lookup (spec §7.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Combined {
    /// Every applicable source gave a definitive not-found. `ttl` is the smallest given.
    NotFound {
        ttl: Option<Duration>,
    },
    Unavailable,
}

/// A lookup that found no acceptable answer.
#[derive(Debug)]
pub struct Failed<E, const N: usize> {
    /// How each entry ended, in the chain's order.
    pub ended: [Ended<E>; N],
    /// The saved-copy store failed; see [`SavedCopies::lookup`].
    pub saved_error: Option<E>,
}

impl<E, const N: usize> Failed<E, N> {
    pub fn combined(&self) -> Combined {
        let mut ttl: Option<Duration> = None;
        let mut applicable = false;
        for ended in &self.ended {
            match ended {
                Ended::Absent | Ended::NotApplicable => {}
                Ended::NotFound { ttl: given, .. } => {
                    applicable = true;
                    ttl = match (ttl, *given) {
                        (Some(a), Some(b)) => Some(a.min(b)),
                        (a, b) => a.or(b),
                    };
                }
                Ended::NotStarted | Ended::Rejected(_) | Ended::Unavailable(_) => {
                    return Combined::Unavailable
                }
            }
        }
        if applicable && self.saved_error.is_none() {
            Combined::NotFound { ttl }
        } else {
            Combined::Unavailable
        }
    }
}

/// The result of a lookup.
#[derive(Debug)]
pub enum Resolution<A, E, const N: usize> {
    Found(Answered<A>),
    Failed(Failed<E, N>),
}

/// One lookup of one name through up to `N` sources of type `S`. Callers that combine
/// different kinds of source use an enum implementing [`Source`], so the driver stays
/// statically dispatched.
pub struct Chain<'a, S, C, const N: usize> {
    name: &'a Name,
    entries: [Option<Entry<S>>; N],
    stale: Option<Stale<'a, C>>,
}

impl<'a, S: Source, const N: usize> Chain<'a, S, NoSavedCopies<S::Answer, S::Error>, N> {
    /// A lookup of `name` through `entries`, in order. `None` slots are absent sources.
    pub fn new(name: &'a Name, entries: [Option<Entry<S>>; N]) -> Self {
        Self {
            name,
            entries,
            stale: None,
        }
    }
}

/// What a started entry produced.
enum Done<A, E> {
    Answer(Outcome<A, E>),
    /// `None`: the retry gave no outcome within its budget.
    Retried(Option<Outcome<A, E>>),
}

impl<'a, S, C, const N: usize> Chain<'a, S, C, N>
where
    S: Source,
    C: SavedCopies<Answer = S::Answer, Error = S::Error>,
{
    /// Give one entry saved copies and a down-memory.
    pub fn with_saved<D>(self, stale: Stale<'a, D>) -> Chain<'a, S, D, N> {
        Chain {
            name: self.name,
            entries: self.entries,
            stale: Some(stale),
        }
    }

    /// Run the lookup. `check` is the namespace's verification of one answer; an answer it
    /// rejects is ignored and the lookup goes on.
    pub async fn resolve(
        self,
        check: impl Fn(&Name, &S::Answer) -> Result<(), S::Error>,
    ) -> Resolution<S::Answer, S::Error, N> {
        let Self {
            name,
            entries,
            stale,
        } = self;
        let namespace = name.namespace();
        let vouched = namespace.trust_class() == TrustClass::Vouched;
        let mut ended: [Ended<S::Error>; N] = std::array::from_fn(|_| Ended::Absent);
        let mut labels: [Option<(SourceId, Trust)>; N] = [None; N];
        let mut waiting: [Option<(S, Start)>; N] = std::array::from_fn(|_| None);
        for (index, entry) in entries.into_iter().enumerate() {
            let Some(Entry { source, start }) = entry else {
                continue;
            };
            if source.serves(namespace) {
                labels[index] = Some((source.id(), source.trust(namespace)));
                waiting[index] = Some((source, start));
                ended[index] = Ended::NotStarted;
            }
        }
        // Whether an entry's answers can count for this name at all.
        let applies = |index: usize| {
            let (_, trust) = labels[index].expect("a started entry has a label");
            !vouched || trust >= Trust::Trusted
        };
        let accept = |index: usize, answer: &S::Answer| -> Result<(), Ended<S::Error>> {
            // A source not trusted for a vouched name still applies to an answer that a
            // trusted attester vouches for (spec §7.2).
            if !applies(index) && !S::attested(answer) {
                return Err(Ended::NotApplicable);
            }
            check(name, answer).map_err(Ended::Rejected)
        };
        let provenance = |index: usize, freshness| Provenance {
            source: labels[index].expect("a started entry has a label").0,
            namespace,
            freshness,
        };
        let resolve_entry = |index: usize, source: S| async move {
            (index, Done::Answer(source.resolve(name).await))
        };
        // The retry starts here, as soon as it is claimed: only its wait is a future.
        let retry_entry = |index: usize, source: S| {
            let retry = source.retry(name);
            async move {
                let fresh = tokio::time::timeout(RETRY_BUDGET, retry).await;
                (index, Done::Retried(fresh.ok().flatten()))
            }
        };

        let began = Instant::now();
        let mut running = FuturesUnordered::new();
        let mut is_running = [false; N];
        // A saved copy read for a source remembered as down, served if nothing fresh wins.
        let mut held: Option<Saved<S::Answer>> = None;
        // When the held copy stops waiting for fresh answers.
        let mut held_until: Option<Instant> = None;
        let mut copies_consulted = false;

        loop {
            let now = Instant::now();
            // A held copy whose wait is over answers, once its own source is unavailable.
            if let (Some(stale), Some(at)) = (stale.as_ref(), held_until) {
                if now >= at
                    && !is_running[stale.entry]
                    && matches!(ended[stale.entry], Ended::Unavailable(_))
                {
                    held_until = None;
                    if let Some(copy) = held.take() {
                        copies_consulted = true;
                        if accept(stale.entry, &copy.answer).is_ok() {
                            return Resolution::Found(Answered {
                                provenance: provenance(
                                    stale.entry,
                                    Freshness::Saved { age: copy.age },
                                ),
                                answer: copy.answer,
                            });
                        }
                    }
                }
            }
            // Start every entry that is due.
            let mut deadline: Option<Instant> = None;
            for index in 0..N {
                let Some((_, start)) = &waiting[index] else {
                    continue;
                };
                // While a saved copy is held, every staggered entry starts at once: the hold
                // is short, and a later entry must not lose its turn to a hung earlier one.
                let earlier_done = held_until.is_some()
                    || (0..index).all(|j| waiting[j].is_none() && !is_running[j]);
                let due = match *start {
                    Start::Now => true,
                    Start::After(delay) => {
                        let at = began + delay;
                        if now < at && !earlier_done {
                            deadline = Some(deadline.map_or(at, |d: Instant| d.min(at)));
                        }
                        now >= at || earlier_done
                    }
                    // Fallbacks start below, once nothing else is left to try.
                    Start::OnFailure => false,
                };
                if !due {
                    continue;
                }
                let (source, _) = waiting[index].take().expect("checked above");
                let down = stale
                    .as_ref()
                    .filter(|stale| stale.entry == index)
                    .and_then(|stale| stale.down.map(|down| (stale.copies, down)));
                match down {
                    Some((copies, down)) if down.is_remembered() => {
                        // Read the copy before claiming a retry: a lookup cancelled while
                        // reading must not hold the claim.
                        match copies.lookup(name).await {
                            Err(error) => {
                                return Resolution::Failed(Failed {
                                    ended,
                                    saved_error: Some(error),
                                })
                            }
                            Ok(Some(copy)) => match down.remembered() {
                                // Forgotten meanwhile: ask in the foreground.
                                Remembered::No => {}
                                Remembered::Outage => {
                                    ended[index] = if applies(index) {
                                        Ended::Unavailable(None)
                                    } else {
                                        Ended::NotApplicable
                                    };
                                    held = Some(copy);
                                    held_until = Some(now + SAVED_COPY_HOLD);
                                    continue;
                                }
                                Remembered::RetryDue => {
                                    held = Some(copy);
                                    held_until = Some(now + SAVED_COPY_HOLD);
                                    is_running[index] = true;
                                    running.push(Either::Right(retry_entry(index, source)));
                                    continue;
                                }
                            },
                            // Nothing saved: a foreground attempt reports to the memory.
                            Ok(None) => {}
                        }
                    }
                    _ => {}
                }
                is_running[index] = true;
                running.push(Either::Left(resolve_entry(index, source)));
            }

            if running.is_empty() {
                // Saved copies answer only once their source was unavailable.
                if let Some(stale) = stale.as_ref() {
                    if !copies_consulted && matches!(ended[stale.entry], Ended::Unavailable(_)) {
                        copies_consulted = true;
                        let copy = match held.take() {
                            Some(copy) => Some(copy),
                            None => match stale.copies.lookup(name).await {
                                Ok(copy) => copy,
                                Err(error) => {
                                    return Resolution::Failed(Failed {
                                        ended,
                                        saved_error: Some(error),
                                    })
                                }
                            },
                        };
                        if let Some(copy) = copy {
                            if accept(stale.entry, &copy.answer).is_ok() {
                                return Resolution::Found(Answered {
                                    provenance: provenance(
                                        stale.entry,
                                        Freshness::Saved { age: copy.age },
                                    ),
                                    answer: copy.answer,
                                });
                            }
                        }
                    }
                }
                // Then the first fallback, if every entry before it has ended.
                let fallback = (0..N).find(|&index| waiting[index].is_some());
                match fallback {
                    Some(index)
                        if matches!(waiting[index], Some((_, Start::OnFailure)))
                            && (0..index).all(|j| waiting[j].is_none()) =>
                    {
                        let (source, _) = waiting[index].take().expect("checked above");
                        is_running[index] = true;
                        running.push(Either::Left(resolve_entry(index, source)));
                        continue;
                    }
                    _ if deadline.is_none() => {
                        // Nothing runs and nothing is due: an entry still waiting can only be
                        // a fallback behind a staggered one, which has started by now.
                        for (index, slot) in waiting.iter_mut().enumerate() {
                            if slot.take().is_some() {
                                ended[index] = Ended::NotStarted;
                            }
                        }
                        return Resolution::Failed(Failed {
                            ended,
                            saved_error: None,
                        });
                    }
                    _ => {}
                }
            }

            // Wait for the next result, the next staggered start or the end of the hold. A hold
            // already over waits for its source's retry to end instead.
            let wake = match (deadline, held_until.filter(|at| *at > now)) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            let mut timer = std::pin::pin!(async {
                match wake {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            });
            let next = std::future::poll_fn(|cx| {
                if let Poll::Ready(Some(done)) = running.poll_next_unpin(cx) {
                    return Poll::Ready(Some(done));
                }
                timer.as_mut().poll(cx).map(|()| None)
            })
            .await;
            let Some((index, done)) = next else {
                continue;
            };
            is_running[index] = false;
            let outcome = match done {
                Done::Answer(outcome) | Done::Retried(Some(outcome)) => outcome,
                Done::Retried(None) => {
                    ended[index] = if applies(index) {
                        Ended::Unavailable(None)
                    } else {
                        Ended::NotApplicable
                    };
                    continue;
                }
            };
            ended[index] = match outcome {
                Outcome::Found(answer) => match accept(index, &answer) {
                    Ok(()) => {
                        return Resolution::Found(Answered {
                            provenance: provenance(index, Freshness::Fresh),
                            answer,
                        })
                    }
                    Err(ended) => ended,
                },
                _ if !applies(index) => Ended::NotApplicable,
                Outcome::NotApplicable => Ended::NotApplicable,
                Outcome::NotFound { ttl, reason } => Ended::NotFound { ttl, reason },
                Outcome::Unavailable(reason) => Ended::Unavailable(Some(reason)),
            };
        }
    }
}

#[cfg(test)]
mod tests;
