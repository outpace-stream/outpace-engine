//! The [`Source`] trait: one place a name can be resolved (spec §5.2, §7.2).

use crate::name::{Name, Namespace};
use std::future::Future;
use std::time::Duration;

/// What one source says about one name. "Not found" and "unavailable" stay distinct: only a
/// definitive not-found may be cached as negative, and only unavailability lets the chain fall
/// back to saved copies.
#[derive(Debug)]
pub enum Outcome<A, E> {
    /// An answer for the name. The chain still checks it and the source's trust.
    Found(A),
    /// Definitive: the source answered and does not have the name. `ttl` is how long asking
    /// again will not help, when the source says.
    NotFound { ttl: Option<Duration>, reason: E },
    /// The source cannot answer definitively now (unreachable, timed out, overloaded).
    Unavailable(E),
    /// The source does not apply to this name after all, for example a resolver answering
    /// `400 unsupported_namespace` (spec §7.2): its answer does not count toward the combined
    /// outcome.
    NotApplicable,
}

/// A short, stable label for a source, used in logs, provenance and status output. It never
/// carries a name, host or URL.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SourceId(pub &'static str);

impl SourceId {
    /// The AceStream catalog (`/gettorrent`), a compatibility source.
    pub const CATALOG: Self = Self("catalog");
    /// Payloads fetched from swarm peers (the opt-in BEP-9 raw-hash convention).
    pub const PEER: Self = Self("peer");
    /// An open resolver configured by the user (spec §5).
    pub const RESOLVER: Self = Self("resolver");

    pub const fn as_str(self) -> &'static str {
        self.0
    }
}

/// The trust the user places in a source for one namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Trust {
    /// Its answers count only where they check themselves (`sha256:`, `btih:`, `key:`).
    Untrusted,
    /// Its answers also vouch for names nothing binds (`acestream:`).
    Trusted,
}

/// When the chain starts a source, relative to the lookup's start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Start {
    /// At once.
    Now,
    /// After this delay, or earlier once every source before it has ended without an
    /// acceptable answer (a staggered start).
    After(Duration),
    /// Only once every source before it has ended without an acceptable answer and no saved
    /// copy answered: a fallback.
    OnFailure,
}

/// One place a name can be resolved: an open resolver, a bundle, the DHT, peers, or the
/// AceStream catalog. A source value is built per lookup and consumed by it, so it may carry
/// per-lookup state.
pub trait Source: Sized {
    type Answer: Send;
    type Error: Send;

    /// The label provenance records for this source's answers.
    fn id(&self) -> SourceId;

    /// Whether the source can answer names in `namespace` at all.
    fn serves(&self, namespace: Namespace) -> bool;

    /// The trust the user places in this source for `namespace`.
    fn trust(&self, namespace: Namespace) -> Trust;

    /// Resolve `name`.
    fn resolve(
        self,
        name: &Name,
    ) -> impl Future<Output = Outcome<Self::Answer, Self::Error>> + Send;

    /// Retry a source remembered as down, for the chain's down-memory. The source runs the
    /// retry to completion in the background, whatever the chain does meanwhile, so the retry
    /// can update the memory and the saved copies; the returned future yields the retry's
    /// outcome, or `None` when it gave none (it timed out, or the source has no down-memory
    /// and never retries). Only an outage counts as unavailable: a definitive refusal or
    /// not-found the retry gets ends the entry like a foreground answer, so it never lets a
    /// saved copy answer.
    fn retry(
        self,
        name: &Name,
    ) -> impl Future<Output = Option<Outcome<Self::Answer, Self::Error>>> + Send {
        let _ = name;
        std::future::ready(None)
    }

    /// Whether `answer` carries a valid attestation by a key the user trusts (spec §7.2
    /// attester trust), which makes it acceptable from a source not trusted for its vouched
    /// namespace. The chain asks only for such answers; sources without attestations keep
    /// the default.
    fn attested(answer: &Self::Answer) -> bool {
        let _ = answer;
        false
    }
}

/// A source and when the chain starts it.
pub struct Entry<S> {
    pub source: S,
    pub start: Start,
}

impl<S> Entry<S> {
    pub fn new(source: S, start: Start) -> Self {
        Self { source, start }
    }
}
