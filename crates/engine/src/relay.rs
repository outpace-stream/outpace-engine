//! Resolver relay mode (#614, `docs/protocol/open-resolver-v1.md` §5, §8): `outpace serve` also
//! answers the open resolver API `/v1` on a listener of its own, from its own source chain.
//!
//! - **Off by default.** Only `OUTPACE_RESOLVER_BIND` turns it on, on its own listener, so the
//!   resolver can face a network while the playback API stays on loopback. A bind that is not
//!   loopback needs tokens, or the daemon refuses to start. TLS is a reverse proxy's job.
//! - **Sources.** The relay's upstreams are the daemon's ordinary sources: the AceStream catalog
//!   for content ids (`acestream:`), and the open resolvers in `OUTPACE_RESOLVERS`, which can be
//!   other relays, for every namespace they serve. Each answer passes the same checks a client
//!   runs ([`crate::resolvers`]) before it is served or cached.
//! - **Provenance is kept, never upgraded.** An upstream's record set is served with its
//!   signatures and claimed origin unchanged and `hops` raised by one. A catalog answer is the
//!   relay's own: an empty chain with origin `catalog`, vouched for by the relay as a source its
//!   clients trust. With `OUTPACE_RESOLVER_ATTESTATION_KEY_FILE`, the relay also attests every
//!   content-id answer it serves, so it stays vouched for through relays and bundles its
//!   clients do not trust.
//! - **Cache.** Fresh answers with a positive ttl are kept in a bounded cache ([`cache`]) and
//!   persisted; after its sources fail, a cached answer is served stale (`"stale": true`, ttl 0)
//!   within the spec's limits. Stale and ttl-0 answers are never stored.
//! - **Bounded.** Per-token rate limits, bounded batches and request bodies, a bounded number
//!   of connections ([`listen`]: header-read and idle timeouts) and of lookups at once, and a
//!   loop guard: a relay names itself in `Open-Resolver-Via` when it forwards, refuses a request
//!   that already names it (`508 loop_detected`) and stops forwarding after [`MAX_VIA`] relays
//!   (`508 hop_limit`). A `508` concerns one lookup whose header its sender chose, so it is
//!   never remembered as an upstream being down.
//! - **`key:` names** (#667). With the ace provider, the relay looks `key:` names up in the DHT
//!   itself, through the client's own bounded BEP-44 lookup and content fetch, so it answers
//!   them with no upstream. Publishers may also `PUT /v1/records/{name}` a pointer (and its
//!   content) for a `key:` name: every check a client runs happens on arrival, the sequence
//!   number may never go back, and the record sits in the cache until its pointer expires.
//!   For this namespace the relay stays an untrusted cache: clients check everything again.
//! - **Private.** No names, tokens, hashes or caller addresses are logged, and nothing
//!   enumerates: only single and batch lookups, record publishing and `/v1/info` exist.

pub mod settings;

mod cache;
mod gate;
mod http;
mod listen;
mod policy;
mod sources;

pub use settings::RelaySettings;

use crate::resolvers::{Relayed, Resolver, Resolvers, TransportRules, LOOP_MISS, MAX_SOURCES};
use acestream_swarm::resolve::ResolveError;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::Response;
use cache::Cache;
use futures::future::BoxFuture;
use futures::StreamExt;
use gate::{Denied, Gate, KeyWrites};
use http::*;
use policy::*;
use resolve::attest::AttestationKey;
use resolve::chain::{Combined, Ended};
use resolve::down::{DownMemory, Remembered, Timings};
use resolve::record::{
    check_pointer_alone, verify_set, ChainRecord, Claim, ContentHash, ContentRecord, Origin,
    RecordSet, Submitted, ACESTREAM_TRANSPORT, CLOCK_SKEW, MAX_ATTESTATIONS, MAX_SEQ,
};
use resolve::{
    api, Answered, Chain, Entry, Name, NameError, Namespace, Outcome, Refused, Resolution, Source,
    SourceId, SourceTrust, Start, Trust,
};
use sources::{Fetched, RelaySource};
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// Most names in one batch (spec §5.4).
pub const MAX_BATCH_NAMES: usize = 32;
/// Largest batch request body (spec §5.4).
const MAX_BATCH_REQUEST_BYTES: usize = 16 * 1024;
/// Largest batch response body (spec §5.4).
const MAX_BATCH_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
/// The most a row other than a found answer takes: a name is at most 256 bytes.
const MAX_SHORT_ROW: usize = 512;
/// Longest request path read; a name is at most 256 bytes, percent-encoded at most three times
/// that.
const MAX_PATH_BYTES: usize = 1024;
/// Most relays a lookup may pass: a relay that receives a request naming this many does not
/// forward it.
pub const MAX_VIA: usize = 4;
/// Lookups running at once; more wait for a slot within their budget, then get `503`.
const MAX_LOOKUPS: usize = 32;
/// Time limits on the relay's own work.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Budget {
    /// One lookup, from waiting for a slot to its answer. Below a client's 8 s request
    /// deadline, so a relay always answers (`504` at worst) before its clients give up.
    pub(crate) lookup: Duration,
    /// A whole batch; names not answered by then are unavailable for this lookup. Below the
    /// listener's idle timeout, so a batch is never cut mid-request.
    pub(crate) batch: Duration,
}

impl Budget {
    pub(crate) const DEFAULT: Self = Self {
        lookup: Duration::from_millis(6_500),
        batch: Duration::from_secs(40),
    };
}
/// How long a batch request body may take to arrive.
const BODY_TIMEOUT: Duration = Duration::from_secs(10);
/// The miss of a source a relay refused to forward to: about this lookup only.
const LOOP: &str = LOOP_MISS.0;
/// How far past the lookup deadline the whole chain may run: each source already stops at
/// the deadline, so this only covers bookkeeping.
const DEADLINE_SLACK: Duration = Duration::from_millis(250);
/// Names of one batch looked up at once.
const BATCH_FANOUT: usize = 4;
/// How long a catalog answer may be reused. Live content ids can move to a new descriptor when
/// a broadcast restarts, so this stays short.
pub const CATALOG_TTL: Duration = Duration::from_secs(300);
/// The negative ttl of a not-found answer when no source gave one.
const DEFAULT_NEGATIVE_TTL: u64 = 300;
/// The `Retry-After` of a `503` when the relay's own lookup slots are full.
const BUSY_RETRY_AFTER: u64 = 1;
/// How long the relay's own attestations are valid (the spec's recommendation for live
/// mappings).
const ATTESTATION_VALIDITY: u64 = 24 * 60 * 60;
/// How long after its ttl a cached answer may still be served after errors (spec §7.2).
const STALE_LIMIT: u64 = 7 * 24 * 60 * 60;
/// The relay remembers a catalog outage like a client does.
const CATALOG_DOWN: Timings = Timings::CATALOG;
/// The cache fingerprint of the catalog source. Resolver fingerprints are never 1 (their low
/// bit pair is `10`).
const CATALOG_SOURCE: u64 = 1;
/// The cache fingerprint of the relay's own DHT lookups for `key:` names.
const DHT_SOURCE: u64 = 3;
/// The cache fingerprint of records published to the relay (`PUT /v1/records`).
const PUT_SOURCE: u64 = 7;
/// How long a `key:` answer from the relay's own DHT lookup may be reused. A publisher signs a
/// higher `seq` when its broadcast restarts, so this stays short, like [`CATALOG_TTL`].
const DHT_TTL: Duration = Duration::from_secs(300);
/// The negative ttl of a DHT lookup that found nothing: a publisher may put its pointer any
/// moment, so this stays short.
const DHT_NEGATIVE_TTL: Duration = Duration::from_secs(60);
/// How long a published record answers without the relay asking its sources. After that the
/// relay asks them for a newer pointer (a restarted broadcast signs one), and answers with
/// the published record again when they have none, until its pointer expires.
const PUT_FRESH: u64 = 300;
/// Largest `PUT /v1/records` body: one record set, the size of a single answer (spec §5.5).
const MAX_PUT_BYTES: usize = api::MAX_RESPONSE_BYTES;
/// What one record publish takes from the caller's lookup bucket: it verifies a signature and
/// may rewrite the cache file, so it costs more than a lookup.
const PUT_COST: usize = 4;

/// The relay's catalog lookup: the raw transport for a content id.
pub type CatalogFetch =
    Arc<dyn Fn([u8; 20]) -> BoxFuture<'static, Result<Vec<u8>, ResolveError>> + Send + Sync>;

/// The relay's DHT lookup for a `key:` name: the record set (pointer and content) it found
/// and accepted. The flag says whether content may be fetched from open resolvers, which the
/// loop guard forbids once a lookup passed too many relays.
pub type KeyLookup =
    Arc<dyn Fn(Name, bool) -> BoxFuture<'static, Outcome<RecordSet, &'static str>> + Send + Sync>;

/// The production catalog lookup.
pub fn signed_catalog() -> CatalogFetch {
    Arc::new(|key| {
        Box::pin(async move {
            acestream_swarm::resolve::catalog_transport_bytes(&hex::encode(key)).await
        })
    })
}

tokio::task_local! {
    /// The `Open-Resolver-Via` a relay forwards with the lookup it is running.
    static FORWARDED_VIA: Option<Arc<str>>;
}

/// The `Open-Resolver-Via` value for an upstream request made by the current task, when it runs
/// a relay's lookup.
pub(crate) fn forwarded_via() -> Option<String> {
    FORWARDED_VIA
        .try_with(|via| via.as_deref().map(str::to_owned))
        .ok()
        .flatten()
}

/// The relay cache's directory under the data directory.
pub fn cache_dir(data_dir: &Path) -> std::path::PathBuf {
    cache::dir(data_dir)
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// A running relay: its sources, cache and limits.
pub struct Relay {
    bind: std::net::SocketAddr,
    /// This process's relay id in `Open-Resolver-Via`: random per start.
    id: Box<str>,
    resolvers: Arc<Resolvers>,
    catalog: Option<CatalogFetch>,
    catalog_down: DownMemory,
    key_lookup: Option<KeyLookup>,
    gate: Gate,
    key_writes: KeyWrites,
    cache: Cache,
    key: Option<Arc<AttestationKey>>,
    lookups: tokio::sync::Semaphore,
    limits: listen::Limits,
    budget: Budget,
    clock: fn() -> u64,
}

impl std::fmt::Debug for Relay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Relay")
            .field("bind", &self.bind)
            .finish_non_exhaustive()
    }
}

const NAMESPACES: [Namespace; 4] = [
    Namespace::Sha256,
    Namespace::Btih,
    Namespace::Key,
    Namespace::AceStream,
];

impl Relay {
    /// A relay answering from `catalog` (none in tests or private setups) and `resolvers`,
    /// caching in `cache_dir` (memory only when `None`).
    pub fn new(
        settings: &RelaySettings,
        resolvers: Arc<Resolvers>,
        catalog: Option<CatalogFetch>,
        cache_dir: Option<&Path>,
    ) -> Self {
        Self::with_clock(settings, resolvers, catalog, cache_dir, unix_now)
    }

    /// [`Self::new`], also looking `key:` names up in the DHT with `key_lookup` (the ace
    /// provider's own lookup, [`crate::ace_provider::relay_key_lookup`]).
    pub fn with_dht(
        settings: &RelaySettings,
        resolvers: Arc<Resolvers>,
        catalog: Option<CatalogFetch>,
        key_lookup: KeyLookup,
        cache_dir: Option<&Path>,
    ) -> Self {
        Self::assemble(
            settings,
            resolvers,
            catalog,
            Some(key_lookup),
            cache_dir,
            unix_now,
        )
    }

    pub(crate) fn with_clock(
        settings: &RelaySettings,
        resolvers: Arc<Resolvers>,
        catalog: Option<CatalogFetch>,
        cache_dir: Option<&Path>,
        clock: fn() -> u64,
    ) -> Self {
        Self::assemble(settings, resolvers, catalog, None, cache_dir, clock)
    }

    fn assemble(
        settings: &RelaySettings,
        resolvers: Arc<Resolvers>,
        catalog: Option<CatalogFetch>,
        key_lookup: Option<KeyLookup>,
        cache_dir: Option<&Path>,
        clock: fn() -> u64,
    ) -> Self {
        let key = settings.attestation.clone();
        let cache = Cache::open(
            cache_dir,
            settings.cache_entries,
            cache::MAX_BYTES,
            &|set, fetched, ttl, source, stale_limit| {
                let kept = Kept {
                    fetched,
                    ttl,
                    source,
                    stale_limit,
                };
                let (catalog, dht) = (catalog.is_some(), key_lookup.is_some());
                keeps(key.as_deref(), &resolvers, catalog, dht, set, kept, clock())
            },
        );
        Self {
            bind: settings.bind,
            id: format!("{:016x}", rand::random::<u64>()).into(),
            resolvers,
            catalog,
            catalog_down: DownMemory::new(CATALOG_DOWN),
            key_lookup,
            gate: Gate::new(&settings.tokens, settings.rate_per_minute),
            key_writes: KeyWrites::new(),
            cache,
            key,
            lookups: tokio::sync::Semaphore::new(MAX_LOOKUPS),
            limits: listen::Limits::DEFAULT,
            budget: Budget::DEFAULT,
            clock,
        }
    }

    pub fn bind(&self) -> std::net::SocketAddr {
        self.bind
    }

    /// Whether publishers may `PUT` records: they are kept in the cache, so not without one.
    fn accepts_records(&self) -> bool {
        self.cache.is_enabled()
    }

    /// Log the configuration once: counts and modes, never tokens, names or URLs.
    pub fn log_configuration(&self) {
        crate::alog!(
            "[relay] serving the open resolver API: tokens={} catalog={} dht={} records_put={} upstream_resolvers={} attestation_key={} namespaces={}",
            if self.gate.requires_token() { "required" } else { "none (loopback only)" },
            if self.catalog.is_some() { "yes" } else { "no" },
            if self.key_lookup.is_some() { "yes" } else { "no" },
            if self.accepts_records() { "yes" } else { "no" },
            self.resolvers.iter().count(),
            self.key
                .as_ref()
                .map_or_else(|| "none".to_owned(), |key| hex::encode(&key.public()[..4])),
            self.namespaces()
                .iter()
                .map(|ns| ns.token())
                .collect::<Vec<_>>()
                .join("+"),
        );
    }

    /// Use `limits` for the listener's connections.
    #[cfg(test)]
    pub(crate) fn with_limits(mut self, limits: listen::Limits) -> Self {
        self.limits = limits;
        self
    }

    /// Use `budget` for lookups and batches.
    #[cfg(test)]
    pub(crate) fn with_budget(mut self, budget: Budget) -> Self {
        self.budget = budget;
        self
    }

    /// Serve `/v1` on `listener` until `cancel` turns true, then write the cache.
    #[cfg(test)]
    pub async fn serve(
        self: Arc<Self>,
        listener: tokio::net::TcpListener,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) {
        self.serve_shared(Arc::new(listener), cancel).await
    }

    /// [`Self::serve`] on a listener the caller keeps open, so that another relay can take the
    /// address over without closing it.
    pub(crate) async fn serve_shared(
        self: Arc<Self>,
        listener: Arc<tokio::net::TcpListener>,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) {
        // Learn what each upstream serves, so `/v1/info` lists only what can be answered.
        for resolver in self.resolvers.iter() {
            if !resolver.is_bundle() {
                resolver.learn_info();
            }
        }
        listen::serve(listener, self.router(), self.limits, cancel).await;
        let cache = self.cache.clone();
        let _ = tokio::task::spawn_blocking(move || cache.flush()).await;
    }

    /// Release the cache directory, which one relay at a time may hold. [`Self::serve`] wrote the
    /// file when it ended. Blocks while a write runs.
    pub(crate) fn close_cache(&self) {
        self.cache.close();
    }

    /// Hold what `old`, which this relay replaces, held in memory instead of what its file
    /// restored: there may be no file, or not the last state of it, and a published record has no
    /// other source. Each entry passes the same checks as a restored one.
    pub(crate) fn adopt_cache(&self, old: &Relay) {
        self.cache
            .adopt(&old.cache, &|set, fetched, ttl, source, stale_limit| {
                let kept = Kept {
                    fetched,
                    ttl,
                    source,
                    stale_limit,
                };
                let (catalog, dht) = (self.catalog.is_some(), self.key_lookup.is_some());
                let key = self.key.as_deref();
                keeps(
                    key,
                    &self.resolvers,
                    catalog,
                    dht,
                    set,
                    kept,
                    (self.clock)(),
                )
            });
    }

    /// The `/v1` service.
    pub(crate) fn router(self: &Arc<Self>) -> axum::Router {
        axum::Router::new()
            .fallback(handle)
            .with_state(Arc::clone(self))
    }

    /// Whether some source can answer `namespace`: the catalog for content ids, each resolver
    /// for what its `/v1/info` lists (everything until it answers), each bundle source for
    /// what bundles hold.
    fn serves(&self, namespace: Namespace) -> bool {
        (self.catalog.is_some() && namespace == Namespace::AceStream)
            || (namespace == Namespace::Key
                && (self.key_lookup.is_some() || self.accepts_records()))
            || self
                .resolvers
                .iter()
                .any(|resolver| resolver.relays(namespace))
    }

    fn namespaces(&self) -> Vec<Namespace> {
        NAMESPACES
            .into_iter()
            .filter(|namespace| self.serves(*namespace))
            .collect()
    }

    /// Ask each upstream's `/v1/info` again when due (at most hourly, in the background), so
    /// a namespace an upstream adds is offered without a restart.
    fn refresh_info(&self) {
        for resolver in self.resolvers.iter() {
            if !resolver.is_bundle() {
                resolver.learn_info();
            }
        }
    }

    /// A parsed name this relay serves, or the `400` to answer (given the batch index).
    fn check_name(
        &self,
        parsed: Result<Name, NameError>,
    ) -> Result<Name, fn(Option<usize>) -> Response> {
        self.refresh_info();
        match parsed {
            Ok(name) if self.serves(name.namespace()) => Ok(name),
            Ok(_) | Err(NameError::UnsupportedNamespace) => Err(unsupported),
            Err(_) => Err(|index| {
                error(
                    StatusCode::BAD_REQUEST,
                    "invalid_name",
                    "the name is not valid",
                    index,
                )
            }),
        }
    }

    /// Look `name` up: a fresh cached answer, else the source chain, else a stale cached
    /// answer.
    ///
    /// Concurrent misses for one name are not coalesced: each runs the chain. They are bounded
    /// by the rate limits and [`MAX_LOOKUPS`], and the resolver clients' own answer caches
    /// absorb repeated upstream questions.
    async fn lookup(&self, name: &Name, via: &Via) -> Answer {
        let now = (self.clock)();
        let cached = self.cache.get(name);
        if let Some(entry) = cached
            .as_ref()
            .filter(|entry| !self.superseded(name, entry))
        {
            if let Some(ttl) = fresh_ttl(entry, now) {
                return Answer::Found {
                    entry: Arc::clone(entry),
                    ttl,
                    stale: false,
                };
            }
        }
        // The whole lookup, waiting for a slot included, fits in one budget.
        let deadline = tokio::time::Instant::now() + self.budget.lookup;
        let Ok(Ok(_permit)) = tokio::time::timeout_at(deadline, self.lookups.acquire()).await
        else {
            // The relay's own overload: the one case for `503` and `Retry-After`.
            return Answer::Busy {
                retry_after: BUSY_RETRY_AFTER,
            };
        };
        let forward = via.forward(&self.id);
        // The catalog answers first when it is healthy; resolvers start a stagger later each,
        // or at once when everything before them failed. Every configured source has a slot,
        // the imported bundles included, so stale fallback can find the one that answered.
        let offset = u32::from(self.catalog.is_some() || self.key_lookup.is_some());
        let stagger = |index: usize| crate::resolvers::RESOLVER_STAGGER * (index as u32 + offset);
        let mut resolvers = self.resolvers.iter();
        let upstream: [Option<Entry<RelaySource<'_>>>; MAX_SOURCES] =
            std::array::from_fn(|index| {
                let resolver = resolvers.next()?;
                let source = RelaySource::Upstream {
                    relay: self,
                    resolver,
                    deadline,
                };
                // The loop guard stops forwarding over HTTP; a local bundle forwards nothing.
                (forward.is_some() || resolver.is_bundle())
                    .then(|| Entry::new(source, Start::After(stagger(index))))
            });
        let catalog = self.catalog.as_ref().map(|_| {
            Entry::new(
                RelaySource::Catalog {
                    relay: self,
                    deadline,
                },
                Start::Now,
            )
        });
        let dht = self.key_lookup.as_ref().map(|_| {
            Entry::new(
                RelaySource::Dht {
                    relay: self,
                    deadline,
                    forward: forward.is_some(),
                },
                Start::Now,
            )
        });
        let [r0, r1, r2, r3, r4] = upstream;
        // The relay's own check runs inside the chain, so an answer it rejects lets the other
        // sources go on.
        let check = |name: &Name, fetched: &Fetched| {
            verify_set(name, &fetched.set, &TransportRules, (self.clock)())
                .map(|_| ())
                .map_err(|error| {
                    crate::alog!("[relay] an answer failed the relay's own checks: {error}");
                    "failed the relay's checks"
                })
        };
        let chain = Chain::new(name, [catalog, dht, r0, r1, r2, r3, r4]).resolve(check);
        let chain = FORWARDED_VIA.scope(forward.as_deref().map(Arc::from), chain);
        // Each source gives up at the deadline on its own (as unavailable), so the chain ends
        // with every source's outcome and stale fallback still applies. This outer bound only
        // backs that up.
        let Ok(resolution) = tokio::time::timeout_at(deadline + DEADLINE_SLACK, chain).await else {
            return Answer::Upstream;
        };
        let now = (self.clock)();
        match resolution {
            Resolution::Found(Answered { answer, .. }) => {
                let stale = answer.stale;
                match self.build(name, answer, now) {
                    Some((entry, storable, keep_ttl)) => {
                        let entry = Arc::new(entry);
                        let ttl = if (storable || keep_ttl) && !stale {
                            entry.ttl
                        } else {
                            0
                        };
                        if !storable {
                            // A newer answer that may not be kept still supersedes the kept
                            // one: never fall back to an older pointer later (spec §8).
                            self.cache
                                .remove_if(name, |held| supersedes(&entry, held, now));
                            return Answer::Found { entry, ttl, stale };
                        }
                        // Stored in one step against what the cache holds, so a concurrent
                        // lookup or publish of a newer pointer is never overwritten.
                        let held = self.cache.update(name.clone(), |held| match held {
                            Some(held) if !supersedes(&entry, held, now) => {
                                // The same pointer as a published record: the record keeps
                                // answering, now counted as confirmed.
                                (held.source == PUT_SOURCE && held.seq == entry.seq).then(|| {
                                    Arc::new(held.refreshed(now, published_ttl(held, now)))
                                })
                            }
                            _ => Some(Arc::clone(&entry)),
                        });
                        match held {
                            Some(held) if !Arc::ptr_eq(&held, &entry) => Answer::Found {
                                ttl: fresh_ttl(&held, now).unwrap_or(0),
                                entry: held,
                                stale,
                            },
                            _ => Answer::Found { entry, ttl, stale },
                        }
                    }
                    None => Answer::Upstream,
                }
            }
            Resolution::Failed(failed) => {
                // A published record whose pointer has not expired: nothing newer was found,
                // so it still answers (its own signature vouches for it, not a source). Never
                // once a higher `seq` was accepted for the name since (spec §8).
                if let Some(entry) = self.cache.get(name).filter(|entry| {
                    entry.source == PUT_SOURCE
                        && entry.expires_at.is_some_and(|x| now < x)
                        && !self.superseded(name, entry)
                }) {
                    // Fresh again for a while, so the next lookups don't each wait for the sources.
                    let ttl = published_ttl(&entry, now);
                    let refreshed = self.cache.update(name.clone(), |held| {
                        held.filter(|held| Arc::ptr_eq(held, &entry))
                            .map(|held| Arc::new(held.refreshed(now, ttl)))
                    });
                    return Answer::Found {
                        entry: refreshed.unwrap_or(entry),
                        ttl,
                        stale: false,
                    };
                }
                // Upstreams left out by the loop guard might have had the name.
                let cut = via_cut(&forward, &self.resolvers, name.namespace());
                if let (Combined::NotFound { ttl }, false) = (failed.combined(), cut) {
                    self.cache.remove(name);
                    return Answer::NotFound {
                        negative_ttl: ttl
                            .map_or(DEFAULT_NEGATIVE_TTL, |ttl| ttl.as_secs())
                            .min(api::MAX_NEGATIVE_TTL.as_secs()),
                    };
                }
                // Stale-if-error: only when the source that gave the cached answer was itself
                // unavailable just now (spec §7.2). The cache is read again: another lookup may
                // have kept a newer answer while this one waited.
                let current = self
                    .cache
                    .get(name)
                    .filter(|entry| !self.superseded(name, entry));
                if let Some(entry) = &current {
                    if let Some(ttl) = fresh_ttl(entry, now) {
                        return Answer::Found {
                            entry: Arc::clone(entry),
                            ttl,
                            stale: false,
                        };
                    }
                }
                let _ = cached;
                if let Some(entry) = current.filter(|entry| stale_allowed(entry, now)) {
                    let unavailable = self
                        .source_index(entry.source)
                        .is_some_and(|index| matches!(failed.ended[index], Ended::Unavailable(_)));
                    if unavailable {
                        return Answer::Found {
                            entry,
                            ttl: 0,
                            stale: true,
                        };
                    }
                }
                // A lookup the loop guard kept from some upstream, here or further up the
                // chain, says nothing about the sources being down: whoever asked may have
                // forged its `Open-Resolver-Via`. Answer `508 hop_limit`, which no client or
                // relay remembers as an outage (spec §8).
                let looped = failed
                    .ended
                    .iter()
                    .any(|ended| matches!(ended, Ended::Unavailable(Some(miss)) if *miss == LOOP));
                if cut || looped {
                    return Answer::HopLimit;
                }
                // No source applied at all: the name's namespace is not one this relay can
                // answer after all (spec §5.7), not an outage.
                let applied = failed
                    .ended
                    .iter()
                    .any(|ended| !matches!(ended, Ended::Absent | Ended::NotApplicable));
                if !applied {
                    // A `key:` name this relay holds only through publishing: it has no record
                    // for it now, and a publisher may put one any moment.
                    if name.namespace() == Namespace::Key && self.accepts_records() {
                        return Answer::NotFound { negative_ttl: 0 };
                    }
                    return Answer::Unsupported;
                }
                // The relay works; its sources gave no answer for this name. A `504` that no
                // client or relay remembers as the relay being down (spec §8).
                Answer::Upstream
            }
        }
    }

    /// Whether `entry` holds a pointer older than one accepted for `name` since it was kept
    /// (through another source, or a publish): never served, fresh or stale (spec §8).
    fn superseded(&self, name: &Name, entry: &cache::Entry) -> bool {
        entry.seq.is_some_and(|seq| {
            self.resolvers
                .checker()
                .sequence(name)
                .is_some_and(|highest| highest > seq)
        })
    }

    /// The chain slot of the source with `fingerprint`.
    fn source_index(&self, fingerprint: u64) -> Option<usize> {
        match fingerprint {
            CATALOG_SOURCE => return self.catalog.is_some().then_some(0),
            DHT_SOURCE => return self.key_lookup.is_some().then_some(1),
            _ => {}
        }
        self.resolvers
            .iter()
            .position(|resolver| resolver.fingerprint() == fingerprint)
            .map(|index| index + 2)
    }

    /// The record set the relay serves for an accepted answer: provenance kept and one hop
    /// added, the relay's own attestation for a content id, checked once more.
    /// Also returns whether it may be stored, and whether its ttl stands for clients even
    /// though it is not stored (a bundle answer).
    fn build(&self, name: &Name, fetched: Fetched, now: u64) -> Option<(cache::Entry, bool, bool)> {
        let Fetched {
            mut set,
            ttl,
            storable,
            source,
            keep_ttl,
            stale_window,
            ..
        } = fetched;
        // The relay's own catalog and DHT lookups pass through no other relay.
        if source != CATALOG_SOURCE && source != DHT_SOURCE {
            set.claim.hops = set.claim.hops.saturating_add(1).min(MAX_SEQ);
        }
        if let (Some(key), Name::AceStream(_)) = (&self.key, name) {
            let public = key.public();
            let own = |record: &ChainRecord| matches!(record, ChainRecord::Attestation(attestation) if attestation.key == public);
            if set.chain.len() < MAX_ATTESTATIONS && !set.chain.iter().any(own) {
                if let Some(attestation) = key.attest(
                    name,
                    &set.content,
                    set.claim.origin,
                    now,
                    now + ATTESTATION_VALIDITY,
                ) {
                    set.chain.push(ChainRecord::Attestation(attestation));
                }
            }
        }
        let checked = match verify_set(name, &set, &TransportRules, now) {
            Ok(checked) => checked,
            Err(error) => {
                crate::alog!("[relay] an answer failed the relay's own checks: {error}");
                return None;
            }
        };
        let ttl = checked.cap_ttl(ttl.as_secs().min(api::MAX_TTL.as_secs()), now);
        let storable = storable && ttl > 0 && !checked.in_skew_window(now);
        let stale_limit =
            stale_window.map_or(STALE_LIMIT, |window| window.as_secs().min(STALE_LIMIT));
        Some((
            cache::Entry::new(&set, now, ttl, checked.expires_at, source, stale_limit),
            storable,
            keep_ttl && ttl > 0 && !checked.in_skew_window(now),
        ))
    }

    async fn catalog_lookup(
        &self,
        name: &Name,
        deadline: tokio::time::Instant,
    ) -> Outcome<Fetched, &'static str> {
        let (Some(catalog), Name::AceStream(key)) = (&self.catalog, name) else {
            return Outcome::NotApplicable;
        };
        let remembered = self.catalog_down.remembered();
        if remembered == Remembered::Outage {
            return Outcome::Unavailable("catalog remembered down");
        }
        let epoch = self.catalog_down.epoch();
        let claim = RetryClaim {
            down: &self.catalog_down,
            epoch,
            held: remembered == Remembered::RetryDue,
        };
        let result = match tokio::time::timeout_at(deadline, catalog(*key)).await {
            Ok(result) => result,
            Err(_) => {
                // No answer within the relay's budget: down from the relay's point of view
                // (ignored if it answered another lookup meanwhile).
                claim.reported();
                self.catalog_down.note(epoch);
                return Outcome::Unavailable("catalog timed out");
            }
        };
        claim.reported();
        match result {
            Ok(payload) => {
                self.catalog_down.clear();
                if !resolve::record::PayloadRules::accepts(
                    &TransportRules,
                    ACESTREAM_TRANSPORT,
                    &payload,
                ) {
                    // Data that fails the checks is absent (spec §5.2): HLS origins, protected or
                    // keyless descriptors are never served.
                    return Outcome::NotFound {
                        ttl: None,
                        reason: "the catalog's descriptor is not servable",
                    };
                }
                Outcome::Found(Fetched {
                    set: RecordSet {
                        name: name.clone(),
                        chain: Vec::new(),
                        content: ContentRecord::new(ACESTREAM_TRANSPORT, payload),
                        claim: Claim {
                            origin: Origin::Catalog,
                            hops: 0,
                        },
                    },
                    ttl: CATALOG_TTL,
                    storable: true,
                    keep_ttl: false,
                    stale: false,
                    stale_window: None,
                    attested: false,
                    source: CATALOG_SOURCE,
                })
            }
            Err(error) if error.is_catalog_outage() => {
                if self.catalog_down.note(epoch) {
                    crate::alog!(
                        "[relay] catalog unreachable; answering from upstream resolvers and cached answers for a while"
                    );
                }
                Outcome::Unavailable("catalog unreachable")
            }
            Err(_) => {
                self.catalog_down.clear();
                Outcome::NotFound {
                    ttl: None,
                    reason: "not in the catalog",
                }
            }
        }
    }
}

/// A retry claimed from the catalog's down-memory, released if dropped before it reports.
struct RetryClaim<'a> {
    down: &'a DownMemory,
    epoch: resolve::down::Epoch,
    held: bool,
}

impl RetryClaim<'_> {
    fn reported(mut self) {
        self.held = false;
    }
}

impl Drop for RetryClaim<'_> {
    fn drop(&mut self) {
        if self.held {
            self.down.abandon_retry(self.epoch);
        }
    }
}

/// Whether the loop guard kept HTTP upstreams that serve `namespace` from being asked.
fn via_cut(forward: &Option<String>, resolvers: &Resolvers, namespace: Namespace) -> bool {
    forward.is_none()
        && resolvers
            .iter()
            .any(|resolver| !resolver.is_bundle() && resolver.relays(namespace))
}

/// What the relay answers for one name.
enum Answer {
    Found {
        entry: Arc<cache::Entry>,
        ttl: u64,
        stale: bool,
    },
    NotFound {
        negative_ttl: u64,
    },
    /// The relay's own lookup slots are full: `503` with `Retry-After`.
    Busy {
        retry_after: u64,
    },
    /// The relay's sources gave no answer for this lookup: `504 upstream_unavailable`, about
    /// this lookup only.
    Upstream,
    /// The loop guard kept the lookup from an upstream that might have the name: `508`.
    HopLimit,
    /// No source applies to the name: `400 unsupported_namespace`.
    Unsupported,
}

#[cfg(test)]
mod tests;
