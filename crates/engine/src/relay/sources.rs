//! The sources one lookup may ask: the catalog, the relay's own DHT lookup and its upstreams.
use super::*;

/// An accepted answer from one of the relay's sources.
pub(super) struct Fetched {
    pub(super) set: RecordSet,
    pub(super) ttl: Duration,
    pub(super) storable: bool,
    /// Not stored, but clients may reuse it for its ttl (a bundle answer).
    pub(super) keep_ttl: bool,
    /// An upstream relay served it stale: passed on stale, with ttl 0.
    pub(super) stale: bool,
    /// The source's `stale-if-error` window.
    pub(super) stale_window: Option<Duration>,
    /// A trusted attestation vouched for it (spec §7.2 attester trust).
    pub(super) attested: bool,
    pub(super) source: u64,
}

/// One of the relay's sources for one lookup.
pub(super) enum RelaySource<'a> {
    Catalog {
        relay: &'a Relay,
        deadline: tokio::time::Instant,
    },
    /// The relay's own DHT lookup for `key:` names.
    Dht {
        relay: &'a Relay,
        deadline: tokio::time::Instant,
        /// The loop guard lets this lookup reach open resolvers.
        forward: bool,
    },
    Upstream {
        relay: &'a Relay,
        resolver: &'a Resolver,
        deadline: tokio::time::Instant,
    },
}

impl Source for RelaySource<'_> {
    type Answer = Fetched;
    type Error = &'static str;

    fn id(&self) -> SourceId {
        match self {
            Self::Catalog { .. } => SourceId::CATALOG,
            Self::Dht { .. } => SourceId("dht"),
            Self::Upstream { .. } => SourceId::RESOLVER,
        }
    }

    fn serves(&self, namespace: Namespace) -> bool {
        match self {
            Self::Catalog { .. } => namespace == Namespace::AceStream,
            Self::Dht { .. } => namespace == Namespace::Key,
            Self::Upstream { resolver, .. } => resolver.relays(namespace),
        }
    }

    fn trust(&self, namespace: Namespace) -> Trust {
        match self {
            Self::Catalog { .. } => Trust::Trusted,
            // `key:` answers are self-certifying: the DHT needs no trust.
            Self::Dht { .. } => Trust::Untrusted,
            Self::Upstream { resolver, .. } => resolver.trust(namespace),
        }
    }

    async fn resolve(self, name: &Name) -> Outcome<Fetched, &'static str> {
        match self {
            Self::Catalog { relay, deadline } => relay.catalog_lookup(name, deadline).await,
            Self::Dht {
                relay,
                deadline,
                forward,
            } => {
                let Some(lookup) = &relay.key_lookup else {
                    return Outcome::NotApplicable;
                };
                let Ok(outcome) =
                    tokio::time::timeout_at(deadline, lookup(name.clone(), forward)).await
                else {
                    return Outcome::Unavailable("DHT lookup timed out");
                };
                match outcome {
                    Outcome::Found(set) => Outcome::Found(Fetched {
                        set,
                        ttl: DHT_TTL,
                        storable: true,
                        keep_ttl: false,
                        stale: false,
                        stale_window: None,
                        attested: false,
                        source: DHT_SOURCE,
                    }),
                    Outcome::NotFound { reason, .. } => Outcome::NotFound {
                        ttl: Some(DHT_NEGATIVE_TTL),
                        reason,
                    },
                    Outcome::Unavailable(reason) => Outcome::Unavailable(reason),
                    Outcome::NotApplicable => Outcome::NotApplicable,
                }
            }
            Self::Upstream {
                relay,
                resolver,
                deadline,
            } => {
                let asked = resolver.resolve_set(&relay.resolvers, name);
                let Ok(outcome) = tokio::time::timeout_at(deadline, asked).await else {
                    return Outcome::Unavailable("upstream timed out");
                };
                match outcome {
                    Outcome::Found(Relayed {
                        set,
                        vouch,
                        ttl,
                        storable,
                        stale,
                        stale_window,
                    }) => Outcome::Found(Fetched {
                        set,
                        ttl,
                        storable,
                        keep_ttl: resolver.is_bundle(),
                        stale,
                        stale_window,
                        attested: vouch.is_attested(),
                        source: resolver.fingerprint(),
                    }),
                    Outcome::NotFound { ttl, .. } => Outcome::NotFound {
                        ttl,
                        reason: "not found upstream",
                    },
                    Outcome::Unavailable(miss) if miss == LOOP_MISS => Outcome::Unavailable(LOOP),
                    Outcome::Unavailable(_) => Outcome::Unavailable("upstream unavailable"),
                    Outcome::NotApplicable => Outcome::NotApplicable,
                }
            }
        }
    }

    fn attested(answer: &Fetched) -> bool {
        answer.attested
    }
}
