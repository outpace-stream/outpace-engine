//! AceStream's resolution sources behind [`resolve::Source`] (#612): the signed
//! `/gettorrent` catalog for content ids and infohashes, the saved catalog descriptors
//! ([`DescriptorFallback`]), the user's open resolvers (#613, [`crate::resolvers`]), and the
//! opt-in raw-hash BEP-9 metadata peers. The chain decides when each runs; these types only
//! say what one lookup does.

use super::*;
use crate::resolvers::{Resolver, Resolvers};
use resolve::chain::{Saved, SavedCopies};
use resolve::{Name, Namespace, Outcome, Source, SourceId, Trust};

/// One open resolver's lookup of one name.
#[derive(Clone, Copy)]
pub(super) struct ResolverLookup<'a> {
    pub(super) resolver: &'a Resolver,
    pub(super) resolvers: &'a Resolvers,
}

impl ResolverLookup<'_> {
    /// The resolver's answer as a playable descriptor. The payload already passed the
    /// protocol's acceptance rules; a payload that still fails to decode or to play counts as
    /// a misbehaving answer: unavailable for the outcome (spec §5.7).
    async fn descriptor(self, name: &Name) -> Outcome<(StreamInfo, bool), crate::resolvers::Miss> {
        match self.resolver.resolve(self.resolvers, name).await {
            Outcome::Found(answer) => {
                let attested = answer.vouch.is_attested();
                match stream_info_from_transport(&answer.payload) {
                    Ok(info) if info.ensure_playable().is_ok() => Outcome::Found((info, attested)),
                    _ => {
                        crate::alog!("[resolver] accepted payload did not decode as playable");
                        Outcome::Unavailable(crate::resolvers::Miss("unplayable payload"))
                    }
                }
            }
            Outcome::NotFound { ttl, reason } => Outcome::NotFound { ttl, reason },
            Outcome::Unavailable(reason) => Outcome::Unavailable(reason),
            Outcome::NotApplicable => Outcome::NotApplicable,
        }
    }
}

/// Why a content-id source gave no answer.
pub(super) enum ContentIdMiss {
    /// The catalog's error: a rejection, or an outage.
    Catalog(Arc<ResolveError>),
    /// No metadata peer answered.
    NoPeer,
    /// A saved descriptor that cannot be served.
    Saved(ResolveError),
    /// An open resolver gave no usable answer. Resolvers log their own reasons.
    Resolver,
}

/// A content-id answer: the resolver's next step, or a definitive refusal.
pub(super) type ContentIdAnswer = Result<ContentIdStep, ProviderStartFailure>;

/// The content-id sources, as one statically dispatched type for the chain.
pub(super) enum ContentIdSource<'a, F> {
    Catalog(ContentIdCatalog<'a, F>),
    Resolver(ResolverLookup<'a>),
    Peers(ContentIdPeers<'a>),
}

/// The signed catalog lookup of one content id.
pub(super) struct ContentIdCatalog<'a, F> {
    pub(super) provider: &'a AceProvider,
    pub(super) content_id: &'a str,
    pub(super) key: [u8; 20],
    pub(super) catalog: F,
}

/// The opt-in raw-hash BEP-9 lookup of one content id.
pub(super) struct ContentIdPeers<'a> {
    pub(super) provider: &'a AceProvider,
    pub(super) content_id: &'a str,
    pub(super) key: [u8; 20],
    /// Whether the catalog was asked first (it is not in private peer mode).
    pub(super) after_catalog: bool,
}

impl<F> Source for ContentIdSource<'_, F>
where
    F: std::future::Future<Output = Result<StreamInfo, ResolveError>> + Send + 'static,
{
    type Answer = ContentIdAnswer;
    type Error = ContentIdMiss;

    fn id(&self) -> SourceId {
        match self {
            Self::Catalog(_) => SourceId::CATALOG,
            Self::Resolver(lookup) => lookup.resolver.source_id(),
            Self::Peers(_) => SourceId::PEER,
        }
    }

    fn serves(&self, namespace: Namespace) -> bool {
        match self {
            Self::Resolver(lookup) => lookup.resolver.serves(namespace),
            _ => namespace == Namespace::AceStream,
        }
    }

    /// The catalog vouches for content ids, and so does a resolver the user trusts for them
    /// (the default). Peers have no check that binds a raw transport hash to an `acestream:`
    /// name (spec §2.6), so the user's explicit opt-in (`OUTPACE_BEP9_CONTENT_ID_FALLBACK`),
    /// the only way this source is built, stands in for trust until such a check exists.
    /// Answers other than the catalog's never enter catalog-only stores.
    fn trust(&self, namespace: Namespace) -> Trust {
        match self {
            Self::Resolver(lookup) => lookup.resolver.trust(namespace),
            _ => Trust::Trusted,
        }
    }

    fn resolve(
        self,
        name: &Name,
    ) -> impl std::future::Future<Output = Outcome<ContentIdAnswer, ContentIdMiss>> + Send {
        use futures::future::Either;
        match self {
            Self::Catalog(catalog) => Either::Left(Either::Left(catalog.lookup())),
            Self::Resolver(lookup) => {
                Either::Left(Either::Right(async move {
                    match lookup.descriptor(name).await {
                        Outcome::Found((info, attested)) => Outcome::Found(Ok(
                            ContentIdStep::Resolved(ResolvedContentId::Resolver { info, attested }),
                        )),
                        Outcome::NotFound { ttl, .. } => Outcome::NotFound {
                            ttl,
                            reason: ContentIdMiss::Resolver,
                        },
                        Outcome::Unavailable(_) => Outcome::Unavailable(ContentIdMiss::Resolver),
                        Outcome::NotApplicable => Outcome::NotApplicable,
                    }
                }))
            }
            Self::Peers(peers) => Either::Right(peers.lookup()),
        }
    }

    fn retry(
        self,
        _name: &Name,
    ) -> impl std::future::Future<Output = Option<Outcome<ContentIdAnswer, ContentIdMiss>>> + Send
    {
        let retry = match self {
            Self::Catalog(catalog) => Some(retry_catalog(
                catalog.provider.descriptor_fallback.clone(),
                catalog.key,
                catalog.catalog,
            )),
            Self::Resolver(_) | Self::Peers(_) => None,
        };
        async move {
            // A dropped retry (its task ended without reporting) gave no outcome.
            let outcome = match retry?.await.ok()? {
                Ok(info) => match info.ensure_playable() {
                    Ok(()) => {
                        crate::alog!("[ace] resolved content id via catalog");
                        // The retry task already saved it; the resolver indexes it by
                        // provenance.
                        Outcome::Found(Ok(ContentIdStep::Resolved(ResolvedContentId::Catalog(
                            info,
                        ))))
                    }
                    Err(error) => Outcome::Found(Err(crate::ace_provider::start_failure(error))),
                },
                // The retry task already evicted a superseded saved descriptor.
                Err(error) => catalog_error_outcome(Arc::new(error)),
            };
            Some(outcome)
        }
    }

    fn attested(answer: &ContentIdAnswer) -> bool {
        matches!(
            answer,
            Ok(ContentIdStep::Resolved(ResolvedContentId::Resolver {
                attested: true,
                ..
            }))
        )
    }
}

impl<F> ContentIdCatalog<'_, F>
where
    F: std::future::Future<Output = Result<StreamInfo, ResolveError>> + Send + 'static,
{
    async fn lookup(self) -> Outcome<ContentIdAnswer, ContentIdMiss> {
        let Self {
            provider,
            content_id,
            key,
            catalog,
        } = self;
        // The lookup reports to the outage memory from inside the shared fetch, which runs
        // once per real lookup: a start that joins an earlier start's lookup must not report
        // that lookup's failure under its own, later epoch.
        let fallback = provider.descriptor_fallback.clone();
        let catalog = async move {
            let epoch = fallback.outage_epoch();
            let result = catalog.await;
            match &result {
                Err(error) if error.is_catalog_outage() => fallback.note_catalog_outage(epoch),
                _ => fallback.note_catalog_answer(),
            }
            result
        };
        let catalog_error = match provider
            .resolve_cache
            .resolve_with(content_id, catalog)
            .await
        {
            Ok(info) => {
                if let Err(error) = info.ensure_playable() {
                    // A protected catalog answer supersedes the stored descriptor.
                    provider.descriptor_fallback.forget(key);
                    return Outcome::Found(Err(crate::ace_provider::start_failure(error)));
                }
                crate::alog!("[ace] resolved content id via catalog");
                // The resolver indexes and saves it, gated on its provenance.
                return Outcome::Found(Ok(ContentIdStep::Resolved(ResolvedContentId::Catalog(
                    info,
                ))));
            }
            Err(CatalogLookupError::Capacity) => {
                return Outcome::Found(Err(ProviderStartFailure::new(
                    StartFailureKind::Capacity,
                    ProviderError::ResolverBusy(
                        "content-id catalog resolution capacity exceeded".into(),
                    ),
                )));
            }
            Err(CatalogLookupError::Catalog(error)) => error,
        };
        if supersedes_saved_descriptor(&catalog_error) {
            provider.descriptor_fallback.forget(key);
        }
        catalog_error_outcome(catalog_error)
    }
}

/// What a catalog error means for a content-id lookup, in the foreground or in a retry: a
/// definitive refusal or alias, a not-found, or an outage. Only an outage is unavailable.
fn catalog_error_outcome(
    catalog_error: Arc<ResolveError>,
) -> Outcome<ContentIdAnswer, ContentIdMiss> {
    let definitive = match catalog_error.as_ref() {
        // A classified HLS descriptor is not a catalog outage: it must not be
        // reinterpreted as raw-hash peer data, and its signed URL is never cached.
        // A strict loopback stock-engine URL is a typed reference to another selector,
        // never an origin to hand off or fetch (#569).
        ResolveError::HlsOrigin(origin) => match engine_alias::classify(&origin.manifest_url) {
            engine_alias::Classification::Origin => Err(crate::ace_provider::start_failure(
                ResolveError::HlsOrigin(origin.clone()),
            )),
            engine_alias::Classification::Alias(target) => {
                crate::alog!(
                    "[ace] catalog entry is a local engine alias; resolving its {} target",
                    target.kind()
                );
                Ok(ContentIdStep::Alias(target))
            }
            engine_alias::Classification::Refused(reason) => {
                crate::alog!("[ace] local engine alias refused: reason={reason}");
                Err(alias_refusal(ALIAS_UNSUPPORTED))
            }
        },
        ResolveError::Hls(reason) => Err(crate::ace_provider::start_failure(ResolveError::Hls(
            reason,
        ))),
        ResolveError::ProtectedContent => Err(ProviderError::ProtectedContent.into()),
        ResolveError::InvalidProtection => Err(ProviderError::InvalidProtection.into()),
        ResolveError::Transport(reason) => Err(ProviderStartFailure::new(
            StartFailureKind::Resolution(catalog_error.failure_kind()),
            ProviderError::Backend(format!("invalid descriptor metadata: {reason}")),
        )),
        // Stale-if-error: only an unreachable catalog (or one whose every host gave an
        // unusable reply), never a rejected or not-found reply.
        _ if catalog_error.is_catalog_outage() => {
            return Outcome::Unavailable(ContentIdMiss::Catalog(catalog_error))
        }
        _ => {
            return Outcome::NotFound {
                ttl: None,
                reason: ContentIdMiss::Catalog(catalog_error),
            }
        }
    };
    Outcome::Found(definitive)
}

impl ContentIdPeers<'_> {
    async fn lookup(self) -> Outcome<ContentIdAnswer, ContentIdMiss> {
        let Self {
            provider,
            content_id,
            key,
            after_catalog,
        } = self;
        if after_catalog {
            crate::alog!(
                "[ace] catalog resolution failed; trying opted-in raw-hash BEP-9 fallback"
            );
        }
        crate::alog!("[ace] raw-hash content-id fallback: looking up metadata peers");
        let lookup = provider.metadata_transport_via_peers(key).await;
        let Some(bytes) = lookup.outcome else {
            crate::alog!(
                "[ace] raw-hash content-id fallback: no metadata peer responded ({} dialed)",
                lookup.dialed
            );
            return Outcome::Unavailable(ContentIdMiss::NoPeer);
        };
        // Verified bytes decide protection and playability: no other peer can serve different
        // bytes for this key, so these errors end resolution.
        let info = match stream_info_from_transport(&bytes) {
            Ok(info) => info,
            Err(error @ (ResolveError::ProtectedContent | ResolveError::InvalidProtection)) => {
                return Outcome::Found(Err(crate::ace_provider::start_failure(error)))
            }
            // Verified but undecodable: the descriptor itself is bad, not the discovery.
            Err(error) => {
                return Outcome::Found(Err(ProviderStartFailure::new(
                    StartFailureKind::Resolution(error.failure_kind()),
                    ProviderError::Backend(format!("invalid descriptor metadata: {error:?}")),
                )))
            }
        };
        if let Err(error) = info.ensure_playable() {
            return Outcome::Found(Err(crate::ace_provider::start_failure(error)));
        }
        crate::alog!(
            "[ace] resolved raw-hash content id via metadata peer ({} dialed)",
            lookup.dialed
        );
        // A raw transport hash is not catalog authentication: keep the descriptor out of the
        // infohash index (#164).
        provider.peer_resolve_cache.put(content_id, info.clone());
        Outcome::Found(Ok(ContentIdStep::Resolved(ResolvedContentId::Provider(
            info,
        ))))
    }
}

/// The saved catalog descriptors, served only after the catalog fails. A saved descriptor is
/// provider-resolved, never a catalog alias: the infohash index stays fresh-only.
pub(super) struct SavedDescriptors<'a> {
    pub(super) fallback: &'a DescriptorFallback,
    pub(super) key: [u8; 20],
}

impl SavedCopies for SavedDescriptors<'_> {
    type Answer = ContentIdAnswer;
    type Error = ContentIdMiss;

    fn lookup(
        &self,
        _name: &Name,
    ) -> impl std::future::Future<Output = Result<Option<Saved<ContentIdAnswer>>, ContentIdMiss>> + Send
    {
        let (fallback, key) = (self.fallback, self.key);
        async move {
            let Some((info, age)) = fallback.lookup(key).await else {
                return Ok(None);
            };
            info.ensure_playable().map_err(ContentIdMiss::Saved)?;
            Ok(Some(Saved {
                answer: Ok(ContentIdStep::Resolved(ResolvedContentId::Provider(info))),
                age,
            }))
        }
    }
}

/// Why an infohash source gave no answer.
pub(super) enum InfohashMiss {
    Catalog(ResolveError),
    /// The catalog's descriptor derives another infohash.
    Mismatch,
    /// An open resolver gave no usable answer. Resolvers log their own reasons.
    Resolver,
}

/// An infohash answer: a descriptor still to be checked against the name, or a definitive
/// step (an alias to follow, or a refusal).
pub(super) enum InfohashAnswer {
    Descriptor(StreamInfo),
    Step(Result<InfohashStep, ProviderStartFailure>),
}

/// The signed catalog lookup of a bare infohash.
pub(super) struct InfohashCatalog<'a, F> {
    pub(super) provider: &'a AceProvider,
    pub(super) requested: [u8; 20],
    pub(super) catalog: F,
}

/// The bare-infohash sources: the catalog, then the user's open resolvers. Both answers are
/// checked against the requested infohash (`btih:` is self-checking).
pub(super) enum InfohashSource<'a, F> {
    Catalog(InfohashCatalog<'a, F>),
    Resolver(ResolverLookup<'a>),
}

impl<F> Source for InfohashSource<'_, F>
where
    F: std::future::Future<Output = Result<StreamInfo, ResolveError>> + Send,
{
    type Answer = InfohashAnswer;
    type Error = InfohashMiss;

    fn id(&self) -> SourceId {
        match self {
            Self::Catalog(_) => SourceId::CATALOG,
            Self::Resolver(lookup) => lookup.resolver.source_id(),
        }
    }

    fn serves(&self, namespace: Namespace) -> bool {
        match self {
            Self::Catalog(_) => namespace == Namespace::Btih,
            Self::Resolver(lookup) => lookup.resolver.serves(namespace),
        }
    }

    fn trust(&self, _namespace: Namespace) -> Trust {
        Trust::Trusted
    }

    async fn resolve(self, name: &Name) -> Outcome<InfohashAnswer, InfohashMiss> {
        match self {
            Self::Catalog(catalog) => catalog.lookup().await,
            Self::Resolver(lookup) => match lookup.descriptor(name).await {
                Outcome::Found((info, _)) => Outcome::Found(InfohashAnswer::Descriptor(info)),
                Outcome::NotFound { ttl, .. } => Outcome::NotFound {
                    ttl,
                    reason: InfohashMiss::Resolver,
                },
                Outcome::Unavailable(_) => Outcome::Unavailable(InfohashMiss::Resolver),
                Outcome::NotApplicable => Outcome::NotApplicable,
            },
        }
    }
}

impl<F> InfohashCatalog<'_, F>
where
    F: std::future::Future<Output = Result<StreamInfo, ResolveError>> + Send,
{
    async fn lookup(self) -> Outcome<InfohashAnswer, InfohashMiss> {
        let step = match self.catalog.await {
            Ok(info) => return Outcome::Found(InfohashAnswer::Descriptor(info)),
            Err(error @ (ResolveError::ProtectedContent | ResolveError::InvalidProtection)) => {
                Err(crate::ace_provider::start_failure(error))
            }
            // An authenticated HLS descriptor is neither a swarm nor a failure: it has no
            // swarm infohash to bind, so nothing is indexed, cached or cooled down, and the
            // signed URL is handed off per playback exactly as for a content id.
            Err(ResolveError::HlsOrigin(origin)) => {
                match engine_alias::classify(&origin.manifest_url) {
                    engine_alias::Classification::Origin => Err(
                        crate::ace_provider::start_failure(ResolveError::HlsOrigin(origin)),
                    ),
                    engine_alias::Classification::Alias(target) => {
                        crate::alog!(
                                "[ace] catalog infohash entry is a local engine alias; resolving its {} target",
                                target.kind()
                            );
                        Ok(InfohashStep::Alias(target))
                    }
                    engine_alias::Classification::Refused(reason) => {
                        crate::alog!("[ace] local engine alias refused: reason={reason}");
                        self.provider.remember_infohash_failure(self.requested);
                        Err(alias_refusal(ALIAS_UNSUPPORTED))
                    }
                }
            }
            Err(error) if error.is_catalog_outage() => {
                return Outcome::Unavailable(InfohashMiss::Catalog(error))
            }
            Err(error) => {
                return Outcome::NotFound {
                    ttl: None,
                    reason: InfohashMiss::Catalog(error),
                }
            }
        };
        Outcome::Found(InfohashAnswer::Step(step))
    }
}

/// The `btih:` check of a catalog descriptor: it must derive the requested infohash.
pub(super) fn check_infohash(name: &Name, answer: &InfohashAnswer) -> Result<(), InfohashMiss> {
    match answer {
        InfohashAnswer::Descriptor(info) => resolve::record::check_btih(name, Some(info.infohash))
            .map_err(|_| InfohashMiss::Mismatch),
        InfohashAnswer::Step(_) => Ok(()),
    }
}

/// Why a VOD content-id source gave no answer.
pub(super) enum VodMiss {
    Catalog(ResolveError),
    Peers(ProviderError),
    /// An open resolver gave no usable answer. Resolvers log their own reasons.
    Resolver,
}

/// VOD transport bytes, and whether a trusted attestation vouched for them.
pub(super) struct VodBytes {
    pub(super) bytes: Vec<u8>,
    pub(super) attested: bool,
}

impl VodBytes {
    fn plain(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            attested: false,
        }
    }
}

/// The VOD content-id sources: transport bytes from the catalog, an open resolver or
/// metadata peers.
pub(super) enum VodSource<'a, F> {
    Catalog(F),
    Resolver(ResolverLookup<'a>),
    Peers {
        provider: &'a AceProvider,
        key: [u8; 20],
        after_catalog: bool,
    },
}

impl<F> Source for VodSource<'_, F>
where
    F: std::future::Future<Output = Result<Vec<u8>, ResolveError>> + Send,
{
    type Answer = Result<VodBytes, ProviderError>;
    type Error = VodMiss;

    fn id(&self) -> SourceId {
        match self {
            Self::Catalog(_) => SourceId::CATALOG,
            Self::Resolver(lookup) => lookup.resolver.source_id(),
            Self::Peers { .. } => SourceId::PEER,
        }
    }

    fn serves(&self, namespace: Namespace) -> bool {
        match self {
            Self::Resolver(lookup) => lookup.resolver.serves(namespace),
            _ => namespace == Namespace::AceStream,
        }
    }

    fn trust(&self, namespace: Namespace) -> Trust {
        match self {
            Self::Resolver(lookup) => lookup.resolver.trust(namespace),
            _ => Trust::Trusted,
        }
    }

    fn attested(answer: &Self::Answer) -> bool {
        matches!(answer, Ok(VodBytes { attested: true, .. }))
    }

    async fn resolve(self, name: &Name) -> Outcome<Self::Answer, VodMiss> {
        match self {
            // The payload already passed the acceptance rules; one that is not a playable
            // VOD descriptor is a misbehaving answer (spec §5.7): unavailable, so the chain
            // goes on to the catalog or the next resolver instead of ending the start.
            Self::Resolver(lookup) => match lookup.resolver.resolve(lookup.resolvers, name).await {
                Outcome::Found(answer) => {
                    match vod_info_from_transport(&answer.payload) {
                        Ok(info) if info.ensure_playable().is_ok() => {}
                        _ => {
                            crate::alog!(
                                "[resolver] accepted payload did not decode as playable VOD"
                            );
                            return Outcome::Unavailable(VodMiss::Resolver);
                        }
                    }
                    Outcome::Found(Ok(VodBytes {
                        attested: answer.vouch.is_attested(),
                        bytes: answer.payload,
                    }))
                }
                Outcome::NotFound { ttl, .. } => Outcome::NotFound {
                    ttl,
                    reason: VodMiss::Resolver,
                },
                Outcome::Unavailable(_) => Outcome::Unavailable(VodMiss::Resolver),
                Outcome::NotApplicable => Outcome::NotApplicable,
            },
            Self::Catalog(catalog) => match catalog.await {
                Ok(bytes) => Outcome::Found(Ok(VodBytes::plain(bytes))),
                Err(
                    error @ (ResolveError::ProtectedContent
                    | ResolveError::InvalidProtection
                    | ResolveError::Transport(_)),
                ) => Outcome::Found(Err(crate::ace_provider::provider_error(error))),
                Err(error) if error.is_catalog_outage() => {
                    Outcome::Unavailable(VodMiss::Catalog(error))
                }
                Err(error) => Outcome::NotFound {
                    ttl: None,
                    reason: VodMiss::Catalog(error),
                },
            },
            Self::Peers {
                provider,
                key,
                after_catalog,
            } => {
                if after_catalog {
                    crate::alog!(
                            "[ace] VOD catalog resolution failed; trying opted-in raw-hash BEP-9 fallback"
                        );
                }
                match provider.vod_transport_via_peers(key).await {
                    Ok(bytes) => Outcome::Found(Ok(VodBytes::plain(bytes))),
                    Err(error) => Outcome::Unavailable(VodMiss::Peers(error)),
                }
            }
        }
    }
}
