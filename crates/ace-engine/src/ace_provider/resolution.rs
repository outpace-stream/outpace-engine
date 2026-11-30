use super::catalog_outage::{Remembered, RETRY_BUDGET};
use super::descriptor_fallback::DescriptorFallback;
use super::engine_alias::{self, AliasTarget};
use super::*;

/// One content-id resolution step: a resolved descriptor, or a catalog local engine alias
/// still to be followed (#569).
enum ContentIdStep {
    Resolved(ResolvedContentId),
    Alias(AliasTarget),
}

/// One bare-infohash resolution step: a verified descriptor bound to the requested hash, or
/// a catalog local engine alias still to be followed (#569).
enum InfohashStep {
    Resolved(StreamInfo),
    Alias(AliasTarget),
}

const ALIAS_UNSUPPORTED: &str = "catalog entry names a local engine alias in an unsupported form";
const ALIAS_CHAINED: &str =
    "catalog entry names a local engine alias whose target is another alias";
const ALIAS_SELF: &str = "catalog entry names a local engine alias that refers to itself";
const ALIAS_TARGET_UNVERIFIED: &str =
    "catalog entry names a local engine alias whose infohash has no verified descriptor";

fn alias_refusal(message: &'static str) -> ProviderStartFailure {
    ProviderStartFailure::new(
        StartFailureKind::Resolution(ace_swarm::resolve::ResolveFailureKind::InvalidDescriptor),
        ProviderError::Unresolvable(message.into()),
    )
}

/// Infohash failure texts name the infohash and suggest opening it by content id; an alias
/// target is neither the user's selector nor theirs to reopen. Keep the typed cause only.
fn alias_target_failure(failure: ProviderStartFailure) -> ProviderStartFailure {
    let error = match failure.error {
        ProviderError::Unresolvable(_) => {
            ProviderError::Unresolvable(ALIAS_TARGET_UNVERIFIED.into())
        }
        ProviderError::UnresolvableNetwork(_) => {
            ProviderError::UnresolvableNetwork(ALIAS_TARGET_UNVERIFIED.into())
        }
        ProviderError::Backend(_) => ProviderError::Backend(ALIAS_TARGET_UNVERIFIED.into()),
        other => other,
    };
    ProviderStartFailure::new(failure.kind, error)
}

/// An authenticated catalog answer that is not a playable swarm supersedes the saved
/// descriptor.
fn supersedes_saved_descriptor(error: &ResolveError) -> bool {
    matches!(
        error,
        ResolveError::HlsOrigin(_)
            | ResolveError::Hls(_)
            | ResolveError::ProtectedContent
            | ResolveError::InvalidProtection
            | ResolveError::Transport(_)
    )
}

/// Retry the catalog for `key`, whose start has a saved descriptor, during a remembered outage
/// (#611). The retry runs as a store task bounded by the catalog lookup deadline. A fresh
/// playable descriptor replaces the saved one and is also sent back, so a start still waiting
/// can use it; a definitive answer evicts the saved one; any answer ends the outage.
fn retry_catalog(
    fallback: DescriptorFallback,
    key: [u8; 20],
    catalog: impl std::future::Future<Output = Result<StreamInfo, ResolveError>> + Send + 'static,
) -> tokio::sync::oneshot::Receiver<StreamInfo> {
    let (fresh, received) = tokio::sync::oneshot::channel();
    let epoch = fallback.outage_epoch();
    // Tests script the catalog per task; carry that script into the retry's own task.
    #[cfg(test)]
    let catalog = {
        let scripted = CATALOG_FETCH.try_with(Arc::clone).ok();
        async move {
            match scripted {
                Some(fetch) => CATALOG_FETCH.scope(fetch, catalog).await,
                None => catalog.await,
            }
        }
    };
    let store = fallback.clone();
    fallback.spawn_task(Box::pin(async move {
        match catalog.await {
            Ok(info) => {
                store.note_catalog_answer();
                if info.ensure_playable().is_ok() {
                    store.record(key, &info);
                    let _ = fresh.send(info);
                } else {
                    store.forget(key);
                }
            }
            Err(error) if error.is_catalog_outage() => store.note_catalog_outage(epoch),
            Err(error) => {
                store.note_catalog_answer();
                if supersedes_saved_descriptor(&error) {
                    store.forget(key);
                }
            }
        }
    }));
    received
}

fn log_saved_descriptor(age: Duration) {
    crate::alog!(
        "[resolve] catalog unreachable; using the last-known-good descriptor stored {}m ago",
        age.as_secs() / 60
    );
}

/// The signed catalog lookup for one content id, as one named future type. Every production
/// caller passes this, so the large generic content-id resolver is instantiated once.
async fn catalog_lookup(content_id: String) -> Result<StreamInfo, ResolveError> {
    catalog_live_info(&content_id).await
}

impl AceProvider {
    pub(super) async fn resolve_content_id_prepared(
        &self,
        cid: &str,
    ) -> Result<ResolvedContentId, ProviderError> {
        self.resolve_content_id_prepared_with_catalog(cid, catalog_lookup(cid.to_owned()))
            .await
    }

    #[cfg(test)]
    pub(super) async fn resolve_content_id_with_catalog(
        &self,
        content_id: &str,
        catalog: impl std::future::Future<Output = Result<StreamInfo, ResolveError>> + Send + 'static,
    ) -> Result<StreamInfo, ProviderError> {
        self.resolve_content_id_prepared_with_catalog(content_id, catalog)
            .await
            .map(ResolvedContentId::into_info)
    }

    async fn resolve_content_id_prepared_with_catalog(
        &self,
        content_id: &str,
        catalog: impl std::future::Future<Output = Result<StreamInfo, ResolveError>> + Send + 'static,
    ) -> Result<ResolvedContentId, ProviderError> {
        self.resolve_content_id_prepared_with_catalog_classified(content_id, catalog)
            .await
            .map_err(|failure| failure.error)
    }

    /// Resolve a content-id to a [`StreamInfo`] by fetching its `AceStreamTransport` metadata
    /// from the signed catalog path or this daemon's own broadcast registry. With explicit
    /// opt-in, BEP-9 peers can resolve raw wrapped-transport hashes (cached with a TTL).
    /// Only a signed-catalog result is recorded in the
    /// infohash index; a BEP-9 result goes to `peer_resolve_cache` and never makes its infohash
    /// openable (#164).
    ///
    /// A signed catalog answer that names the broadcaster's own local engine is followed one
    /// hop to the selector it names ([`engine_alias`]); the alias URL is never fetched.
    fn resolve_content_id_prepared_with_catalog_classified<'a>(
        &'a self,
        content_id: &'a str,
        catalog: impl std::future::Future<Output = Result<StreamInfo, ResolveError>> + Send + 'static,
    ) -> impl std::future::Future<Output = Result<ResolvedContentId, ProviderStartFailure>> + Send + 'a
    {
        // A combinator, not an `async fn`: the state is either the step or the follow-up,
        // so content-id futures keep the size they had before aliases (an `async fn` would
        // also keep `catalog`, or the step twice, in its own frame).
        use futures::FutureExt;
        self.resolve_content_id_step(content_id, catalog)
            .then(move |step| async move {
                match step? {
                    ContentIdStep::Resolved(resolved) => Ok(resolved),
                    // Boxed: only an alias pays for the second resolver frame.
                    ContentIdStep::Alias(target) => {
                        Box::pin(self.follow_engine_alias(content_id, target)).await
                    }
                }
            })
    }

    /// Resolve a local engine alias target through the normal resolver, once. Nothing about
    /// the alias is cached: the target lands in the usual infohash index or catalog cache, and
    /// the requested content id or infohash keeps its session key upstream.
    async fn follow_engine_alias(
        &self,
        requested: &str,
        target: AliasTarget,
    ) -> Result<ResolvedContentId, ProviderStartFailure> {
        if hex20(requested).is_ok_and(|requested| requested == *target.bytes()) {
            crate::alog!("[ace] local engine alias refused: reason=self_reference");
            return Err(alias_refusal(ALIAS_SELF));
        }
        let target_hex = infohash_hex(target.bytes());
        match target {
            AliasTarget::Infohash(_) => match self
                .resolve_infohash_step(&target_hex, catalog_infohash_info(&target_hex))
                .await
                .map_err(alias_target_failure)?
            {
                InfohashStep::Resolved(info) => Ok(ResolvedContentId::Catalog(info)),
                InfohashStep::Alias(_) => {
                    crate::alog!("[ace] local engine alias refused: reason=chained");
                    Err(alias_refusal(ALIAS_CHAINED))
                }
            },
            AliasTarget::ContentId(_) => {
                let catalog = catalog_lookup(target_hex.clone());
                match self.resolve_content_id_step(&target_hex, catalog).await? {
                    ContentIdStep::Resolved(resolved) => Ok(resolved),
                    ContentIdStep::Alias(_) => {
                        crate::alog!("[ace] local engine alias refused: reason=chained");
                        Err(alias_refusal(ALIAS_CHAINED))
                    }
                }
            }
        }
    }

    async fn resolve_content_id_step(
        &self,
        content_id: &str,
        catalog: impl std::future::Future<Output = Result<StreamInfo, ResolveError>> + Send + 'static,
    ) -> Result<ContentIdStep, ProviderStartFailure> {
        if let Some(info) = self
            .resolve_cache
            .get(content_id)
            .filter(|_| !self.peer_policy.is_private())
        {
            info.ensure_playable().map_err(ProviderStartFailure::from)?;
            // Re-record: the bounded infohash index may have evicted it since (#164).
            self.infohash_index.put(info.clone());
            return Ok(ContentIdStep::Resolved(ResolvedContentId::Catalog(info)));
        }
        let key = hex20(content_id).map_err(|_| {
            ProviderStartFailure::new(
                StartFailureKind::Resolution(
                    ace_swarm::resolve::ResolveFailureKind::InvalidSelector,
                ),
                ProviderError::Backend("bad content-id".into()),
            )
        })?;
        if let Some(bytes) = self.seed_registry.broadcast_transport_for_content_id(&key) {
            let info = stream_info_from_transport(&bytes).map_err(ProviderStartFailure::from)?;
            info.ensure_playable().map_err(ProviderStartFailure::from)?;
            return Ok(ContentIdStep::Resolved(ResolvedContentId::Provider(info)));
        }
        if self.bep9_content_id_fallback {
            if let Some(info) = self.peer_resolve_cache.get(content_id) {
                info.ensure_playable().map_err(ProviderStartFailure::from)?;
                return Ok(ContentIdStep::Resolved(ResolvedContentId::Provider(info)));
            }
        }

        if self.peer_policy.is_private() {
            if !self.bep9_content_id_fallback {
                return Err(ProviderStartFailure::new(
                    StartFailureKind::Resolution(
                        ace_swarm::resolve::ResolveFailureKind::SafetyRefusal,
                    ),
                    ProviderError::Unresolvable("catalog_disabled_in_private_mode".into()),
                ));
            }
        } else {
            // The catalog was just found down for some id: start from the saved descriptor
            // rather than wait through every catalog host again (#611). Once per backoff
            // window a start retries the catalog and waits briefly for it, so a recovered
            // catalog serves it fresh data. An id with nothing saved asks the catalog below.
            // The saved copy is read before a retry is claimed: a start cancelled while
            // reading it must not hold the claim.
            if self.descriptor_fallback.catalog_outage_remembered() {
                if let Some((saved, age)) = self.saved_descriptor(key).await? {
                    // `No` here means the outage was forgotten meanwhile: ask the catalog in
                    // the foreground below.
                    let claim = self.descriptor_fallback.catalog_outage();
                    if claim != Remembered::No {
                        if claim == Remembered::RetryDue {
                            let retry =
                                retry_catalog(self.descriptor_fallback.clone(), key, catalog);
                            if let Ok(Ok(info)) = tokio::time::timeout(RETRY_BUDGET, retry).await {
                                crate::alog!("[ace] resolved content id via catalog");
                                self.infohash_index.put(info.clone());
                                return Ok(ContentIdStep::Resolved(ResolvedContentId::Catalog(
                                    info,
                                )));
                            }
                        }
                        log_saved_descriptor(age);
                        return Ok(ContentIdStep::Resolved(ResolvedContentId::Provider(saved)));
                    }
                }
                // Nothing saved: the foreground lookup below reports to the outage memory.
            }
            // The lookup reports to the outage memory from inside the shared fetch, which runs
            // once per real lookup: a start that joins an earlier start's lookup must not
            // report that lookup's failure under its own, later epoch.
            let fallback = self.descriptor_fallback.clone();
            let catalog = async move {
                let epoch = fallback.outage_epoch();
                let result = catalog.await;
                match &result {
                    Err(error) if error.is_catalog_outage() => fallback.note_catalog_outage(epoch),
                    _ => fallback.note_catalog_answer(),
                }
                result
            };
            let catalog_result = self.resolve_cache.resolve_with(content_id, catalog).await;
            let catalog_error = match catalog_result {
                Ok(info) => {
                    if let Err(error) = info.ensure_playable() {
                        // A protected catalog answer supersedes the stored descriptor.
                        self.descriptor_fallback.forget(key);
                        return Err(ProviderStartFailure::from(error));
                    }
                    crate::alog!("[ace] resolved content id via catalog");
                    self.infohash_index.put(info.clone());
                    // A fresh result always replaces the stored one: live infohashes rotate.
                    self.descriptor_fallback.record(key, &info);
                    return Ok(ContentIdStep::Resolved(ResolvedContentId::Catalog(info)));
                }
                Err(CatalogLookupError::Capacity) => {
                    return Err(ProviderStartFailure::new(
                        StartFailureKind::Capacity,
                        ProviderError::ResolverBusy(
                            "content-id catalog resolution capacity exceeded".into(),
                        ),
                    ));
                }
                Err(CatalogLookupError::Catalog(error)) => error,
            };
            if supersedes_saved_descriptor(&catalog_error) {
                self.descriptor_fallback.forget(key);
            }
            match catalog_error.as_ref() {
                // A classified HLS descriptor is not a catalog outage: it must not be
                // reinterpreted as raw-hash peer data, and its signed URL is never cached.
                // A strict loopback stock-engine URL is a typed reference to another selector,
                // never an origin to hand off or fetch (#569).
                ResolveError::HlsOrigin(origin) => {
                    return match engine_alias::classify(&origin.manifest_url) {
                        engine_alias::Classification::Origin => {
                            Err(ResolveError::HlsOrigin(origin.clone()).into())
                        }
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
                    };
                }
                ResolveError::Hls(reason) => return Err(ResolveError::Hls(reason).into()),
                ResolveError::ProtectedContent => {
                    return Err(ProviderError::ProtectedContent.into())
                }
                ResolveError::InvalidProtection => {
                    return Err(ProviderError::InvalidProtection.into())
                }
                ResolveError::Transport(reason) => {
                    return Err(ProviderStartFailure::new(
                        StartFailureKind::Resolution(catalog_error.failure_kind()),
                        ProviderError::Backend(format!("invalid descriptor metadata: {reason}")),
                    ));
                }
                _ => {}
            }
            // Stale-if-error: only an unreachable catalog (or one whose every host gave an
            // unusable reply), never a rejected or not-found reply. It comes before the opted-in
            // BEP-9 fallback: the stored copy is a catalog-authenticated descriptor.
            if catalog_error.is_catalog_outage() {
                if let Some(info) = self.stored_descriptor(key).await? {
                    return Ok(ContentIdStep::Resolved(ResolvedContentId::Provider(info)));
                }
            }
            if !self.bep9_content_id_fallback {
                return Err(ProviderStartFailure::new(
                    StartFailureKind::Resolution(catalog_error.failure_kind()),
                    disabled_content_id_fallback(&catalog_error),
                ));
            }
            crate::alog!(
                "[ace] catalog resolution failed; trying opted-in raw-hash BEP-9 fallback"
            );
        }

        crate::alog!("[ace] raw-hash content-id fallback: looking up metadata peers");
        let lookup = self.metadata_transport_via_peers(key).await;
        let Some(bytes) = lookup.outcome else {
            crate::alog!(
                "[ace] raw-hash content-id fallback: no metadata peer responded ({} dialed)",
                lookup.dialed
            );
            return Err(no_metadata_peer());
        };
        // Verified bytes decide protection and playability: no other peer can serve different
        // bytes for this key, so these errors end resolution.
        let info = match stream_info_from_transport(&bytes) {
            Ok(info) => info,
            Err(error @ (ResolveError::ProtectedContent | ResolveError::InvalidProtection)) => {
                return Err(ProviderStartFailure::from(error))
            }
            // Verified but undecodable: the descriptor itself is bad, not the discovery.
            Err(error) => {
                return Err(ProviderStartFailure::new(
                    StartFailureKind::Resolution(error.failure_kind()),
                    ProviderError::Backend(format!("invalid descriptor metadata: {error:?}")),
                ))
            }
        };
        info.ensure_playable().map_err(ProviderStartFailure::from)?;
        crate::alog!(
            "[ace] resolved raw-hash content id via metadata peer ({} dialed)",
            lookup.dialed
        );
        // A raw transport hash is not catalog authentication: keep the descriptor out of the
        // infohash index (#164).
        self.peer_resolve_cache.put(content_id, info.clone());
        Ok(ContentIdStep::Resolved(ResolvedContentId::Provider(info)))
    }

    /// The stored last-known-good descriptor for a content id whose catalog is unreachable.
    /// It is provider-resolved, never a catalog alias: the infohash index stays fresh-only.
    async fn stored_descriptor(
        &self,
        key: [u8; 20],
    ) -> Result<Option<StreamInfo>, ProviderStartFailure> {
        Ok(self.saved_descriptor(key).await?.map(|(info, age)| {
            log_saved_descriptor(age);
            info
        }))
    }

    /// The playable stored descriptor for `key` and its age, without logging its use.
    async fn saved_descriptor(
        &self,
        key: [u8; 20],
    ) -> Result<Option<(StreamInfo, Duration)>, ProviderStartFailure> {
        let Some((info, age)) = self.descriptor_fallback.lookup(key).await else {
            return Ok(None);
        };
        info.ensure_playable().map_err(ProviderStartFailure::from)?;
        Ok(Some((info, age)))
    }

    /// Resolve a live `id` to a verified [`StreamInfo`]: the single resolver behind every live
    /// entry point (native `/streams`, compat `/ace/getstream` + `/ace/manifest.m3u8`, and
    /// `outpace play`). See #164.
    ///
    /// - `cid:<40hex>`: local broadcast or signed catalog; raw-hash BEP-9 peers require opt-in
    ///   ([`Self::resolve_content_id`]).
    /// - a transport-url id: fetched under the SSRF guard; not recorded in the infohash index.
    /// - a bare 40-hex infohash: own broadcast, verified index, then authenticated catalog
    ///   lookup with strict requested-hash binding. Unavailable metadata fails closed;
    ///   BEP-9 and transport-url descriptors never qualify for this index.
    ///
    /// Every signed-catalog content-id descriptor resolved here is recorded in the infohash
    /// index, so the stream can later be opened by its infohash too (BEP-9 results are not). outpace never guesses live geometry.
    #[cfg(test)]
    pub(super) async fn resolve_live_info(&self, id: &str) -> Result<StreamInfo, ProviderError> {
        self.resolve_live_info_classified(id)
            .await
            .map_err(|failure| failure.error)
    }

    pub(super) async fn resolve_live_info_classified(
        &self,
        id: &str,
    ) -> Result<StreamInfo, ProviderStartFailure> {
        if id.starts_with("local:") {
            return match self.local_descriptors.get(id) {
                Some(crate::local_descriptors::LocalDescriptor::Live(info)) => Ok(info.clone()),
                Some(_) => Err(ProviderError::Unresolvable(
                    "local_descriptor_is_not_live".into(),
                )),
                None => Err(ProviderError::Unresolvable(
                    "local_descriptor_unknown".into(),
                )),
            }
            .map_err(|error| {
                ProviderStartFailure::new(
                    StartFailureKind::Resolution(
                        ace_swarm::resolve::ResolveFailureKind::InvalidSelector,
                    ),
                    error,
                )
            });
        }

        if let Some(content_id) = id.strip_prefix("cid:") {
            return self
                .resolve_content_id_prepared_with_catalog_classified(
                    content_id,
                    catalog_lookup(content_id.to_owned()),
                )
                .await
                .map(ResolvedContentId::into_info);
        }
        if let Some(url) = crate::transport_url::decode_transport_url(id) {
            if self.peer_policy.is_private() {
                return Err(ProviderStartFailure::new(
                    StartFailureKind::Resolution(
                        ace_swarm::resolve::ResolveFailureKind::SafetyRefusal,
                    ),
                    ProviderError::Unresolvable(
                        "remote_descriptor_disabled_in_private_mode".into(),
                    ),
                ));
            }
            if let Some(info) = self.peer_resolve_cache.get(id) {
                return Ok(info);
            }
            // Not recorded in the index: a transport URL is caller-supplied, and the index is
            // shared state whose trackers the infohash does not bind (#164).
            return stream_info_from_transport_url(&url).await.map_err(|error| {
                let kind = StartFailureKind::Resolution(error.failure_kind());
                let legacy = match error {
                    ResolveError::ProtectedContent
                    | ResolveError::InvalidProtection
                    | ResolveError::HlsOrigin(_)
                    | ResolveError::Hls(_) => ProviderError::from(error),
                    other => ProviderError::Backend(format!("transport url: {other:?}")),
                };
                ProviderStartFailure::new(kind, legacy)
            });
        }
        if is_bare_hex40(id) {
            return self
                .resolve_infohash_with_catalog_classified(id, catalog_infohash_info(id))
                .await;
        }
        Err(ProviderStartFailure::new(
            StartFailureKind::Resolution(ace_swarm::resolve::ResolveFailureKind::InvalidSelector),
            ProviderError::Backend(
                "id must be a 40-hex infohash, cid:<40hex>, or a transport-url id".into(),
            ),
        ))
    }

    /// The verified live descriptor for a bare 40-hex infohash, or
    /// [`ProviderError::Unresolvable`] with a user-facing reason. Offline and synchronous, so
    /// local metadata can take precedence over asynchronous catalog lookup.
    ///
    /// A broadcast this daemon originates wins: its transport is self-minted. Otherwise the
    /// shared index serves a descriptor resolved through the signed catalog. BEP-9 and
    /// transport-url descriptors are never in the index: neither binds the descriptor's
    /// trackers to the infohash (#164).
    pub(super) fn verified_info_for_infohash(&self, id: &str) -> Result<StreamInfo, ProviderError> {
        let infohash = hex20(id).map_err(|_| ProviderError::Backend("bad infohash".into()))?;
        // Decoding recomputes the infohash from the minted bytes.
        if let Some(transport) = self
            .seed_registry
            .broadcast_transport_for_infohash(&infohash)
        {
            if let Ok(info) = stream_info_from_transport(&transport) {
                if info.infohash == infohash {
                    return Ok(info);
                }
            }
        }
        if let Some(info) = self
            .infohash_index
            .get(&infohash)
            .filter(|_| !self.peer_policy.is_private())
        {
            return Ok(info);
        }
        Err(ProviderError::Unresolvable(unresolved_infohash_message(id)))
    }

    #[cfg(test)]
    pub(super) async fn resolve_infohash_with_catalog(
        &self,
        id: &str,
        catalog: impl std::future::Future<Output = Result<StreamInfo, ResolveError>> + Send,
    ) -> Result<StreamInfo, ProviderError> {
        self.resolve_infohash_with_catalog_classified(id, catalog)
            .await
            .map_err(|failure| failure.error)
    }

    /// Resolve a bare infohash: own broadcast, verified index, then the authenticated catalog
    /// bound to the requested hash. A catalog answer that is an HLS origin is handed off like a
    /// content id's, and one naming the broadcaster's own local engine is followed one hop
    /// ([`engine_alias`]). The catalog is only asked when the index cannot answer, so ordinary
    /// swarms pay no extra lookup (#569).
    pub(super) fn resolve_infohash_with_catalog_classified<'a>(
        &'a self,
        id: &'a str,
        catalog: impl std::future::Future<Output = Result<StreamInfo, ResolveError>> + Send + 'a,
    ) -> impl std::future::Future<Output = Result<StreamInfo, ProviderStartFailure>> + Send + 'a
    {
        // A combinator for the same reason as the content-id resolver: only an alias pays for
        // the boxed second resolver frame.
        use futures::FutureExt;
        self.resolve_infohash_step(id, catalog)
            .then(move |step| async move {
                match step? {
                    InfohashStep::Resolved(info) => Ok(info),
                    // A refused or failed alias cools the requested infohash down like any
                    // failed lookup, so a chained or self-referencing entry is not re-asked on
                    // every start.
                    InfohashStep::Alias(target) => Box::pin(self.follow_engine_alias(id, target))
                        .await
                        .map(ResolvedContentId::into_info)
                        .inspect_err(|_| {
                            if let Ok(requested) = hex20(id) {
                                self.remember_infohash_failure(requested);
                            }
                        }),
                }
            })
    }

    async fn resolve_infohash_step(
        &self,
        id: &str,
        catalog: impl std::future::Future<Output = Result<StreamInfo, ResolveError>>,
    ) -> Result<InfohashStep, ProviderStartFailure> {
        let requested = hex20(id).map_err(|_| {
            ProviderStartFailure::new(
                StartFailureKind::Resolution(
                    ace_swarm::resolve::ResolveFailureKind::InvalidSelector,
                ),
                ProviderError::Backend("bad infohash".into()),
            )
        })?;
        if let Ok(info) = self.verified_info_for_infohash(id) {
            return Ok(InfohashStep::Resolved(info));
        }
        if self.peer_policy.is_private() {
            return Err(ProviderStartFailure::new(
                StartFailureKind::Resolution(ace_swarm::resolve::ResolveFailureKind::SafetyRefusal),
                ProviderError::Unresolvable("catalog_disabled_in_private_mode".into()),
            ));
        }
        if self
            .infohash_failures
            .lock()
            .unwrap()
            .iter()
            .any(|(key, at)| *key == requested && at.elapsed() < INFOHASH_FAILURE_TTL)
        {
            return Err(ProviderStartFailure::new(
                StartFailureKind::Cooldown,
                ProviderError::Unresolvable(format!(
                    "{} Recent catalog lookup failed; retry shortly.",
                    unresolved_infohash_message(id)
                )),
            ));
        }
        let info = match catalog.await {
            Ok(info) => info,
            Err(error @ (ResolveError::ProtectedContent | ResolveError::InvalidProtection)) => {
                return Err(ProviderStartFailure::from(error))
            }
            // An authenticated HLS descriptor is neither a swarm nor a failure: it has no
            // swarm infohash to bind, so nothing is indexed, cached or cooled down, and the
            // signed URL is handed off per playback exactly as for a content id.
            Err(ResolveError::HlsOrigin(origin)) => {
                return match engine_alias::classify(&origin.manifest_url) {
                    engine_alias::Classification::Origin => {
                        Err(ResolveError::HlsOrigin(origin).into())
                    }
                    engine_alias::Classification::Alias(target) => {
                        crate::alog!(
                            "[ace] catalog infohash entry is a local engine alias; resolving its {} target",
                            target.kind()
                        );
                        Ok(InfohashStep::Alias(target))
                    }
                    engine_alias::Classification::Refused(reason) => {
                        crate::alog!("[ace] local engine alias refused: reason={reason}");
                        self.remember_infohash_failure(requested);
                        Err(alias_refusal(ALIAS_UNSUPPORTED))
                    }
                };
            }
            Err(error) => {
                self.remember_infohash_failure(requested);
                let kind = error.failure_kind();
                let reason = format!(
                    "{} Catalog lookup failed: {error:?}",
                    unresolved_infohash_message(id)
                );
                // An unreachable catalog keeps the `Unresolvable` statuses and message, but
                // native clients see `network` rather than a refusal of the id.
                let error = if kind == ace_swarm::resolve::ResolveFailureKind::Network {
                    ProviderError::UnresolvableNetwork(reason)
                } else {
                    ProviderError::Unresolvable(reason)
                };
                return Err(ProviderStartFailure::new(
                    StartFailureKind::Resolution(kind),
                    error,
                ));
            }
        };
        if info.infohash != requested {
            self.remember_infohash_failure(requested);
            return Err(ProviderStartFailure::new(
                StartFailureKind::Resolution(
                    ace_swarm::resolve::ResolveFailureKind::RejectedMetadata,
                ),
                ProviderError::Unresolvable(
                    "catalog descriptor does not match the requested infohash".into(),
                ),
            ));
        }
        self.infohash_index.put(info.clone());
        crate::alog!("[ace] resolved infohash via authenticated catalog");
        Ok(InfohashStep::Resolved(info))
    }

    pub(super) fn remember_infohash_failure(&self, requested: [u8; 20]) {
        let mut failures = self.infohash_failures.lock().unwrap();
        failures.retain(|(key, at)| *key != requested && at.elapsed() < INFOHASH_FAILURE_TTL);
        if failures.len() >= INFOHASH_FAILURE_CAPACITY {
            failures.pop_front();
        }
        failures.push_back((requested, Instant::now()));
    }

    #[cfg(test)]
    pub(crate) fn cache_infohash_failure_for_test(&self, id: &str) {
        self.remember_infohash_failure(hex20(id).expect("synthetic infohash"));
    }

    /// Resolve `id` to a torrent handle for opening verified byte ranges. Multi-file VOD
    /// requires file selection at the playback boundary. A live id or one without a VOD
    /// descriptor (such as a bare infohash) returns an error. Peer discovery and downloading
    /// are deferred to [`AceVodContent::open_range`], so a seek fetches only its covering pieces.
    pub(super) async fn resolve_vod_inner(
        &self,
        id: &str,
    ) -> Result<Box<dyn VodContent>, ProviderError> {
        self.resolve_vod_inner_with_catalog(
            id,
            catalog_transport_bytes(id.strip_prefix("cid:").unwrap_or_default()),
        )
        .await
    }

    pub(super) async fn resolve_vod_inner_with_catalog(
        &self,
        id: &str,
        catalog: impl std::future::Future<Output = Result<Vec<u8>, ResolveError>>,
    ) -> Result<Box<dyn VodContent>, ProviderError> {
        let info = self.resolve_vod_info_with_catalog(id, catalog).await?;
        info.ensure_playable().map_err(ProviderError::from)?;
        let infohash = info.infohash;
        let piece_length = info.piece_length;
        let chunk_length = info.chunk_length;
        let store = self.seed_registry.lease_store(infohash, || {
            build_piece_store(
                piece_length,
                chunk_length,
                self.seed_store_bytes,
                // VOD keeps downloaded pieces for range serving — byte-only, no age bound.
                None,
                self.cache_type,
                &self.cache_dir,
                &infohash,
            )
        });
        // A multi-file torrent is never served whole: its free-space check runs per selected
        // file, over that file's covering pieces only (`AceVodContent::prepare_file`).
        let file_preflight = match &info.files {
            Some(files) => Some(super::vod::FilePreflight::new(
                files.len(),
                self.cache_dir.clone(),
                self.vod_disk_reserve,
            )),
            None => {
                self.check_vod_disk_space(&store.0, info.total_length, info.chunk_length)
                    .await?;
                None
            }
        };
        Ok(Box::new(AceVodContent {
            file_preflight,
            peer_policy: self.peer_policy.clone(),
            info,
            bootstrap_peers: self.bootstrap_peers.clone(),
            announce_peer_port: self.announce_peer_port.clone(),
            store,
            peers: Arc::new(tokio::sync::Mutex::new(None)),
            range_lock: Arc::new(tokio::sync::Mutex::new(())),
            no_space: Default::default(),
        }))
    }

    /// Refuse a VOD whose pieces would not fit in the disk cache (#485). Runs once per
    /// resolution: one free-space query, never on the piece path. Memory-backed stores write
    /// nothing to disk and skip it; bytes the store already holds for this content need no new
    /// space. Dropping the caller's lease on refusal releases a store created for this start.
    async fn check_vod_disk_space(
        &self,
        store: &Arc<tokio::sync::Mutex<PieceStore>>,
        total: u64,
        chunk_length: u64,
    ) -> Result<(), ProviderError> {
        let (budget, held) = {
            let guard = store.lock().await;
            if !guard.is_disk_backed() {
                return Ok(());
            }
            (guard.max_bytes(), guard.retained_bytes())
        };
        let dir = self.cache_dir.clone();
        let available =
            tokio::task::spawn_blocking(move || crate::disk_space::available_bytes(&dir))
                .await
                .ok()
                .flatten();
        crate::disk_space::check_fit(
            total,
            budget,
            held,
            chunk_length,
            available,
            self.vod_disk_reserve,
        )
        .map_err(|no_space| {
            crate::alog!(
                "[vod] start refused: code=no_space required={} available={}",
                no_space.required,
                no_space.available
            );
            ProviderError::NoSpace(no_space.message())
        })
    }

    /// Fetch the VOD transport descriptor for `id` and decode it into a [`VodInfo`]. Accepts a
    /// `cid:<40hex>` content-id (local broadcast or catalog; raw-hash peers require opt-in)
    /// or a transport-url id; a
    /// bare infohash is rejected (it carries no descriptor / piece hashes).
    pub(super) async fn resolve_vod_info_with_catalog(
        &self,
        id: &str,
        catalog: impl std::future::Future<Output = Result<Vec<u8>, ResolveError>>,
    ) -> Result<VodInfo, ProviderError> {
        if id.starts_with("local:") {
            return match self.local_descriptors.get(id) {
                Some(crate::local_descriptors::LocalDescriptor::Vod(info)) => Ok(info.clone()),
                Some(_) => Err(ProviderError::Unresolvable(
                    "local_descriptor_is_not_vod".into(),
                )),
                None => Err(ProviderError::Unresolvable(
                    "local_descriptor_unknown".into(),
                )),
            };
        }
        let bytes = if let Some(content_id) = id.strip_prefix("cid:") {
            let key =
                hex20(content_id).map_err(|_| ProviderError::Backend("bad content-id".into()))?;
            self.content_id_transport_with_catalog(key, catalog).await?
        } else if let Some(url) = crate::transport_url::decode_transport_url(id) {
            if self.peer_policy.is_private() {
                return Err(ProviderError::Unresolvable(
                    "remote_descriptor_disabled_in_private_mode".into(),
                ));
            }
            transport_bytes_from_url(&url)
                .await
                .map_err(ProviderError::from)?
        } else if id.len() == 40 && id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ProviderError::Backend(
                "a bare infohash is not a VOD target (no descriptor with piece hashes)".into(),
            ));
        } else {
            return Err(ProviderError::Backend(
                "id must be cid:<40hex> or a transport-url id for VOD".into(),
            ));
        };
        vod_info_from_transport(&bytes).map_err(ProviderError::from)
    }

    async fn content_id_transport_with_catalog(
        &self,
        key: [u8; 20],
        catalog: impl std::future::Future<Output = Result<Vec<u8>, ResolveError>>,
    ) -> Result<Vec<u8>, ProviderError> {
        if let Some(bytes) = self.seed_registry.broadcast_transport_for_content_id(&key) {
            return Ok(bytes.as_ref().clone());
        }
        if self.peer_policy.is_private() {
            if !self.bep9_content_id_fallback {
                return Err(ProviderError::Unresolvable(
                    "catalog_disabled_in_private_mode".into(),
                ));
            }
            return self.vod_transport_via_peers(key).await;
        }
        match catalog.await {
            Ok(bytes) => Ok(bytes),
            Err(
                error @ (ResolveError::ProtectedContent
                | ResolveError::InvalidProtection
                | ResolveError::Transport(_)),
            ) => Err(ProviderError::from(error)),
            Err(error) if !self.bep9_content_id_fallback => {
                Err(disabled_content_id_fallback(&error))
            }
            Err(_) => {
                crate::alog!(
                    "[ace] VOD catalog resolution failed; trying opted-in raw-hash BEP-9 fallback"
                );
                self.vod_transport_via_peers(key).await
            }
        }
    }

    /// Fetch VOD transport bytes over metadata-swarm peers (BEP-9 `ut_metadata`), dialing
    /// discovered/bootstrap peers concurrently: the VOD analogue of the peer fallback in
    /// [`Self::resolve_content_id`].
    async fn vod_transport_via_peers(&self, key: [u8; 20]) -> Result<Vec<u8>, ProviderError> {
        let lookup = self.metadata_transport_via_peers(key).await;
        match lookup.outcome {
            Some(bytes) => Ok(bytes),
            None => {
                crate::alog!(
                    "[ace] VOD raw-hash content-id fallback: no metadata peer responded ({} dialed)",
                    lookup.dialed
                );
                Err(ProviderError::NoPeers(
                    "vod content-id resolution: no metadata peer responded".into(),
                ))
            }
        }
    }
}

fn no_metadata_peer() -> ProviderStartFailure {
    ProviderStartFailure::new(
        StartFailureKind::Discovery,
        ProviderError::NoPeers("content-id resolution: no metadata peer responded".into()),
    )
}

fn disabled_content_id_fallback(catalog_error: &ResolveError) -> ProviderError {
    let message = format!(
        "content-id catalog resolution failed: {catalog_error:?}; raw-hash BEP-9 fallback is disabled (OUTPACE_BEP9_CONTENT_ID_FALLBACK=1 to opt in)"
    );
    // Catalog hosts unreachable is a network condition, not a refusal of this id.
    if catalog_error.failure_kind() == ace_swarm::resolve::ResolveFailureKind::Network {
        ProviderError::Network(message)
    } else {
        ProviderError::Backend(message)
    }
}

/// Whether `id` is a bare 40-hex string: a swarm infohash, or a content id missing its `cid:`
/// prefix (#165). The two are indistinguishable by shape.
fn is_bare_hex40(id: &str) -> bool {
    id.len() == 40 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The user-facing reason a bare 40-hex id cannot be opened (#164), with the `cid:` hint for a
/// content id pasted without its prefix (#165).
fn unresolved_infohash_message(id: &str) -> String {
    format!(
        "no verified transport descriptor for infohash {id}: outpace does not guess live stream \
         geometry. Open the stream by content id first (cid:<content-id> on /streams, \
         content_id=<content-id> on /ace/getstream, acestream://<content-id> for outpace play); \
         its infohash then works in this process. If {id} is itself a content id, open it as one \
         (cid:{id})."
    )
}

#[cfg(test)]
mod engine_alias_tests;

#[cfg(test)]
mod classified_tests {
    use super::*;
    use crate::start_failure::StartFailureKind;
    use ace_swarm::resolve::ResolveFailureKind;

    #[tokio::test]
    async fn classified_content_id_retains_catalog_network_and_response_causes() {
        let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
        let id = "0123456789abcdef0123456789abcdef01234567";
        let network = provider
            .resolve_content_id_prepared_with_catalog_classified(id, async {
                Err(ResolveError::CatalogNetwork("same diagnostic"))
            })
            .await
            .err()
            .unwrap();
        let response = provider
            .resolve_content_id_prepared_with_catalog_classified(id, async {
                Err(ResolveError::Catalog("same diagnostic"))
            })
            .await
            .err()
            .unwrap();
        assert_eq!(network.error.to_string(), response.error.to_string());
        // Same diagnostic, distinct typed variants for the native `network`/`internal` codes.
        assert!(matches!(network.error, ProviderError::Network(_)));
        assert!(matches!(response.error, ProviderError::Backend(_)));
        assert_eq!(
            network.kind,
            StartFailureKind::Resolution(ResolveFailureKind::Network)
        );
        assert_eq!(
            response.kind,
            StartFailureKind::Resolution(ResolveFailureKind::RejectedMetadata)
        );
        assert!(network.kind.retryable() && response.kind.retryable());
        let invalid = provider
            .resolve_content_id_prepared_with_catalog_classified("bad", async {
                panic!("invalid selector must not poll catalog")
            })
            .await
            .err()
            .unwrap();
        assert_eq!(
            invalid.kind,
            StartFailureKind::Resolution(ResolveFailureKind::InvalidSelector)
        );
        assert!(!invalid.kind.retryable());
    }

    #[tokio::test]
    async fn catalog_hls_origin_hands_off_and_never_enters_the_cache() {
        const URL: &str = "https://cdn.example.test/live/master.m3u8?token=synthetic";
        let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
        let id = "0123456789abcdef0123456789abcdef01234567";
        let fetches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        for _ in 0..2 {
            let counted = fetches.clone();
            let failure = provider
                .resolve_content_id_prepared_with_catalog_classified(id, async move {
                    counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Err(ResolveError::HlsOrigin(Box::new(
                        ace_swarm::resolve::HlsOrigin {
                            manifest_url: URL.into(),
                            metadata: Default::default(),
                        },
                    )))
                })
                .await
                .err()
                .unwrap();
            let ProviderError::DirectHls(origin) = &failure.error else {
                panic!("expected an origin handoff, got {:?}", failure.error);
            };
            assert_eq!(origin.manifest_url, URL);
            assert!(!format!("{:?}", failure.error).contains("cdn.example.test"));
            assert!(!failure.error.to_string().contains("cdn.example.test"));
        }
        assert_eq!(
            fetches.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "signed origin URLs are resolved per playback, not cached"
        );
        assert!(provider.resolve_cache.get(id).is_none());
    }

    #[tokio::test]
    async fn bare_infohash_catalog_outage_is_typed_network_but_keeps_unresolvable_text() {
        let id = "0123456789abcdef0123456789abcdef01234567";
        let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
        let network = provider
            .resolve_infohash_with_catalog_classified(id, async {
                Err(ResolveError::CatalogNetwork("diagnostic"))
            })
            .await
            .err()
            .unwrap();
        assert!(matches!(
            network.error,
            ProviderError::UnresolvableNetwork(_)
        ));
        assert_eq!(
            network.kind,
            StartFailureKind::Resolution(ResolveFailureKind::Network)
        );
        assert!(network
            .error
            .to_string()
            .starts_with(&unresolved_infohash_message(id)));
        let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
        let refused = provider
            .resolve_infohash_with_catalog_classified(id, async {
                Err(ResolveError::Catalog("diagnostic"))
            })
            .await
            .err()
            .unwrap();
        assert!(matches!(refused.error, ProviderError::Unresolvable(_)));
    }

    #[tokio::test]
    async fn classified_content_id_catalog_capacity_is_retryable_without_fetch() {
        let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
        let ids: Vec<_> = (0..32).map(|index| infohash_hex(&[index; 20])).collect();
        let mut pending: Vec<_> = ids
            .iter()
            .map(|id| {
                Box::pin(provider.resolve_cache.resolve_with(
                    id,
                    std::future::pending::<Result<StreamInfo, ResolveError>>(),
                ))
            })
            .collect();
        for future in &mut pending {
            assert!(futures::poll!(future.as_mut()).is_pending());
        }
        let error = provider
            .resolve_content_id_prepared_with_catalog_classified(
                "0123456789abcdef0123456789abcdef01234567",
                async { panic!("saturated catalog must not start another fetch") },
            )
            .await
            .err()
            .unwrap();
        drop(pending);
        assert_eq!(error.kind, StartFailureKind::Capacity);
        // Typed for the native `capacity` code; HTTP statuses stay those of `Backend`.
        assert!(matches!(error.error, ProviderError::ResolverBusy(_)));
        assert!(error.kind.retryable());
        assert_eq!(
            error.error.to_string(),
            "content-id catalog resolution capacity exceeded"
        );
    }

    #[tokio::test]
    async fn classified_open_distinguishes_invalid_input_from_temporary_metadata_absence() {
        let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
        let invalid = provider
            .open_classified("not-a-selector")
            .await
            .err()
            .unwrap();
        let alias = provider
            .open_classified("local:unknown")
            .await
            .err()
            .unwrap();
        let synthetic = "0123456789abcdef0123456789abcdef01234567";
        provider.cache_infohash_failure_for_test(synthetic);
        let cooldown = provider.open_classified(synthetic).await.err().unwrap();
        assert_eq!(
            invalid.kind,
            StartFailureKind::Resolution(ResolveFailureKind::InvalidSelector)
        );
        assert!(!alias.kind.retryable());
        assert_eq!(cooldown.kind, StartFailureKind::Cooldown);
        assert!(cooldown.kind.retryable());
    }

    #[tokio::test]
    async fn classified_open_preserves_guarded_url_safety_cause() {
        let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
        let id = crate::transport_url::encode_transport_url("http://127.0.0.1/descriptor").unwrap();
        let error = provider.open_classified(&id).await.err().unwrap();
        assert_eq!(
            error.kind,
            StartFailureKind::Resolution(ResolveFailureKind::SafetyRefusal)
        );
        assert!(!error.kind.retryable());
        assert!(error.error.to_string().contains("blocked address"));
    }
}

// Restart tests need the on-disk store, which is Unix-only.
#[cfg(all(test, unix))]
mod descriptor_fallback_tests {
    use super::*;
    use crate::ace_provider::descriptor_fallback::tests::{info, temp_dir};
    use crate::start_failure::StartFailureKind;
    use ace_swarm::resolve::ResolveFailureKind;

    const ID: &str = "0123456789abcdef0123456789abcdef01234567";

    fn provider(dir: &Path, entries: usize) -> AceProvider {
        AceProvider::new(Arc::new(Identity::generate()), 0)
            .with_descriptor_fallback(dir.to_owned(), entries)
    }

    async fn resolve(
        provider: &AceProvider,
        catalog: Result<StreamInfo, ResolveError>,
    ) -> Result<ResolvedContentId, ProviderStartFailure> {
        provider
            .resolve_content_id_prepared_with_catalog_classified(ID, async move { catalog })
            .await
    }

    /// Resolve once through a fresh provider, as after a restart, and let its writes finish.
    async fn restarted(
        dir: &Path,
        catalog: Result<StreamInfo, ResolveError>,
    ) -> Result<ResolvedContentId, ProviderStartFailure> {
        let provider = provider(dir, 8);
        let result = resolve(&provider, catalog).await;
        provider.descriptor_fallback.settled().await;
        result
    }

    fn outage() -> Result<StreamInfo, ResolveError> {
        Err(ResolveError::CatalogNetwork("synthetic catalog timeout"))
    }

    #[tokio::test]
    async fn network_failure_after_restart_serves_the_last_known_good_descriptor() {
        let dir = temp_dir();
        assert!(matches!(
            restarted(&dir, Ok(info(7))).await,
            Ok(ResolvedContentId::Catalog(stored)) if stored == info(7)
        ));
        let provider = provider(&dir, 8);
        let served = resolve(&provider, outage()).await.unwrap();
        // Provider-resolved: a stale descriptor never becomes a catalog infohash alias.
        assert!(matches!(&served, ResolvedContentId::Provider(stored) if *stored == info(7)));
        assert!(provider
            .verified_info_for_infohash(&infohash_hex(&info(7).infohash))
            .is_err());
        // The outage marker serves the next start without waiting on the catalog again.
        let again = provider
            .resolve_content_id_prepared_with_catalog_classified(ID, async {
                panic!("a just-failed catalog is not retried within the outage window")
            })
            .await
            .unwrap();
        assert!(matches!(again, ResolvedContentId::Provider(stored) if stored == info(7)));
        provider.descriptor_fallback.settled().await;
        drop(provider);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn definitive_catalog_answers_never_fall_back() {
        let dir = temp_dir();
        restarted(&dir, Ok(info(7))).await.unwrap();
        for rejected in [
            ResolveError::Catalog("synthetic not found"),
            ResolveError::Catalog("bad catalog xml"),
        ] {
            let failure = restarted(&dir, Err(rejected)).await.err().unwrap();
            assert_eq!(
                failure.kind,
                StartFailureKind::Resolution(ResolveFailureKind::RejectedMetadata)
            );
        }
        // A rejection keeps the entry for a later outage; an HLS handoff evicts it. Hosts
        // that all reply with an unusable status are an outage too.
        assert!(restarted(&dir, outage()).await.is_ok());
        assert!(matches!(
            restarted(&dir, Err(ResolveError::CatalogUnavailable("catalog http status"))).await,
            Ok(ResolvedContentId::Provider(stored)) if stored == info(7)
        ));
        let handoff = restarted(
            &dir,
            Err(ResolveError::HlsOrigin(Box::new(
                ace_swarm::resolve::HlsOrigin {
                    manifest_url: "https://cdn.example.test/live.m3u8?token=synthetic".into(),
                    metadata: Default::default(),
                },
            ))),
        )
        .await
        .err()
        .unwrap();
        assert!(matches!(handoff.error, ProviderError::DirectHls(_)));
        let failure = restarted(&dir, outage()).await.err().unwrap();
        assert_eq!(
            failure.kind,
            StartFailureKind::Resolution(ResolveFailureKind::Network)
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_fresh_protected_result_evicts_the_stored_descriptor() {
        let dir = temp_dir();
        restarted(&dir, Ok(info(7))).await.unwrap();
        let mut protected = info(8);
        protected.protection = Some(ace_wire::protection::Protection::Protected);
        let failure = restarted(&dir, Ok(protected)).await.err().unwrap();
        assert_eq!(
            failure.kind,
            StartFailureKind::Resolution(ResolveFailureKind::ProtectedContent)
        );
        let failure = restarted(&dir, outage()).await.err().unwrap();
        assert_eq!(
            failure.kind,
            StartFailureKind::Resolution(ResolveFailureKind::Network),
            "the protected answer superseded the stored descriptor"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_fresh_result_replaces_the_stored_descriptor() {
        let dir = temp_dir();
        restarted(&dir, Ok(info(7))).await.unwrap();
        // The live infohash rotated.
        restarted(&dir, Ok(info(8))).await.unwrap();
        assert!(matches!(
            restarted(&dir, outage()).await,
            Ok(ResolvedContentId::Provider(stored)) if stored == info(8)
        ));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn disabled_fallback_and_private_mode_keep_network_failures() {
        let dir = temp_dir();
        restarted(&dir, Ok(info(7))).await.unwrap();
        let disabled = provider(&dir, 0);
        assert!(!disabled.descriptor_fallback.is_enabled());
        let failure = resolve(&disabled, outage()).await.err().unwrap();
        assert!(matches!(failure.error, ProviderError::Network(_)));
        let policy =
            || ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:1")).unwrap();
        let private = provider(&dir, 8).with_peer_policy(policy());
        assert!(!private.descriptor_fallback.is_enabled());
        let private = AceProvider::new(Arc::new(Identity::generate()), 0)
            .with_peer_policy(policy())
            .with_descriptor_fallback(dir.clone(), 8);
        assert!(!private.descriptor_fallback.is_enabled());
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// The process-wide outage memory (#611). Descriptors are seeded through the same provider, so
/// these run on every platform, including those where the store is memory-only.
#[cfg(test)]
mod catalog_outage_tests {
    use super::*;
    use crate::ace_provider::descriptor_fallback::tests::{info, temp_dir};
    use crate::start_failure::StartFailureKind;
    use ace_swarm::resolve::ResolveFailureKind;
    use tokio::time::Instant;

    const ID: &str = "0123456789abcdef0123456789abcdef01234567";

    /// A second synthetic id, with nothing saved for it.
    fn other_id() -> String {
        infohash_hex(&[2; 20])
    }

    fn outage() -> Result<StreamInfo, ResolveError> {
        Err(ResolveError::CatalogNetwork("synthetic catalog timeout"))
    }

    async fn never_asked() -> Result<StreamInfo, ResolveError> {
        panic!("the catalog is not asked while an outage is remembered")
    }

    async fn resolve_with(
        provider: &AceProvider,
        id: &str,
        catalog: impl std::future::Future<Output = Result<StreamInfo, ResolveError>> + Send + 'static,
    ) -> Result<ResolvedContentId, ProviderStartFailure> {
        provider
            .resolve_content_id_prepared_with_catalog_classified(id, catalog)
            .await
    }

    async fn resolve(
        provider: &AceProvider,
        catalog: Result<StreamInfo, ResolveError>,
    ) -> Result<ResolvedContentId, ProviderStartFailure> {
        resolve_with(provider, ID, async move { catalog }).await
    }

    /// A provider whose store holds `info(7)` for [`ID`], as a past catalog answer left it.
    fn provider_with_saved(dir: &Path) -> AceProvider {
        let provider = AceProvider::new(Arc::new(Identity::generate()), 0)
            .with_descriptor_fallback(dir.to_owned(), 8);
        provider
            .descriptor_fallback
            .record(hex20(ID).unwrap(), &info(7));
        provider
    }

    /// [`provider_with_saved`], remembering a catalog outage.
    async fn provider_in_outage(dir: &Path) -> AceProvider {
        let provider = provider_with_saved(dir);
        let served = resolve(&provider, outage()).await.unwrap();
        assert!(matches!(served, ResolvedContentId::Provider(saved) if saved == info(7)));
        provider
    }

    fn backoff(provider: &AceProvider) -> Option<Duration> {
        provider
            .descriptor_fallback
            .outage_for_test()
            .backoff_for_test()
    }

    /// Pass the current window, so the next start with a saved descriptor owns a retry.
    fn retry_due(provider: &AceProvider) {
        let window = backoff(provider).expect("an outage is remembered");
        provider
            .descriptor_fallback
            .outage_for_test()
            .age_for_test(window);
    }

    async fn finish(provider: AceProvider, dir: PathBuf) {
        provider.descriptor_fallback.settled().await;
        drop(provider);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn an_outage_for_one_id_starts_other_saved_ids_without_the_catalog() {
        let dir = temp_dir();
        let provider = provider_with_saved(&dir);
        let failure = resolve_with(&provider, &other_id(), async { outage() })
            .await
            .err()
            .unwrap();
        assert_eq!(
            failure.kind,
            StartFailureKind::Resolution(ResolveFailureKind::Network)
        );
        let served = resolve_with(&provider, ID, never_asked()).await.unwrap();
        assert!(matches!(served, ResolvedContentId::Provider(saved) if saved == info(7)));
        finish(provider, dir).await;
    }

    #[tokio::test]
    async fn ids_without_a_saved_descriptor_still_ask_the_catalog_during_an_outage() {
        let dir = temp_dir();
        let provider = provider_in_outage(&dir).await;
        // Nothing saved for the other id: it gets a real attempt, and its answer ends the
        // outage for every id.
        let resolved = resolve_with(&provider, &other_id(), async { Ok(info(9)) })
            .await
            .unwrap();
        assert!(matches!(resolved, ResolvedContentId::Catalog(fresh) if fresh == info(9)));
        assert_eq!(backoff(&provider), None);
        // A rejection is an answer too. (Fresh ids: the answer above is cached.)
        resolve_with(&provider, &infohash_hex(&[3; 20]), async { outage() })
            .await
            .err()
            .unwrap();
        assert!(backoff(&provider).is_some());
        resolve_with(&provider, &infohash_hex(&[4; 20]), async {
            Err(ResolveError::Catalog("synthetic not found"))
        })
        .await
        .err()
        .unwrap();
        assert_eq!(backoff(&provider), None);
        finish(provider, dir).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_that_recovers_within_the_budget_serves_the_triggering_start_fresh() {
        let dir = temp_dir();
        let provider = provider_in_outage(&dir).await;
        retry_due(&provider);
        let started = Instant::now();
        let resolved = resolve_with(&provider, ID, async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            Ok(info(8))
        })
        .await
        .unwrap();
        assert!(matches!(resolved, ResolvedContentId::Catalog(fresh) if fresh == info(8)));
        assert!(started.elapsed() < RETRY_BUDGET);
        provider.descriptor_fallback.settled().await;
        assert_eq!(backoff(&provider), None, "the answer ended the outage");
        // The fresh descriptor replaced the saved one.
        assert!(matches!(
            resolve(&provider, outage()).await,
            Ok(ResolvedContentId::Provider(saved)) if saved == info(8)
        ));
        finish(provider, dir).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_that_finds_the_catalog_down_serves_the_saved_copy_within_the_budget() {
        let dir = temp_dir();
        let provider = provider_in_outage(&dir).await;
        retry_due(&provider);
        let started = Instant::now();
        let served = resolve_with(&provider, ID, async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            outage()
        })
        .await
        .unwrap();
        assert!(matches!(served, ResolvedContentId::Provider(saved) if saved == info(7)));
        let waited = started.elapsed();
        assert!(
            waited >= RETRY_BUDGET && waited < RETRY_BUDGET + Duration::from_millis(100),
            "{waited:?}"
        );
        // The retry finishes in the background and widens the window.
        provider.descriptor_fallback.settled().await;
        assert_eq!(backoff(&provider), Some(Duration::from_secs(60)));
        // Inside the new window, saved ids start at once again.
        let served = resolve_with(&provider, ID, never_asked()).await.unwrap();
        assert!(matches!(served, ResolvedContentId::Provider(saved) if saved == info(7)));
        finish(provider, dir).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_failing_retry_does_not_undo_a_newer_answer() {
        let dir = temp_dir();
        let provider = provider_in_outage(&dir).await;
        retry_due(&provider);
        let served = resolve_with(&provider, ID, async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            outage()
        })
        .await
        .unwrap();
        assert!(matches!(served, ResolvedContentId::Provider(_)));
        // While the retry is still waiting, another id resolves: the catalog is back.
        resolve_with(&provider, &other_id(), async { Ok(info(9)) })
            .await
            .unwrap();
        provider.descriptor_fallback.settled().await;
        assert_eq!(backoff(&provider), None, "the stale failure was ignored");
        finish(provider, dir).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_joining_an_earlier_failing_lookup_does_not_undo_a_newer_answer() {
        // A starts a lookup of ID; another id then resolves (the catalog answered); B joins
        // A's lookup; A's lookup fails. The failure belongs to A's lookup, which started
        // before the answer, so no outage is remembered.
        let dir = temp_dir();
        let provider = AceProvider::new(Arc::new(Identity::generate()), 0)
            .with_descriptor_fallback(dir.clone(), 8);
        let first = resolve_with(&provider, ID, async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            outage()
        });
        let later = async {
            tokio::task::yield_now().await;
            resolve_with(&provider, &other_id(), async { Ok(info(9)) })
                .await
                .unwrap();
            assert_eq!(
                provider.resolve_cache.pending_waiters_for_test(ID),
                Some(1),
                "A's lookup is still running"
            );
            resolve_with(&provider, ID, never_asked()).await
        };
        let (first, joined) = tokio::join!(first, later);
        for result in [first, joined] {
            assert_eq!(
                result.err().unwrap().kind,
                StartFailureKind::Resolution(ResolveFailureKind::Network)
            );
        }
        assert_eq!(backoff(&provider), None, "the older failure was ignored");
        finish(provider, dir).await;
    }

    #[tokio::test]
    async fn a_remembered_outage_expires_into_a_foreground_lookup() {
        let dir = temp_dir();
        let provider = provider_in_outage(&dir).await;
        provider
            .descriptor_fallback
            .outage_for_test()
            .age_for_test(Duration::from_secs(10 * 60));
        let resolved = resolve(&provider, Ok(info(8))).await.unwrap();
        assert!(matches!(resolved, ResolvedContentId::Catalog(fresh) if fresh == info(8)));
        finish(provider, dir).await;
    }
}
