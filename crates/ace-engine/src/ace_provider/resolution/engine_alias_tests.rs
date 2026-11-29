//! Catalog local engine aliases (#569), through injected catalog answers only.

use super::*;
use crate::ace_provider::descriptor_fallback::tests::info;
use crate::ace_provider::{with_catalog_fetch_for_test, with_infohash_catalog_fetch_for_test};
use ace_swarm::resolve::{HlsOrigin, ResolveFailureKind};
use std::sync::Mutex;

const REQUESTED: &str = "0123456789abcdef0123456789abcdef01234567";

type Answer = Arc<dyn Fn(&str) -> Result<StreamInfo, ResolveError> + Send + Sync>;

fn origin(manifest_url: String) -> Result<StreamInfo, ResolveError> {
    Err(ResolveError::HlsOrigin(Box::new(HlsOrigin {
        manifest_url,
        metadata: Default::default(),
    })))
}

fn alias(key: &str, target: &[u8; 20]) -> String {
    format!(
        "http://127.0.0.1:6878/ace/manifest.m3u8?{key}={}",
        infohash_hex(target)
    )
}

fn requested() -> [u8; 20] {
    hex20(REQUESTED).unwrap()
}

/// Every catalog lookup, in order, as `cid:<hex>` or `ih:<hex>`.
#[derive(Clone, Default)]
struct Lookups(Arc<Mutex<Vec<String>>>);

impl Lookups {
    fn fetch(&self, prefix: &'static str, answer: Answer) -> CatalogFetch {
        let log = self.0.clone();
        Arc::new(move |id: String| {
            log.lock().unwrap().push(format!("{prefix}{id}"));
            let result = answer(&id);
            Box::pin(async move { result })
        })
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

fn cid(hex: &[u8; 20]) -> String {
    format!("cid:{}", infohash_hex(hex))
}

fn ih(hex: &[u8; 20]) -> String {
    format!("ih:{}", infohash_hex(hex))
}

async fn resolve(
    provider: &AceProvider,
    lookups: &Lookups,
    content_ids: Answer,
    infohashes: Answer,
) -> Result<ResolvedContentId, ProviderStartFailure> {
    // Boxed so that a test making several resolutions keeps a small frame in debug builds.
    Box::pin(with_catalog_fetch_for_test(
        lookups.fetch("cid:", content_ids),
        with_infohash_catalog_fetch_for_test(
            lookups.fetch("ih:", infohashes),
            provider.resolve_content_id_prepared_with_catalog_classified(REQUESTED, async {
                catalog_live_info(REQUESTED).await
            }),
        ),
    ))
    .await
}

fn no_infohash_lookup() -> Answer {
    Arc::new(|_| panic!("no infohash lookup expected"))
}

fn assert_refused(failure: &ProviderStartFailure, message: &str) {
    assert_eq!(
        failure.kind,
        StartFailureKind::Resolution(ResolveFailureKind::InvalidDescriptor)
    );
    assert!(!failure.kind.retryable());
    assert!(
        matches!(&failure.error, ProviderError::Unresolvable(text) if text == message),
        "{:?}",
        failure.error
    );
}

/// Errors never echo the alias URL or any identifier from it.
fn assert_names_nothing(failure: &ProviderStartFailure, ids: &[[u8; 20]]) {
    let text = format!("{} {:?}", failure.error, failure.error);
    assert!(!text.contains("127.0.0.1"), "{text}");
    for id in ids {
        assert!(!text.contains(&infohash_hex(id)), "{text}");
    }
}

#[tokio::test]
async fn infohash_alias_resolves_the_bound_swarm_without_caching_the_alias() {
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let lookups = Lookups::default();
    let swarm = info(0x11);
    let target = swarm.infohash;
    let content_ids: Answer = Arc::new(move |id| {
        assert_eq!(id, REQUESTED);
        origin(alias("infohash", &target))
    });
    let bound = swarm.clone();
    let infohashes: Answer = Arc::new(move |id| {
        assert_eq!(id, infohash_hex(&target));
        Ok(bound.clone())
    });
    let resolved = resolve(&provider, &lookups, content_ids.clone(), infohashes.clone())
        .await
        .unwrap();
    assert!(matches!(&resolved, ResolvedContentId::Catalog(found) if *found == swarm));
    assert_eq!(lookups.take(), [cid(&requested()), ih(&target)]);
    // The alias answer is not a swarm descriptor for the requested id: never cached under it.
    assert!(provider.resolve_cache.get(REQUESTED).is_none());
    assert_eq!(
        provider
            .verified_info_for_infohash(&infohash_hex(&target))
            .unwrap(),
        swarm
    );

    // Later starts look the entry up again, as for any HLS-origin answer, but the verified
    // target comes from the infohash index.
    let again = resolve(&provider, &lookups, content_ids, infohashes)
        .await
        .unwrap();
    assert!(matches!(again, ResolvedContentId::Catalog(found) if found == swarm));
    assert_eq!(lookups.take(), [cid(&requested())]);
}

#[tokio::test]
async fn infohash_alias_keeps_the_requested_hash_binding() {
    let target = [0x11; 20];
    let content_ids: Answer = Arc::new(move |_| origin(alias("infohash", &target)));

    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let lookups = Lookups::default();
    let mismatched: Answer = Arc::new(|_| Ok(info(0x22)));
    let failure = resolve(&provider, &lookups, content_ids.clone(), mismatched)
        .await
        .err()
        .unwrap();
    assert_eq!(
        failure.kind,
        StartFailureKind::Resolution(ResolveFailureKind::RejectedMetadata)
    );
    assert!(
        matches!(&failure.error, ProviderError::Unresolvable(text) if text == ALIAS_TARGET_UNVERIFIED)
    );
    assert_names_nothing(&failure, &[requested(), target, [0x22; 20]]);
    assert!(provider
        .verified_info_for_infohash(&infohash_hex(&[0x22; 20]))
        .is_err());
    // The usual infohash failure cooldown applies to the target.
    let cooled = resolve(
        &provider,
        &lookups,
        content_ids.clone(),
        no_infohash_lookup(),
    )
    .await
    .err()
    .unwrap();
    assert_eq!(cooled.kind, StartFailureKind::Cooldown);
    assert_names_nothing(&cooled, &[requested(), target]);
    assert_eq!(
        lookups.take(),
        [cid(&requested()), ih(&target), cid(&requested())]
    );

    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let unreachable: Answer = Arc::new(|_| Err(ResolveError::CatalogNetwork("synthetic")));
    let failure = resolve(&provider, &Lookups::default(), content_ids, unreachable)
        .await
        .err()
        .unwrap();
    assert_eq!(
        failure.kind,
        StartFailureKind::Resolution(ResolveFailureKind::Network)
    );
    assert!(
        matches!(&failure.error, ProviderError::UnresolvableNetwork(text) if text == ALIAS_TARGET_UNVERIFIED)
    );
}

#[tokio::test]
async fn content_id_alias_resolves_one_hop_with_the_target_provenance() {
    for (key, form) in [
        ("id", "http://[::1]/ace/getstream?id="),
        (
            "content_id",
            "http://127.0.0.1/ace/manifest.m3u8?content_id=",
        ),
    ] {
        let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
        let lookups = Lookups::default();
        let target = [0x33; 20];
        let swarm = info(0x44);
        let answer = swarm.clone();
        let content_ids: Answer = Arc::new(move |id| {
            if id == REQUESTED {
                origin(format!("{form}{}", infohash_hex(&target)))
            } else {
                assert_eq!(id, infohash_hex(&target));
                Ok(answer.clone())
            }
        });
        let resolved = resolve(&provider, &lookups, content_ids, no_infohash_lookup())
            .await
            .unwrap();
        assert!(
            matches!(&resolved, ResolvedContentId::Catalog(found) if *found == swarm),
            "{key}"
        );
        assert_eq!(lookups.take(), [cid(&requested()), cid(&target)]);
        assert!(provider.resolve_cache.get(REQUESTED).is_none());
        assert_eq!(
            provider.resolve_cache.get(&infohash_hex(&target)),
            Some(swarm.clone())
        );
        assert!(provider
            .verified_info_for_infohash(&infohash_hex(&swarm.infohash))
            .is_ok());
    }
}

#[tokio::test]
async fn content_id_alias_to_an_ordinary_origin_hands_that_origin_off() {
    const URL: &str = "https://cdn.example.test/live/master.m3u8?token=synthetic";
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let lookups = Lookups::default();
    let target = [0x33; 20];
    let content_ids: Answer = Arc::new(move |id| {
        if id == REQUESTED {
            origin(alias("id", &target))
        } else {
            origin(URL.into())
        }
    });
    let failure = resolve(&provider, &lookups, content_ids, no_infohash_lookup())
        .await
        .err()
        .unwrap();
    let ProviderError::DirectHls(handoff) = &failure.error else {
        panic!("expected an origin handoff, got {:?}", failure.error);
    };
    assert_eq!(handoff.manifest_url, URL);
    assert_eq!(lookups.take(), [cid(&requested()), cid(&target)]);
    assert!(provider.resolve_cache.get(&infohash_hex(&target)).is_none());
}

#[tokio::test]
async fn chained_and_self_referencing_aliases_are_refused() {
    let middle = [0x33; 20];
    let last = [0x55; 20];
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let lookups = Lookups::default();
    let chained: Answer = Arc::new(move |id| {
        if id == REQUESTED {
            origin(alias("id", &middle))
        } else {
            origin(alias("infohash", &last))
        }
    });
    let failure = resolve(&provider, &lookups, chained, no_infohash_lookup())
        .await
        .err()
        .unwrap();
    assert_refused(&failure, ALIAS_CHAINED);
    assert_names_nothing(&failure, &[requested(), middle, last]);
    assert_eq!(lookups.take(), [cid(&requested()), cid(&middle)]);

    for key in ["id", "content_id", "infohash"] {
        let looping: Answer = Arc::new(move |_| origin(alias(key, &requested())));
        let failure = resolve(&provider, &lookups, looping, no_infohash_lookup())
            .await
            .err()
            .unwrap();
        assert_refused(&failure, ALIAS_SELF);
        assert_names_nothing(&failure, &[requested()]);
        assert_eq!(lookups.take(), [cid(&requested())], "{key}");
    }
}

#[tokio::test]
async fn malformed_aliases_are_refused_and_other_origins_are_unchanged() {
    let target = infohash_hex(&[0x11; 20]);
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let lookups = Lookups::default();
    for url in [
        format!("http://127.0.0.1:6878/ace/getstream?id={target}&pid=1"),
        format!("http://localhost:6878/ace/getstream?id={target}"),
        format!("http://127.0.0.1:6878/ace/getstream?id={target}&infohash={target}"),
    ] {
        let refused: Answer = Arc::new(move |_| origin(url.clone()));
        let failure = resolve(&provider, &lookups, refused, no_infohash_lookup())
            .await
            .err()
            .unwrap();
        assert_refused(&failure, ALIAS_UNSUPPORTED);
        assert_names_nothing(&failure, &[requested(), [0x11; 20]]);
        assert_eq!(lookups.take(), [cid(&requested())]);
    }
    for url in [
        "https://cdn.example.test/live/master.m3u8?token=synthetic".to_owned(),
        format!("http://127.0.0.1:8080/live/index.m3u8?id={target}"),
    ] {
        let expected = url.clone();
        let ordinary: Answer = Arc::new(move |_| origin(url.clone()));
        let failure = resolve(&provider, &lookups, ordinary, no_infohash_lookup())
            .await
            .err()
            .unwrap();
        assert!(
            matches!(&failure.error, ProviderError::DirectHls(handoff) if handoff.manifest_url == expected)
        );
        assert_eq!(lookups.take(), [cid(&requested())]);
    }
}

#[tokio::test]
async fn private_mode_never_consults_the_catalog_for_an_alias() {
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0).with_peer_policy(
        ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:1")).unwrap(),
    );
    let lookups = Lookups::default();
    let content_ids: Answer = Arc::new(|_| origin(alias("infohash", &[0x11; 20])));
    let failure = resolve(&provider, &lookups, content_ids, no_infohash_lookup())
        .await
        .err()
        .unwrap();
    assert_eq!(
        failure.kind,
        StartFailureKind::Resolution(ResolveFailureKind::SafetyRefusal)
    );
    assert!(lookups.take().is_empty());
}

#[tokio::test]
async fn live_open_follows_an_alias_under_the_requested_cid() {
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let lookups = Lookups::default();
    let swarm = info(0x11);
    let target = swarm.infohash;
    let bound = swarm.clone();
    let id = format!("cid:{REQUESTED}");
    let info = Box::pin(with_catalog_fetch_for_test(
        lookups.fetch(
            "cid:",
            Arc::new(move |_| origin(alias("infohash", &target))),
        ),
        with_infohash_catalog_fetch_for_test(
            lookups.fetch("ih:", Arc::new(move |_| Ok(bound.clone()))),
            provider.resolve_live_info_classified(&id),
        ),
    ))
    .await
    .unwrap();
    assert_eq!(info, swarm);
    assert_eq!(lookups.take(), [cid(&requested()), ih(&target)]);
}

/// Resolve [`REQUESTED`] as a bare infohash, the way `/ace/getstream?infohash=` opens it.
async fn resolve_infohash(
    provider: &AceProvider,
    lookups: &Lookups,
    content_ids: Answer,
    infohashes: Answer,
) -> Result<StreamInfo, ProviderStartFailure> {
    Box::pin(with_catalog_fetch_for_test(
        lookups.fetch("cid:", content_ids),
        with_infohash_catalog_fetch_for_test(
            lookups.fetch("ih:", infohashes),
            provider.resolve_infohash_with_catalog_classified(
                REQUESTED,
                catalog_infohash_info(REQUESTED),
            ),
        ),
    ))
    .await
}

fn no_content_id_lookup() -> Answer {
    Arc::new(|_| panic!("no content-id lookup expected"))
}

#[tokio::test]
async fn bare_infohash_origin_is_handed_off_without_cooldown_or_caching() {
    const URL: &str = "https://cdn.example.test/live/master.m3u8?token=synthetic";
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let lookups = Lookups::default();
    let infohashes: Answer = Arc::new(|_| origin(URL.into()));
    for _ in 0..2 {
        let failure = resolve_infohash(
            &provider,
            &lookups,
            no_content_id_lookup(),
            infohashes.clone(),
        )
        .await
        .err()
        .unwrap();
        let ProviderError::DirectHls(handoff) = &failure.error else {
            panic!("expected an origin handoff, got {:?}", failure.error);
        };
        assert_eq!(handoff.manifest_url, URL);
        // A handoff is not a failed lookup: the next start asks the catalog again.
        assert_eq!(lookups.take(), [ih(&requested())]);
    }
    assert!(provider.verified_info_for_infohash(REQUESTED).is_err());
}

#[tokio::test]
async fn bare_infohash_alias_resolves_the_bound_swarm_without_caching_the_alias() {
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let lookups = Lookups::default();
    let swarm = info(0x11);
    let target = swarm.infohash;
    let bound = swarm.clone();
    let infohashes: Answer = Arc::new(move |id| {
        if id == REQUESTED {
            origin(alias("infohash", &target))
        } else {
            assert_eq!(id, infohash_hex(&target));
            Ok(bound.clone())
        }
    });
    let resolved = resolve_infohash(
        &provider,
        &lookups,
        no_content_id_lookup(),
        infohashes.clone(),
    )
    .await
    .unwrap();
    assert_eq!(resolved, swarm);
    assert_eq!(lookups.take(), [ih(&requested()), ih(&target)]);
    // The alias is not a descriptor for the requested hash: it is never indexed under it.
    assert!(provider.verified_info_for_infohash(REQUESTED).is_err());

    // Later starts ask about the entry again; the verified target comes from the index.
    let again = resolve_infohash(&provider, &lookups, no_content_id_lookup(), infohashes)
        .await
        .unwrap();
    assert_eq!(again, swarm);
    assert_eq!(lookups.take(), [ih(&requested())]);
}

#[tokio::test]
async fn bare_infohash_content_id_alias_resolves_one_hop() {
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let lookups = Lookups::default();
    let target = [0x33; 20];
    let swarm = info(0x44);
    let found = swarm.clone();
    let content_ids: Answer = Arc::new(move |id| {
        assert_eq!(id, infohash_hex(&target));
        Ok(found.clone())
    });
    let infohashes: Answer = Arc::new(move |_| origin(alias("content_id", &target)));
    let resolved = resolve_infohash(&provider, &lookups, content_ids, infohashes)
        .await
        .unwrap();
    assert_eq!(resolved, swarm);
    assert_eq!(lookups.take(), [ih(&requested()), cid(&target)]);
    assert!(provider.resolve_cache.get(&infohash_hex(&target)).is_some());
}

#[tokio::test]
async fn bare_infohash_chained_self_and_malformed_aliases_are_refused() {
    let middle = [0x33; 20];
    let last = [0x55; 20];
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let lookups = Lookups::default();

    // An infohash target whose own answer is an alias, and a content-id target likewise.
    let chained: Answer = Arc::new(move |id| {
        if id == REQUESTED {
            origin(alias("infohash", &middle))
        } else {
            origin(alias("infohash", &last))
        }
    });
    let failure = resolve_infohash(&provider, &lookups, no_content_id_lookup(), chained.clone())
        .await
        .err()
        .unwrap();
    assert_refused(&failure, ALIAS_CHAINED);
    assert_names_nothing(&failure, &[requested(), middle, last]);
    assert_eq!(lookups.take(), [ih(&requested()), ih(&middle)]);
    // The refusal cools the requested infohash down: the next start asks nothing.
    let cooled = resolve_infohash(&provider, &lookups, no_content_id_lookup(), chained)
        .await
        .err()
        .unwrap();
    assert_eq!(cooled.kind, StartFailureKind::Cooldown);
    assert!(lookups.take().is_empty());

    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let content_ids: Answer = Arc::new(move |_| origin(alias("id", &last)));
    let to_content_id: Answer = Arc::new(move |_| origin(alias("id", &middle)));
    let failure = resolve_infohash(&provider, &lookups, content_ids, to_content_id)
        .await
        .err()
        .unwrap();
    assert_refused(&failure, ALIAS_CHAINED);
    assert_eq!(lookups.take(), [ih(&requested()), cid(&middle)]);

    for key in ["infohash", "id"] {
        let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
        let looping: Answer = Arc::new(move |_| origin(alias(key, &requested())));
        let failure = resolve_infohash(&provider, &lookups, no_content_id_lookup(), looping)
            .await
            .err()
            .unwrap();
        assert_refused(&failure, ALIAS_SELF);
        assert_names_nothing(&failure, &[requested()]);
        assert_eq!(lookups.take(), [ih(&requested())], "{key}");
    }

    // A malformed alias is refused, never handed off, and cools down like a failed lookup.
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let target = infohash_hex(&[0x11; 20]);
    let malformed: Answer = Arc::new(move |_| {
        origin(format!(
            "http://127.0.0.1:6878/ace/getstream?infohash={target}&pid=1"
        ))
    });
    let failure = resolve_infohash(
        &provider,
        &lookups,
        no_content_id_lookup(),
        malformed.clone(),
    )
    .await
    .err()
    .unwrap();
    assert_refused(&failure, ALIAS_UNSUPPORTED);
    assert_names_nothing(&failure, &[requested(), [0x11; 20]]);
    let cooled = resolve_infohash(&provider, &lookups, no_content_id_lookup(), malformed)
        .await
        .err()
        .unwrap();
    assert_eq!(cooled.kind, StartFailureKind::Cooldown);
    assert_eq!(lookups.take(), [ih(&requested())]);
}

#[tokio::test]
async fn content_id_alias_to_an_infohash_origin_hands_it_off_and_refuses_chains() {
    const URL: &str = "https://cdn.example.test/live/master.m3u8?token=synthetic";
    let target = [0x33; 20];
    let content_ids: Answer = Arc::new(move |_| origin(alias("infohash", &target)));

    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let lookups = Lookups::default();
    let ordinary: Answer = Arc::new(|_| origin(URL.into()));
    let failure = resolve(&provider, &lookups, content_ids.clone(), ordinary)
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&failure.error, ProviderError::DirectHls(handoff) if handoff.manifest_url == URL),
        "{:?}",
        failure.error
    );
    assert_eq!(lookups.take(), [cid(&requested()), ih(&target)]);

    let chained: Answer = Arc::new(|_| origin(alias("infohash", &[0x55; 20])));
    let failure = resolve(&provider, &lookups, content_ids, chained)
        .await
        .err()
        .unwrap();
    assert_refused(&failure, ALIAS_CHAINED);
    assert_names_nothing(&failure, &[requested(), target, [0x55; 20]]);
}
