//! Open resolvers in the resolution chain (#613): a blocked catalog no longer costs its whole
//! deadline when a resolver answers, a healthy catalog still answers first, and resolver
//! answers never enter the catalog-only stores. Bundle sources (#615) take the same path.

use super::*;
use crate::resolvers::tests::{bare, found, not_found, Fake, Reply, PLACEHOLDER_ID, VECTOR_BTIH};
use crate::resolvers::Resolvers;
use std::time::Instant as StdInstant;

fn provider(fake: &Fake) -> AceProvider {
    AceProvider::new(Arc::new(Identity::generate()), 0)
        .with_resolvers(Arc::new(Resolvers::new(&fake.settings(""))))
}

/// A catalog that never answers within the test: a blocked one, from the start's point of view.
async fn blocked_catalog() -> Result<StreamInfo, ResolveError> {
    tokio::time::sleep(Duration::from_secs(60)).await;
    Err(ResolveError::CatalogNetwork("catalog timeout"))
}

fn content_id_answer() -> Reply {
    found(&bare(&format!("acestream:{PLACEHOLDER_ID}")), 300)
}

#[tokio::test]
async fn a_blocked_catalog_costs_the_stagger_not_its_deadline() {
    let fake = Fake::start(|_| content_id_answer()).await;
    let provider = provider(&fake);
    let began = StdInstant::now();
    let (resolved, provenance) = provider
        .resolve_content_id_traced(PLACEHOLDER_ID, blocked_catalog())
        .await
        .unwrap();
    let elapsed = began.elapsed();
    assert!(
        elapsed >= RESOLVER_STAGGER && elapsed < RESOLVER_STAGGER + Duration::from_secs(2),
        "{elapsed:?}"
    );
    assert_eq!(provenance.source, "resolver");
    assert_eq!(provenance.namespace, Some("acestream"));
    let ResolvedContentId::Resolver { info, attested } = resolved else {
        panic!("expected a resolver answer");
    };
    assert!(!attested);
    assert_eq!(hex::encode(info.infohash), VECTOR_BTIH);
    // Never promoted into the catalog-only stores: the infohash stays unopenable by itself.
    assert!(provider.resolve_cache.get(PLACEHOLDER_ID).is_none());
    assert!(provider.verified_info_for_infohash(VECTOR_BTIH).is_err());
}

#[tokio::test]
async fn a_catalog_that_fails_at_once_lets_the_resolver_start_at_once() {
    let fake = Fake::start(|_| content_id_answer()).await;
    let provider = provider(&fake);
    let began = StdInstant::now();
    let resolved = provider
        .resolve_content_id_with_catalog(PLACEHOLDER_ID, async {
            Err(ResolveError::CatalogNetwork("catalog connect failed"))
        })
        .await
        .unwrap();
    assert!(began.elapsed() < RESOLVER_STAGGER, "{:?}", began.elapsed());
    assert_eq!(hex::encode(resolved.infohash), VECTOR_BTIH);
}

#[tokio::test]
async fn a_healthy_catalog_answers_before_any_resolver_is_asked() {
    let fake = Fake::start(|_| content_id_answer()).await;
    let provider = provider(&fake);
    let catalog = crate::ace_provider::descriptor_fallback::tests::info(7);
    let (resolved, provenance) = provider
        .resolve_content_id_traced(PLACEHOLDER_ID, async move { Ok(catalog) })
        .await
        .unwrap();
    assert!(matches!(resolved, ResolvedContentId::Catalog(_)));
    assert_eq!(provenance.source, "catalog");
    assert!(fake.hits().is_empty(), "the resolver was never asked");
}

#[tokio::test]
async fn a_down_resolver_leaves_the_catalog_answer() {
    let fake = Fake::start(|_| {
        Reply::json(503, serde_json::json!({"status": "unavailable"})).header("retry-after", "30")
    })
    .await;
    let provider = provider(&fake);
    let catalog = crate::ace_provider::descriptor_fallback::tests::info(7);
    let (resolved, provenance) = provider
        .resolve_content_id_traced(PLACEHOLDER_ID, async move {
            // Slower than the stagger, so the resolver is asked and fails first.
            tokio::time::sleep(RESOLVER_STAGGER + Duration::from_millis(500)).await;
            Ok(catalog)
        })
        .await
        .unwrap();
    assert!(matches!(resolved, ResolvedContentId::Catalog(_)));
    assert_eq!(provenance.source, "catalog");
    assert_eq!(fake.hits().len(), 1);
    // The catalog's answer is indexed as before.
    assert!(provider
        .verified_info_for_infohash(&"07".repeat(20))
        .is_ok());
}

#[tokio::test]
async fn when_everything_fails_the_catalog_reason_is_reported_as_before() {
    let fake = Fake::start(|_| not_found(&format!("acestream:{PLACEHOLDER_ID}"), 60)).await;
    let with = provider(&fake);
    let without = AceProvider::new(Arc::new(Identity::generate()), 0);
    let catalog = || async { Err(ResolveError::Catalog("catalog has no such id")) };
    let with = with
        .resolve_content_id_prepared_with_catalog_classified(PLACEHOLDER_ID, catalog())
        .await
        .err()
        .unwrap();
    let without = without
        .resolve_content_id_prepared_with_catalog_classified(PLACEHOLDER_ID, catalog())
        .await
        .err()
        .unwrap();
    assert_eq!(with.kind, without.kind);
    assert_eq!(with.error.to_string(), without.error.to_string());
}

#[tokio::test]
async fn a_bare_infohash_resolves_through_a_resolver_when_the_catalog_cannot() {
    let fake = Fake::start(|_| found(&bare(&format!("btih:{VECTOR_BTIH}")), 300)).await;
    let provider = provider(&fake);
    let info = provider
        .resolve_infohash_with_catalog(VECTOR_BTIH, async {
            Err(ResolveError::Catalog("catalog has no such infohash"))
        })
        .await
        .unwrap();
    assert_eq!(hex::encode(info.infohash), VECTOR_BTIH);
    assert_eq!(
        fake.hits()[0].path,
        format!("/v1/resolve/btih:{VECTOR_BTIH}")
    );
    // Still not in the catalog-only index.
    assert!(provider.infohash_index.get(&info.infohash).is_none());
}

#[tokio::test]
async fn an_untrusted_resolver_without_attester_keys_is_never_told_content_ids() {
    // Spec §9: with trust=none and no client-wide attester keys, no content-id answer from
    // the resolver could be accepted, so it is asked for infohashes only.
    let fake = Fake::start(|hit| {
        if hit.path.contains("btih:") {
            found(&bare(&format!("btih:{VECTOR_BTIH}")), 300)
        } else {
            content_id_answer()
        }
    })
    .await;
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0)
        .with_resolvers(Arc::new(Resolvers::new(&fake.settings("trust=none"))));
    let failed = provider
        .resolve_content_id_with_catalog(PLACEHOLDER_ID, async {
            Err(ResolveError::CatalogNetwork("catalog connect failed"))
        })
        .await;
    assert!(failed.is_err());
    assert!(fake.hits().is_empty(), "the content id was never sent");
    let info = provider
        .resolve_infohash_with_catalog(VECTOR_BTIH, async {
            Err(ResolveError::Catalog("catalog has no such infohash"))
        })
        .await
        .unwrap();
    assert_eq!(hex::encode(info.infohash), VECTOR_BTIH);
    assert_eq!(fake.hits().len(), 1);
}

#[tokio::test]
async fn a_resolver_answer_with_an_unusable_key_never_plays() {
    let junk = crate::resolvers::tests::junk_key_transport();
    let fake = Fake::start(move |_| {
        let set = ace_resolve::record::RecordSet {
            content: ace_resolve::record::ContentRecord::new(
                ace_resolve::record::ACESTREAM_TRANSPORT,
                junk.clone(),
            ),
            ..bare(&format!("acestream:{PLACEHOLDER_ID}"))
        };
        found(&set, 300)
    })
    .await;
    let provider = provider(&fake);
    let failure = provider
        .resolve_content_id_prepared_with_catalog_classified(PLACEHOLDER_ID, async {
            Err(ResolveError::CatalogNetwork("catalog connect failed"))
        })
        .await
        .err()
        .unwrap();
    // The catalog's own failure: the rejected answer is unavailable, not a stream.
    assert!(matches!(failure.error, ProviderError::Network(_)));
}

#[tokio::test]
async fn vod_content_ids_resolve_through_a_resolver() {
    let payload = synthetic_vod_transport();
    let fake = Fake::start(move |_| {
        let set = ace_resolve::record::RecordSet {
            content: ace_resolve::record::ContentRecord::new(
                ace_resolve::record::ACESTREAM_TRANSPORT,
                payload.clone(),
            ),
            ..bare(&format!("acestream:{PLACEHOLDER_ID}"))
        };
        found(&set, 300)
    })
    .await;
    let provider = provider(&fake);
    let info = provider
        .resolve_vod_info_with_catalog(&format!("cid:{PLACEHOLDER_ID}"), async {
            Err(ResolveError::CatalogNetwork("catalog connect failed"))
        })
        .await
        .unwrap();
    assert_eq!(info.total_length, 65_537);
}

fn synthetic_vod_transport() -> Vec<u8> {
    use ace_wire::bencode::Bencode;
    let descriptor: std::collections::BTreeMap<Vec<u8>, Bencode> = [
        ("authmethod", Bencode::Bytes(b"none".to_vec())),
        ("bitrate", Bencode::Int(1_000_000)),
        ("chunk_length", Bencode::Int(16_384)),
        ("length", Bencode::Int(65_537)),
        ("name", Bencode::Bytes(b"Synthetic VOD".to_vec())),
        ("piece_length", Bencode::Int(65_536)),
        ("pieces", Bencode::Bytes(vec![7; 40])),
        ("pubkey", Bencode::Bytes(Vec::new())),
    ]
    .into_iter()
    .map(|(key, value)| (key.as_bytes().to_vec(), value))
    .collect();
    ace_wire::transport::encode_transport(&Bencode::Dict(descriptor))
}

fn down_resolver() -> Reply {
    Reply::json(503, serde_json::json!({"status": "unavailable"})).header("retry-after", "30")
}

#[tokio::test]
async fn an_unplayable_vod_answer_from_a_resolver_leaves_the_catalog_answer() {
    // A live descriptor is acceptable to the protocol but not playable as VOD: the resolver
    // is unavailable for this start, and the slower catalog still answers (spec §5.7).
    let fake = Fake::start(|_| content_id_answer()).await;
    let provider = provider(&fake);
    let info = provider
        .resolve_vod_info_with_catalog(&format!("cid:{PLACEHOLDER_ID}"), async {
            tokio::time::sleep(RESOLVER_STAGGER + Duration::from_millis(500)).await;
            Ok(synthetic_vod_transport())
        })
        .await
        .unwrap();
    assert_eq!(fake.hits().len(), 1, "the resolver answered first");
    assert_eq!(info.total_length, 65_537);
}

#[tokio::test]
async fn a_catalog_not_found_with_a_down_resolver_is_unavailable_not_a_refusal() {
    // Spec §7.2: the combined result is not-found only when every applicable source said so.
    let fake = Fake::start(|_| down_resolver()).await;
    let with = provider(&fake);
    let without = AceProvider::new(Arc::new(Identity::generate()), 0);
    let catalog = || async { Err(ResolveError::Catalog("catalog has no such id")) };
    let refused = without
        .resolve_content_id_prepared_with_catalog_classified(PLACEHOLDER_ID, catalog())
        .await
        .err()
        .unwrap();
    assert!(matches!(refused.error, ProviderError::Backend(_)));
    let failure = with
        .resolve_content_id_prepared_with_catalog_classified(PLACEHOLDER_ID, catalog())
        .await
        .err()
        .unwrap();
    assert_eq!(fake.hits().len(), 1);
    assert!(matches!(failure.error, ProviderError::Network(_)));
    assert_eq!(
        failure.kind,
        StartFailureKind::Resolution(ace_swarm::resolve::ResolveFailureKind::Network)
    );
    let vod = with
        .resolve_vod_info_with_catalog(&format!("cid:{PLACEHOLDER_ID}"), async {
            Err(ResolveError::Catalog("catalog has no such id"))
        })
        .await
        .err()
        .unwrap();
    assert!(matches!(vod, ProviderError::Network(_)), "{vod:?}");
}

#[tokio::test]
async fn a_down_resolver_never_starts_the_infohash_cooldown() {
    let fake = Fake::start(|_| down_resolver()).await;
    let provider = provider(&fake);
    let catalog = || async { Err(ResolveError::Catalog("catalog has no such infohash")) };
    let failure = provider
        .resolve_infohash_with_catalog_classified(VECTOR_BTIH, catalog())
        .await
        .err()
        .unwrap();
    assert_eq!(
        failure.kind,
        StartFailureKind::Resolution(ace_swarm::resolve::ResolveFailureKind::Network)
    );
    assert!(provider.infohash_failures.lock().unwrap().is_empty());
    // Catalog-only: a not-found still refuses the id and starts the cooldown, as before.
    let alone = AceProvider::new(Arc::new(Identity::generate()), 0);
    let refused = alone
        .resolve_infohash_with_catalog_classified(VECTOR_BTIH, catalog())
        .await
        .err()
        .unwrap();
    assert_ne!(refused.kind, StartFailureKind::Cooldown);
    assert_eq!(alone.infohash_failures.lock().unwrap().len(), 1);
}

// The saved-descriptor store is Unix-only.
#[cfg(unix)]
#[tokio::test]
async fn resolver_answers_never_enter_the_saved_descriptors() {
    let fake = Fake::start(|_| content_id_answer()).await;
    let dir = crate::ace_provider::descriptor_fallback::tests::temp_dir();
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0)
        .with_descriptor_fallback(dir.clone(), 8)
        .with_resolvers(Arc::new(Resolvers::new(&fake.settings(""))));
    provider
        .resolve_content_id_with_catalog(PLACEHOLDER_ID, async {
            Err(ResolveError::CatalogNetwork("catalog connect failed"))
        })
        .await
        .unwrap();
    provider.descriptor_fallback.settled().await;
    assert_eq!(provider.descriptor_fallback.len_for_test(), 0);
    let _ = std::fs::remove_dir_all(dir);
}

/// Startup with the catalog blocked: how long a content-id start waits for a descriptor, with
/// and without a resolver. Bounded, local, release mode:
/// `cargo test --release -p ace-engine resolver_startup_measurement -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn resolver_startup_measurement() {
    const RUNS: u32 = 20;
    let fake = Fake::start(|_| content_id_answer()).await;
    let mut with = Duration::ZERO;
    for _ in 0..RUNS {
        // A fresh provider each run: no answer cache.
        let provider = provider(&fake);
        let began = StdInstant::now();
        provider
            .resolve_content_id_with_catalog(PLACEHOLDER_ID, blocked_catalog())
            .await
            .unwrap();
        with += began.elapsed();
    }
    // Without a resolver the start waits for the catalog's own deadline (16 s in production),
    // then fails unless a saved descriptor exists. Measure one bounded run with a 16 s
    // catalog timeout stand-in.
    let without = AceProvider::new(Arc::new(Identity::generate()), 0);
    let began = StdInstant::now();
    let failed = without
        .resolve_content_id_with_catalog(PLACEHOLDER_ID, async {
            tokio::time::sleep(Duration::from_secs(16)).await;
            Err(ResolveError::CatalogNetwork("catalog timeout"))
        })
        .await;
    let without = began.elapsed();
    assert!(failed.is_err());
    eprintln!(
        "catalog blocked: with resolver mean {:?} over {RUNS} runs (stagger {:?}); without resolver {:?} then failure",
        with / RUNS,
        RESOLVER_STAGGER,
        without
    );
}

#[test]
#[ignore]
fn resolution_future_size_measurement() {
    let provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    let step = provider.resolve_content_id_step(PLACEHOLDER_ID, catalog_lookup(String::new()));
    let traced = provider.resolve_content_id_traced(PLACEHOLDER_ID, catalog_lookup(String::new()));
    let infohash = provider.resolve_infohash_step(VECTOR_BTIH, catalog_infohash_info(VECTOR_BTIH));
    eprintln!(
        "future sizes: content-id step {} B, content-id traced {} B, infohash step {} B",
        std::mem::size_of_val(&step),
        std::mem::size_of_val(&traced),
        std::mem::size_of_val(&infohash)
    );
}

/// A provider whose only extra source is the spec's signed bundle (§11.6) as a `file://`
/// entry, checked at the vectors' `now`. Returns the provider and the bundle's directory.
fn bundle_provider(descriptors: Option<std::path::PathBuf>) -> (AceProvider, std::path::PathBuf) {
    const SIGNED: &[u8] =
        include_bytes!("../../../../../tests/vectors/open-resolver/signed.resolver-bundle");
    const SIGNER: &str = "ed4928c628d1c2c6eae90338905995612959273a5c63f93636c14614ac8737d1";
    let dir = std::env::temp_dir().join(format!(
        "outpace-bundle-chain-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("signed.resolver-bundle");
    std::fs::write(&path, SIGNED).unwrap();
    let settings = crate::resolvers::ResolverSettings::parse(
        Some(&format!("file://{} signer={SIGNER}", path.display())),
        None,
        &|_| None,
        &|_| None,
    )
    .unwrap();
    let mut provider = AceProvider::new(Arc::new(Identity::generate()), 0);
    if let Some(descriptors) = descriptors {
        provider = provider.with_descriptor_fallback(descriptors, 8);
    }
    let resolvers = Resolvers::new(&settings).with_clock(|| 1_796_083_200);
    (provider.with_resolvers(Arc::new(resolvers)), dir)
}

#[tokio::test]
async fn a_bundle_answers_a_content_id_with_bundle_provenance_when_the_catalog_cannot() {
    let (provider, dir) = bundle_provider(None);
    let began = StdInstant::now();
    let (resolved, provenance) = provider
        .resolve_content_id_traced(PLACEHOLDER_ID, async {
            Err(ResolveError::CatalogNetwork("catalog connect failed"))
        })
        .await
        .unwrap();
    assert!(began.elapsed() < RESOLVER_STAGGER, "{:?}", began.elapsed());
    assert_eq!(provenance.source, "bundle");
    let ResolvedContentId::Resolver { info, .. } = resolved else {
        panic!("expected a bundle answer");
    };
    assert_eq!(hex::encode(info.infohash), VECTOR_BTIH);
    // Never promoted into the catalog-only stores.
    assert!(provider.resolve_cache.get(PLACEHOLDER_ID).is_none());
    assert!(provider.verified_info_for_infohash(VECTOR_BTIH).is_err());
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn a_healthy_catalog_answers_before_a_bundle_is_read() {
    let (provider, dir) = bundle_provider(None);
    let (_, provenance) = provider
        .resolve_content_id_traced(PLACEHOLDER_ID, async {
            Ok(ace_swarm::resolve::stream_info_from_transport(
                &crate::ace_provider::test_support::synthetic_live_transport(524_288).0,
            )
            .unwrap())
        })
        .await
        .unwrap();
    assert_eq!(provenance.source, "catalog");
    let _ = std::fs::remove_dir_all(dir);
}

// The saved-descriptor store is Unix-only.
#[cfg(unix)]
#[tokio::test]
async fn bundle_answers_never_enter_the_saved_descriptors() {
    let descriptors = crate::ace_provider::descriptor_fallback::tests::temp_dir();
    let (provider, dir) = bundle_provider(Some(descriptors.clone()));
    provider
        .resolve_content_id_with_catalog(PLACEHOLDER_ID, async {
            Err(ResolveError::CatalogNetwork("catalog connect failed"))
        })
        .await
        .unwrap();
    provider.descriptor_fallback.settled().await;
    assert_eq!(provider.descriptor_fallback.len_for_test(), 0);
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(descriptors);
}

/// Startup with the catalog blocked and a bundle configured: how long a content-id start waits
/// for its descriptor (stagger plus the first lookup's validating pass). Bounded, local, release:
/// `cargo test --release -p ace-engine --lib bundle_startup_measurement -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn bundle_startup_measurement() {
    const RUNS: u32 = 20;
    let mut total = Duration::ZERO;
    for _ in 0..RUNS {
        // A fresh provider and bundle source each run: the file is validated every time.
        let (provider, dir) = bundle_provider(None);
        let began = StdInstant::now();
        provider
            .resolve_content_id_with_catalog(PLACEHOLDER_ID, blocked_catalog())
            .await
            .unwrap();
        total += began.elapsed();
        let _ = std::fs::remove_dir_all(dir);
    }
    eprintln!(
        "catalog blocked: with a bundle mean {:?} over {RUNS} runs (stagger {:?})",
        total / RUNS,
        RESOLVER_STAGGER
    );
}
