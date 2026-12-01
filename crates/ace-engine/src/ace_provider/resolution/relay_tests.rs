//! End to end through a relay (#614): a client whose catalog is blocked resolves a content id
//! through an outpace relay, which answers from its own sources. Synthetic ids and vectors only.

use super::*;
use crate::relay::{CatalogFetch, Relay, RelaySettings};
use crate::resolvers::tests::{attested, bare, found, Fake, PLACEHOLDER_ID, VECTOR_BTIH};
use crate::resolvers::{ResolverSettings, Resolvers};

const TOKEN: &str = "relay-token-0123456789";

/// Serve `relay` on loopback for the test's lifetime.
async fn listen(relay: Relay) -> (std::net::SocketAddr, tokio::sync::watch::Sender<bool>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, cancel) = tokio::sync::watch::channel(false);
    tokio::spawn(Arc::new(relay).serve(listener, cancel));
    (addr, stop)
}

fn relay_settings() -> RelaySettings {
    RelaySettings::new("127.0.0.1:0".parse().unwrap())
        .with_token(TOKEN)
        .unwrap()
}

/// A client whose only open resolver is the relay at `addr`.
fn client(addr: std::net::SocketAddr, options: &str, attesters: Option<&str>) -> AceProvider {
    let settings = ResolverSettings::parse(
        Some(&format!("http://{addr} token-env=T {options}")),
        attesters,
        &|_| None,
        &|_| Some(TOKEN.to_owned()),
    )
    .unwrap();
    AceProvider::new(Arc::new(Identity::generate()), 0)
        .with_resolvers(Arc::new(Resolvers::new(&settings)))
}

async fn blocked() -> Result<StreamInfo, ResolveError> {
    Err(ResolveError::CatalogNetwork("catalog connect failed"))
}

#[tokio::test]
async fn a_blocked_client_resolves_through_a_relay_and_its_fake_upstream() {
    // The relay's own catalog is blocked too; its upstream is an open resolver.
    let upstream = Fake::start(|_| found(&bare(&format!("acestream:{PLACEHOLDER_ID}")), 300)).await;
    let upstream_settings = ResolverSettings::parse(
        Some(&format!("http://{}", upstream.addr)),
        None,
        &|_| None,
        &|_| None,
    )
    .unwrap();
    let blocked_catalog: CatalogFetch =
        Arc::new(|_| Box::pin(async { Err(ResolveError::CatalogNetwork("catalog timeout")) }));
    let relay = Relay::new(
        &relay_settings(),
        Arc::new(Resolvers::new(&upstream_settings)),
        Some(blocked_catalog),
        None,
    );
    let (addr, _stop) = listen(relay).await;
    let provider = client(addr, "", None);
    let (resolved, provenance) = provider
        .resolve_content_id_traced(PLACEHOLDER_ID, blocked())
        .await
        .unwrap();
    assert_eq!(provenance.source, "resolver");
    let ResolvedContentId::Resolver { info, attested } = resolved else {
        panic!("expected a resolver answer");
    };
    assert!(!attested);
    assert_eq!(hex::encode(info.infohash), VECTOR_BTIH);
    // The relay forwarded with its loop guard and the upstream saw one lookup.
    assert_eq!(upstream.hits().len(), 1);
    // A relay answer is never promoted into the catalog-only stores.
    assert!(provider.resolve_cache.get(PLACEHOLDER_ID).is_none());
}

#[tokio::test]
async fn a_relays_attestation_vouches_through_a_client_that_does_not_trust_it() {
    // The relay can reach the catalog; the client trusts only the relay's attestation key.
    let payload = attested().content.payload().to_vec();
    let catalog: CatalogFetch = Arc::new(move |_| {
        let payload = payload.clone();
        Box::pin(async move { Ok(payload) })
    });
    let seed = [7; 32];
    let key = ace_resolve::attest::AttestationKey::from_seed(&seed).public();
    let relay = Relay::new(
        &relay_settings().with_attestation_seed(seed),
        Arc::default(),
        Some(catalog),
        None,
    );
    let (addr, _stop) = listen(relay).await;
    let provider = client(addr, "trust=none", Some(&hex::encode(key)));
    let (resolved, provenance) = provider
        .resolve_content_id_traced(PLACEHOLDER_ID, blocked())
        .await
        .unwrap();
    assert_eq!(provenance.source, "resolver");
    let ResolvedContentId::Resolver { info, attested } = resolved else {
        panic!("expected a resolver answer");
    };
    assert!(attested, "vouched for by the relay's attestation");
    assert_eq!(hex::encode(info.infohash), VECTOR_BTIH);
}
