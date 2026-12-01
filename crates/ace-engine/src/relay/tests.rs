//! Relay tests: the router driven in-process, upstream resolvers and relays on loopback, and only
//! the specification's synthetic vectors and the placeholder content id.

use super::*;
use crate::resolvers::tests::{attested, bare, found, not_found, Fake, Reply, PLACEHOLDER_ID};
use crate::resolvers::ResolverSettings;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use tower::ServiceExt;

const TOKEN: &str = "relay-token-0123456789";
const OTHER_TOKEN: &str = "other-token-0123456789";
/// The fixed `now` of the attestation vector (§11).
const NOW: u64 = 1_796_083_200;
/// A synthetic content id other than the placeholder.
const OTHER_ID: &str = "1111111111111111111111111111111111111111";

fn content_id(id: &str) -> String {
    format!("acestream:{id}")
}

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

fn settings() -> RelaySettings {
    RelaySettings::new(loopback()).with_token(TOKEN).unwrap()
}

/// `OUTPACE_RESOLVERS` naming each address, trusted for content ids.
fn upstreams(addrs: &[SocketAddr]) -> ResolverSettings {
    let list = addrs
        .iter()
        .map(|addr| format!("http://{addr} token-env=T"))
        .collect::<Vec<_>>()
        .join(",");
    ResolverSettings::parse(
        (!list.is_empty()).then_some(list.as_str()),
        None,
        &|_| None,
        &|_| Some(TOKEN.to_owned()),
    )
    .unwrap()
}

fn relay(
    settings: &RelaySettings,
    upstream: &[SocketAddr],
    catalog: Option<CatalogFetch>,
) -> Arc<Relay> {
    Arc::new(Relay::new(
        settings,
        Arc::new(Resolvers::new(&upstreams(upstream))),
        catalog,
        None,
    ))
}

/// A catalog that answers every content id with the vector payload, counting lookups.
fn catalog_with(payload: Vec<u8>, calls: Arc<AtomicUsize>) -> CatalogFetch {
    Arc::new(move |_key| {
        calls.fetch_add(1, Ordering::SeqCst);
        let payload = payload.clone();
        Box::pin(async move { Ok(payload) })
    })
}

fn vector_payload() -> Vec<u8> {
    attested().content.payload().to_vec()
}

fn blocked_catalog() -> CatalogFetch {
    Arc::new(|_key| Box::pin(async { Err(ResolveError::CatalogNetwork("catalog timeout")) }))
}

struct Reply2 {
    status: StatusCode,
    headers: HeaderMap,
    body: serde_json::Value,
}

async fn call(
    relay: &Arc<Relay>,
    method: Method,
    path: &str,
    token: Option<&str>,
    body: Option<String>,
) -> Reply2 {
    let mut builder = axum::http::Request::builder().method(method).uri(path);
    if let Some(token) = token {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
    if body.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    let request = builder.body(Body::from(body.unwrap_or_default())).unwrap();
    let response = relay.router().oneshot(request).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = if bytes.is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    Reply2 {
        status,
        headers,
        body,
    }
}

async fn get(relay: &Arc<Relay>, path: &str) -> Reply2 {
    call(relay, Method::GET, path, Some(TOKEN), None).await
}

async fn post(relay: &Arc<Relay>, body: serde_json::Value) -> Reply2 {
    call(
        relay,
        Method::POST,
        "/v1/resolve",
        Some(TOKEN),
        Some(body.to_string()),
    )
    .await
}

fn header<'a>(reply: &'a Reply2, name: &str) -> Option<&'a str> {
    reply
        .headers
        .get(name)
        .and_then(|value| value.to_str().ok())
}

/// Serve `relay` on a loopback socket for the test's lifetime.
async fn listen(relay: Arc<Relay>) -> (SocketAddr, tokio::sync::watch::Sender<bool>) {
    let listener = tokio::net::TcpListener::bind(loopback()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, cancel) = tokio::sync::watch::channel(false);
    tokio::spawn(relay.serve(listener, cancel));
    (addr, stop)
}

#[tokio::test]
async fn a_missing_or_wrong_token_is_refused_but_info_is_open() {
    let relay = relay(&settings(), &[], Some(blocked_catalog()));
    let path = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    let missing = call(&relay, Method::GET, &path, None, None).await;
    assert_eq!(missing.status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        header(&missing, "www-authenticate"),
        Some(r#"Bearer realm="open-resolver""#)
    );
    assert_eq!(missing.body["error"]["code"], "unauthorized");
    let wrong = call(&relay, Method::GET, &path, Some(OTHER_TOKEN), None).await;
    assert_eq!(wrong.status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        header(&wrong, "www-authenticate"),
        Some(r#"Bearer realm="open-resolver", error="invalid_token""#)
    );
    // Neither reply echoes the token or the name.
    for reply in [&missing, &wrong] {
        let text = reply.body.to_string();
        assert!(!text.contains(OTHER_TOKEN) && !text.contains(PLACEHOLDER_ID));
        assert_eq!(header(reply, "cache-control"), Some("no-store"));
    }
    let batch = call(&relay, Method::POST, "/v1/resolve", None, Some("{}".into())).await;
    assert_eq!(batch.status, StatusCode::UNAUTHORIZED);
    let info = call(&relay, Method::GET, "/v1/info", None, None).await;
    assert_eq!(info.status, StatusCode::OK);
    assert_eq!(info.body["protocol"], "open-resolver");
    assert_eq!(info.body["version"], 1);
    assert_eq!(
        info.body["namespaces"],
        serde_json::json!(["key", "acestream"])
    );
    assert_eq!(info.body["limits"]["max_batch_names"], 32);
    assert_eq!(info.body["features"], serde_json::json!(["records-put"]));
}

#[test]
fn a_relay_never_faces_a_network_without_tokens() {
    let env = |vars: &'static [(&'static str, &'static str)]| {
        move |name: &str| -> Option<std::ffi::OsString> {
            vars.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).into())
        }
    };
    let no_file = |_: &std::path::Path| None;
    // Off unless the bind is set; its other settings alone are a mistake.
    assert_eq!(RelaySettings::parse(&env(&[]), &no_file), Ok(None));
    assert!(RelaySettings::parse(&env(&[("OUTPACE_RESOLVER_TOKENS", TOKEN)]), &no_file).is_err());
    // Loopback without tokens is allowed; any other address is refused.
    let local = RelaySettings::parse(
        &env(&[("OUTPACE_RESOLVER_BIND", "127.0.0.1:8653")]),
        &no_file,
    )
    .unwrap()
    .unwrap();
    assert_eq!(local.token_count(), 0);
    for bind in ["0.0.0.0:8653", "[::]:8653", "192.0.2.10:8653"] {
        let vars: &'static [(&str, &str)] =
            Box::leak(vec![("OUTPACE_RESOLVER_BIND", bind)].into_boxed_slice());
        let refused = RelaySettings::parse(&env(vars), &no_file).unwrap_err();
        assert!(refused.contains("OUTPACE_RESOLVER_TOKENS"), "{refused}");
        assert!(RelaySettings::new(bind.parse().unwrap())
            .validate()
            .is_err());
    }
    // With tokens, from the variable or a file, it starts; tokens never show in diagnostics.
    let open = RelaySettings::parse(
        &env(&[
            ("OUTPACE_RESOLVER_BIND", "0.0.0.0:8653"),
            (
                "OUTPACE_RESOLVER_TOKENS",
                "relay-token-0123456789, second-token-0123456",
            ),
            ("OUTPACE_RESOLVER_TOKENS_FILE", "tokens"),
        ]),
        &|_| Some("# operator\nthird-token-01234567\n\n".to_owned()),
    )
    .unwrap()
    .unwrap();
    assert_eq!(open.token_count(), 3);
    assert!(!format!("{open:?}").contains("relay-token"));
    let short = RelaySettings::parse(
        &env(&[
            ("OUTPACE_RESOLVER_BIND", "0.0.0.0:8653"),
            ("OUTPACE_RESOLVER_TOKENS", "short"),
        ]),
        &no_file,
    )
    .unwrap_err();
    assert!(!short.contains("short"), "{short}");
    // Limits are checked.
    for (name, value) in [
        ("OUTPACE_RESOLVER_RATE", "31"),
        ("OUTPACE_RESOLVER_CACHE_ENTRIES", "16385"),
    ] {
        let vars: &'static [(&str, &str)] = Box::leak(
            vec![("OUTPACE_RESOLVER_BIND", "127.0.0.1:8653"), (name, value)].into_boxed_slice(),
        );
        assert!(
            RelaySettings::parse(&env(vars), &no_file).is_err(),
            "{name}"
        );
    }
    let key = RelaySettings::parse(
        &env(&[
            ("OUTPACE_RESOLVER_BIND", "127.0.0.1:8653"),
            ("OUTPACE_RESOLVER_ATTESTATION_KEY_FILE", "key"),
        ]),
        &|_| Some("02".repeat(32)),
    )
    .unwrap()
    .unwrap();
    assert!(!format!("{key:?}").contains("0202"));
}

#[test]
fn private_peer_mode_refuses_a_relay() {
    let config = crate::config::Config {
        peer_policy: ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some("192.0.2.1:8621"))
            .unwrap(),
        enable_inbound: false,
        enable_port_mapping: false,
        relay: Some(RelaySettings::new("127.0.0.1:8653".parse().unwrap())),
        ..Default::default()
    };
    let refused = crate::private_network::validate_private_config(&config, &[]).unwrap_err();
    assert!(format!("{refused}").contains("resolver_relay"), "{refused}");
}

#[tokio::test]
async fn every_name_counts_toward_its_tokens_rate_limit() {
    let mut settings = settings().with_token(OTHER_TOKEN).unwrap();
    settings.rate_per_minute = MIN_RATE_FOR_TESTS;
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = relay(&settings, &[], Some(catalog_with(vector_payload(), calls)));
    let path = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    for _ in 0..MIN_RATE_FOR_TESTS {
        assert_eq!(get(&relay, &path).await.status, StatusCode::OK);
    }
    let limited = get(&relay, &path).await;
    assert_eq!(limited.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(limited.body["error"]["code"], "rate_limited");
    assert!(header(&limited, "retry-after").is_some_and(|wait| wait.parse::<u64>().unwrap() >= 1));
    // Another token has its own bucket, and a full batch costs every name.
    let names: Vec<String> = (0..MAX_BATCH_NAMES)
        .map(|index| content_id(&format!("{index:040x}")))
        .collect();
    let body = serde_json::json!({ "names": names }).to_string();
    let batch = call(
        &relay,
        Method::POST,
        "/v1/resolve",
        Some(OTHER_TOKEN),
        Some(body.clone()),
    )
    .await;
    assert_eq!(batch.status, StatusCode::OK);
    let again = call(&relay, Method::GET, &path, Some(OTHER_TOKEN), None).await;
    assert_eq!(again.status, StatusCode::TOO_MANY_REQUESTS);
}

const MIN_RATE_FOR_TESTS: u32 = settings::MIN_RATE;

#[tokio::test]
async fn catalog_answers_are_the_relays_own_and_cached() {
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = relay(
        &settings(),
        &[],
        Some(catalog_with(vector_payload(), Arc::clone(&calls))),
    );
    let path = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    let first = get(&relay, &path).await;
    assert_eq!(first.status, StatusCode::OK);
    assert_eq!(first.body["status"], "found");
    assert_eq!(first.body["name"], content_id(PLACEHOLDER_ID));
    assert_eq!(first.body["chain"], serde_json::json!([]));
    assert_eq!(
        first.body["provenance"],
        serde_json::json!({"origin": "catalog", "hops": 0})
    );
    assert_eq!(first.body["ttl"], CATALOG_TTL.as_secs());
    assert_eq!(first.body["stale"], false);
    assert_eq!(
        header(&first, "cache-control"),
        Some(
            format!(
                "private, max-age={}, stale-if-error={STALE_LIMIT}",
                CATALOG_TTL.as_secs()
            )
            .as_str()
        )
    );
    let etag = header(&first, "etag").unwrap().to_owned();
    assert!(etag.starts_with('"') && etag.ends_with('"'));
    // A client checks it like any other answer.
    let set = RecordSet::decode(
        serde_json::json!({
            "name": first.body["name"],
            "chain": first.body["chain"],
            "content": first.body["content"],
            "provenance": first.body["provenance"],
        })
        .to_string()
        .as_bytes(),
    )
    .unwrap();
    assert_eq!(set.content.payload(), vector_payload());
    // A cache hit: the catalog is not asked again.
    let second = get(&relay, &path).await;
    assert_eq!(second.status, StatusCode::OK);
    assert_eq!(header(&second, "etag"), Some(etag.as_str()));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    // Revalidation with the validator.
    let request = axum::http::Request::get(&path)
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("if-none-match", &etag)
        .body(Body::empty())
        .unwrap();
    let response = relay.router().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    assert!(response.headers().get("cache-control").is_some());
    // Unusual names and namespaces it does not serve.
    let unsupported = get(&relay, &format!("/v1/resolve/btih:{PLACEHOLDER_ID}")).await;
    assert_eq!(unsupported.status, StatusCode::BAD_REQUEST);
    assert_eq!(unsupported.body["error"]["code"], "unsupported_namespace");
    let invalid = get(&relay, "/v1/resolve/acestream:0123").await;
    assert_eq!(invalid.body["error"]["code"], "invalid_name");
    // Percent-encoded and uppercase forms normalise to the same name.
    let encoded = get(
        &relay,
        &format!("/v1/resolve/ACESTREAM%3A{}", PLACEHOLDER_ID.to_uppercase()),
    )
    .await;
    assert_eq!(encoded.status, StatusCode::OK);
    assert_eq!(encoded.body["name"], content_id(PLACEHOLDER_ID));
}

#[tokio::test]
async fn unusable_catalog_descriptors_and_misses_are_definitive_not_found() {
    let junk = crate::resolvers::tests::junk_key_transport();
    let relay = relay(
        &settings(),
        &[],
        Some(catalog_with(junk, Arc::new(AtomicUsize::new(0)))),
    );
    let reply = get(
        &relay,
        &format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID)),
    )
    .await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND);
    assert_eq!(reply.body["status"], "not_found");
    assert_eq!(reply.body["negative_ttl"], DEFAULT_NEGATIVE_TTL);
    assert_eq!(
        header(&reply, "cache-control"),
        Some(format!("private, max-age={DEFAULT_NEGATIVE_TTL}").as_str())
    );
    let missing: CatalogFetch =
        Arc::new(|_| Box::pin(async { Err(ResolveError::Catalog("content id not found")) }));
    let relay = Arc::new(Relay::new(&settings(), Arc::default(), Some(missing), None));
    let reply = get(
        &relay,
        &format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID)),
    )
    .await;
    assert_eq!(reply.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn unavailable_sources_give_a_per_lookup_504() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let catalog: CatalogFetch = Arc::new(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(ResolveError::CatalogNetwork("catalog timeout")) })
    });
    let fake = Fake::start(|_| {
        Reply::json(503, serde_json::json!({"status": "unavailable"})).header("retry-after", "60")
    })
    .await;
    let relay = relay(&settings(), &[fake.addr], Some(catalog));
    let path = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    for _ in 0..2 {
        let reply = get(&relay, &path).await;
        // The relay itself works: `504`, about this lookup, with no `Retry-After` for a client
        // to remember it by.
        assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(reply.body["status"], "unavailable");
        assert_eq!(reply.body["reason"], "upstream_unavailable");
        assert_eq!(reply.body["name"], content_id(PLACEHOLDER_ID));
        assert_eq!(reply.body["retry_after"], 0);
        assert_eq!(header(&reply, "retry-after"), None);
        assert_eq!(header(&reply, "cache-control"), Some("no-store"));
    }
    // The relay remembers its own sources down: neither is asked a second time.
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(fake.hits().len(), 1);
}

#[tokio::test]
async fn upstream_answers_keep_their_records_and_provenance_and_a_miss_is_relayed() {
    let answer = attested();
    let fake = Fake::start(move |hit| {
        if hit.path.ends_with(PLACEHOLDER_ID) {
            found(&answer, 300)
        } else {
            not_found(&content_id(OTHER_ID), 120)
        }
    })
    .await;
    let resolvers = Arc::new(Resolvers::new(&upstreams(&[fake.addr])).with_clock(|| NOW));
    let relay = Arc::new(Relay::with_clock(
        &settings(),
        resolvers,
        None,
        None,
        || NOW,
    ));
    let reply = get(
        &relay,
        &format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID)),
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK);
    let original = attested().to_json();
    // The attestation passes through byte for byte; the claimed origin stays, one hop more.
    assert_eq!(reply.body["chain"], original["chain"]);
    assert_eq!(reply.body["content"], original["content"]);
    assert_eq!(
        reply.body["provenance"],
        serde_json::json!({"origin": "catalog", "hops": 1})
    );
    assert_eq!(reply.body["ttl"], 300);
    // The request carried the relay's token for that upstream.
    assert_eq!(
        fake.hits()[0].authorization.as_deref(),
        Some(format!("Bearer {TOKEN}").as_str())
    );
    let miss = get(&relay, &format!("/v1/resolve/{}", content_id(OTHER_ID))).await;
    assert_eq!(miss.status, StatusCode::NOT_FOUND);
    assert_eq!(miss.body["negative_ttl"], 120);
    // With an upstream it serves every namespace.
    let info = get(&relay, "/v1/info").await;
    assert_eq!(
        info.body["namespaces"],
        serde_json::json!(["sha256", "btih", "key", "acestream"])
    );
}

#[tokio::test]
async fn a_stale_answer_is_served_only_after_its_source_fails_and_never_stored() {
    let name = content_id(PLACEHOLDER_ID);
    let answer = bare(&name);
    let healthy = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let state = Arc::clone(&healthy);
    let fake = Fake::start(move |_| {
        if state.load(Ordering::SeqCst) {
            found(&answer, 1)
        } else {
            Reply::json(503, serde_json::json!({"status": "unavailable"}))
        }
    })
    .await;
    let relay = relay(&settings(), &[fake.addr], None);
    let path = format!("/v1/resolve/{name}");
    let fresh = get(&relay, &path).await;
    assert_eq!(
        (fresh.status, fresh.body["stale"].clone()),
        (StatusCode::OK, false.into())
    );
    // The ttl runs out and the upstream fails: the cached answer is served stale, ttl 0.
    tokio::time::sleep(Duration::from_millis(2_100)).await;
    healthy.store(false, Ordering::SeqCst);
    let stale = get(&relay, &path).await;
    assert_eq!(stale.status, StatusCode::OK);
    assert_eq!(stale.body["stale"], true);
    assert_eq!(stale.body["ttl"], 0);
    assert_eq!(header(&stale, "cache-control"), Some("private, max-age=0"));
    assert_eq!(stale.body["provenance"]["hops"], 1);
    // The stale answer did not restart the clock: the entry's fetch time is unchanged.
    let entry = relay.cache.get(&Name::parse(&name).unwrap()).unwrap();
    assert!(entry.fetched + entry.ttl <= unix_now());
}

#[tokio::test]
async fn ttl_zero_and_stale_upstream_answers_are_relayed_once_and_never_stored() {
    let name = content_id(PLACEHOLDER_ID);
    let fake = Fake::start(move |hit| {
        let mut reply = found(&bare(&hit.path["/v1/resolve/".len()..]), 0);
        if hit.path.contains("acestream") {
            let mut body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
            body["ttl"] = 300.into();
            body["stale"] = true.into();
            reply.body = serde_json::to_vec(&body).unwrap();
        }
        reply
    })
    .await;
    let relay = relay(&settings(), &[fake.addr], None);
    for _ in 0..2 {
        let reply = get(&relay, &format!("/v1/resolve/{name}")).await;
        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(reply.body["ttl"], 0);
    }
    let btih = format!("btih:{}", crate::resolvers::tests::VECTOR_BTIH);
    for _ in 0..2 {
        let reply = get(&relay, &format!("/v1/resolve/{btih}")).await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        assert_eq!(reply.body["ttl"], 0);
    }
    // Nothing was cached, so every lookup went upstream.
    assert_eq!(fake.hits().len(), 4);
    assert_eq!(relay.cache.len(), 0);
}

#[tokio::test]
async fn batches_are_bounded_and_answered_in_order() {
    let calls = Arc::new(AtomicUsize::new(0));
    let catalog: CatalogFetch = {
        let calls = Arc::clone(&calls);
        let payload = vector_payload();
        Arc::new(move |key| {
            calls.fetch_add(1, Ordering::SeqCst);
            let payload = payload.clone();
            Box::pin(async move {
                if hex::encode(key) == PLACEHOLDER_ID {
                    Ok(payload)
                } else {
                    Err(ResolveError::Catalog("content id not found"))
                }
            })
        })
    };
    let relay = relay(&settings(), &[], Some(catalog));
    let ok = post(
        &relay,
        serde_json::json!({"names": [content_id(OTHER_ID), content_id(PLACEHOLDER_ID)]}),
    )
    .await;
    assert_eq!(ok.status, StatusCode::OK);
    assert_eq!(header(&ok, "cache-control"), Some("no-store"));
    let results = ok.body["results"].as_array().unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["status"], "not_found");
    assert_eq!(results[0]["name"], content_id(OTHER_ID));
    assert_eq!(results[1]["status"], "found");
    assert_eq!(results[1]["name"], content_id(PLACEHOLDER_ID));
    let error = |reply: &Reply2| {
        (
            reply.status,
            reply.body["error"]["code"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            reply.body["error"]["index"].as_u64(),
        )
    };
    let too_many: Vec<String> = (0..=MAX_BATCH_NAMES)
        .map(|index| content_id(&format!("{index:040x}")))
        .collect();
    let reply = post(&relay, serde_json::json!({ "names": too_many })).await;
    assert_eq!(
        error(&reply),
        (StatusCode::PAYLOAD_TOO_LARGE, "too_many_names".into(), None)
    );
    let reply = post(&relay, serde_json::json!({ "names": [] })).await;
    assert_eq!(
        error(&reply),
        (StatusCode::BAD_REQUEST, "invalid_request".into(), None)
    );
    let reply = post(
        &relay,
        serde_json::json!({ "names": [content_id(PLACEHOLDER_ID), "x-example:1"] }),
    )
    .await;
    assert_eq!(
        error(&reply),
        (
            StatusCode::BAD_REQUEST,
            "unsupported_namespace".into(),
            Some(1)
        )
    );
    let reply = post(
        &relay,
        serde_json::json!({ "names": [content_id(PLACEHOLDER_ID), "acestream:0123"] }),
    )
    .await;
    assert_eq!(
        error(&reply),
        (StatusCode::BAD_REQUEST, "invalid_name".into(), Some(1))
    );
    let reply = post(
        &relay,
        serde_json::json!({ "names": [content_id(PLACEHOLDER_ID), content_id(&PLACEHOLDER_ID.to_uppercase())] }),
    )
    .await;
    assert_eq!(
        error(&reply),
        (StatusCode::BAD_REQUEST, "invalid_request".into(), Some(1))
    );
    let huge = format!(
        "{{\"names\":[\"{}\"]}}",
        "a".repeat(MAX_BATCH_REQUEST_BYTES)
    );
    let reply = call(&relay, Method::POST, "/v1/resolve", Some(TOKEN), Some(huge)).await;
    assert_eq!(
        error(&reply),
        (StatusCode::PAYLOAD_TOO_LARGE, "too_large".into(), None)
    );
    let duplicate_member = r#"{"names":["a"],"names":["b"]}"#.to_owned();
    let reply = call(
        &relay,
        Method::POST,
        "/v1/resolve",
        Some(TOKEN),
        Some(duplicate_member),
    )
    .await;
    assert_eq!(
        error(&reply),
        (StatusCode::BAD_REQUEST, "invalid_request".into(), None)
    );
    let request = axum::http::Request::post("/v1/resolve")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "text/plain")
        .body(Body::from(
            serde_json::json!({"names": [content_id(PLACEHOLDER_ID)]}).to_string(),
        ))
        .unwrap();
    let response = relay.router().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    // Only the two names of the valid batch reached the catalog; the placeholder was cached.
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn nothing_enumerates_and_publishing_takes_only_key_names() {
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = relay(
        &settings(),
        &[],
        Some(catalog_with(vector_payload(), calls)),
    );
    // Put a name in the cache first: no other route may reveal it.
    assert_eq!(
        get(
            &relay,
            &format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID))
        )
        .await
        .status,
        StatusCode::OK
    );
    for path in [
        "/",
        "/v1",
        "/v1/",
        "/v1/resolve/",
        "/v1/list",
        "/v1/names",
        "/v1/cache",
        "/v1/search?q=a",
        "/v1/records",
        "/v2/resolve/acestream:0",
    ] {
        let reply = get(&relay, path).await;
        assert_eq!(reply.status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(reply.body["error"]["code"], "not_found", "{path}");
        assert!(!reply.body.to_string().contains(PLACEHOLDER_ID), "{path}");
    }
    // A prefix is not a name, and a query never widens a lookup.
    let prefix = get(&relay, "/v1/resolve/acestream:0123").await;
    assert_eq!(prefix.body["error"]["code"], "invalid_name");
    let query = get(
        &relay,
        &format!("/v1/resolve/{}?all=1", content_id(OTHER_ID)),
    )
    .await;
    assert!(!query.body.to_string().contains(PLACEHOLDER_ID));
    // Publishing takes only self-certifying names; unknown methods are refused.
    let put = call(
        &relay,
        Method::PUT,
        &format!("/v1/records/{}", content_id(PLACEHOLDER_ID)),
        Some(TOKEN),
        Some("{}".into()),
    )
    .await;
    assert_eq!(put.status, StatusCode::FORBIDDEN);
    assert_eq!(put.body["error"]["code"], "not_self_certifying");
    for (method, path) in [
        (
            Method::DELETE,
            format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID)),
        ),
        (Method::GET, "/v1/resolve".to_owned()),
        (Method::POST, "/v1/info".to_owned()),
        (
            Method::GET,
            format!("/v1/records/{}", content_id(PLACEHOLDER_ID)),
        ),
    ] {
        let reply = call(&relay, method.clone(), &path, Some(TOKEN), None).await;
        assert_eq!(
            reply.status,
            StatusCode::METHOD_NOT_ALLOWED,
            "{method} {path}"
        );
    }
}

#[tokio::test]
async fn a_relay_chained_to_a_relay_adds_a_hop_each() {
    let calls = Arc::new(AtomicUsize::new(0));
    // B answers from its catalog; A has no catalog and asks B.
    let b = relay(
        &settings(),
        &[],
        Some(catalog_with(vector_payload(), Arc::clone(&calls))),
    );
    let (b_addr, _stop_b) = listen(b).await;
    let a = relay(&settings(), &[b_addr], None);
    let (a_addr, _stop_a) = listen(Arc::clone(&a)).await;
    // C asks A over the network too: catalog → B (hops 0) → A (1) → C (2).
    let c = relay(&settings(), &[a_addr], None);
    let reply = get(&c, &format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID))).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.body["provenance"],
        serde_json::json!({"origin": "catalog", "hops": 2})
    );
    assert_eq!(reply.body["chain"], serde_json::json!([]));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_relay_that_forwards_to_itself_detects_the_loop() {
    let listener = tokio::net::TcpListener::bind(loopback()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let relay = relay(&settings(), &[addr], None);
    let (stop, cancel) = tokio::sync::watch::channel(false);
    tokio::spawn(Arc::clone(&relay).serve(listener, cancel));
    let began = std::time::Instant::now();
    let reply = get(
        &relay,
        &format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID)),
    )
    .await;
    // The inner request names this relay and is refused at once: no fan-out, no timeout. The
    // refusal is about this lookup, so the relay passes `508 hop_limit` on and remembers nothing.
    assert_eq!(reply.status, StatusCode::LOOP_DETECTED);
    assert_eq!(reply.body["error"]["code"], "hop_limit");
    assert!(
        began.elapsed() < Duration::from_secs(4),
        "{:?}",
        began.elapsed()
    );
    // A request that already passed the relay limit is answered but not forwarded.
    let request = axum::http::Request::get(format!("/v1/resolve/{}", content_id(OTHER_ID)))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header(
            "open-resolver-via",
            "0000000000000001,0000000000000002,0000000000000003,0000000000000004",
        )
        .body(Body::empty())
        .unwrap();
    let response = relay.router().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::LOOP_DETECTED);
    // And one naming this relay is refused.
    let request = axum::http::Request::get(format!("/v1/resolve/{}", content_id(OTHER_ID)))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("open-resolver-via", &*relay.id)
        .body(Body::empty())
        .unwrap();
    let response = relay.router().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::LOOP_DETECTED);
    drop(stop);
}

#[tokio::test]
async fn an_attestation_key_attests_every_content_id_answer() {
    let settings = settings().with_attestation_seed([2; 32]);
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = Arc::new(Relay::with_clock(
        &settings,
        Arc::default(),
        Some(catalog_with(vector_payload(), calls)),
        None,
        || NOW,
    ));
    let info = get(&relay, "/v1/info").await;
    let key = AttestationKey::from_seed(&[2; 32]).public();
    assert_eq!(
        info.body["attestation_keys"],
        serde_json::json!([hex::encode(key)])
    );
    let reply = get(
        &relay,
        &format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID)),
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK);
    // The relay's attestation for the vector name, content and time is the vector's own.
    let vector = attested().to_json();
    assert_eq!(reply.body["chain"], vector["chain"]);
    assert_eq!(reply.body["provenance"]["origin"], "catalog");
}

#[cfg(unix)]
#[tokio::test]
async fn the_cache_survives_a_restart_and_follows_the_configuration() {
    let dir = std::env::temp_dir().join(format!(
        "outpace-relay-cache-{:016x}",
        rand::random::<u64>()
    ));
    let calls = Arc::new(AtomicUsize::new(0));
    let first = Relay::new(
        &settings(),
        Arc::default(),
        Some(catalog_with(vector_payload(), Arc::clone(&calls))),
        Some(&dir),
    );
    let first = Arc::new(first);
    let path = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    assert_eq!(get(&first, &path).await.status, StatusCode::OK);
    first.cache.flush();
    drop(first);
    // Restarted, with the catalog now blocked: the saved answer is still fresh.
    let second = reopen(&dir, Some(blocked_catalog())).await;
    let reply = get(&second, &path).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.body["stale"], false);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    second.cache.flush();
    drop(second);
    // Restarted without the source that delivered it: the entry is dropped.
    let third = reopen(&dir, None).await;
    assert_eq!(third.cache.len(), 0);
    drop(third);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A relay on `dir` once the previous owner's writer has let go of the directory lock: the
/// cache must hold the lock, or a restore test would pass on an empty memory-only cache.
#[cfg(unix)]
async fn reopen(dir: &std::path::Path, catalog: Option<CatalogFetch>) -> Arc<Relay> {
    for _ in 0..100 {
        let relay = Relay::new(&settings(), Arc::default(), catalog.clone(), Some(dir));
        if relay.cache.is_persistent() {
            return Arc::new(relay);
        }
        drop(relay);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the cache directory stayed locked");
}

#[tokio::test]
async fn the_cache_is_bounded() {
    let mut settings = settings();
    settings.cache_entries = 2;
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = relay(&settings, &[], Some(catalog_with(vector_payload(), calls)));
    for index in 0..5u8 {
        let id = format!("{:040x}", u128::from(index) + 1);
        assert_eq!(
            get(&relay, &format!("/v1/resolve/{}", content_id(&id)))
                .await
                .status,
            StatusCode::OK
        );
    }
    assert_eq!(relay.cache.len(), 2);
}

/// Bounded synthetic benchmark of a cache hit: the handler alone, then over a keep-alive
/// loopback connection. Run in release mode:
/// `cargo test --release --locked -p ace-engine relay_cache_hit_measurement -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "measurement"]
async fn relay_cache_hit_measurement() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    const ROUNDS: usize = 20_000;
    let calls = Arc::new(AtomicUsize::new(0));
    // Every request counts toward the rate limit: allow the whole run.
    let mut settings = settings();
    settings.rate_per_minute = settings::MAX_RATE;
    let relay = relay(
        &settings,
        &[],
        Some(catalog_with(vector_payload(), Arc::clone(&calls))),
    );
    let path = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    assert_eq!(get(&relay, &path).await.status, StatusCode::OK);
    let router = relay.router();
    let began = std::time::Instant::now();
    for _ in 0..ROUNDS {
        let request = axum::http::Request::get(&path)
            .header("authorization", format!("Bearer {TOKEN}"))
            .body(Body::empty())
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(body.len() > 400);
    }
    let handler = began.elapsed() / ROUNDS as u32;

    let (addr, _stop) = listen(Arc::clone(&relay)).await;
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let request =
        format!("GET {path} HTTP/1.1\r\nhost: relay\r\nauthorization: Bearer {TOKEN}\r\n\r\n");
    let mut buffer = vec![0u8; 16 * 1024];
    let mut samples = Vec::with_capacity(ROUNDS);
    for round in 0..ROUNDS {
        // The relay closes a connection after MAX_REQUESTS: reconnect (outside the sample).
        if round > 0 && round % listen::MAX_REQUESTS == 0 {
            stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            stream.set_nodelay(true).unwrap();
        }
        let start = std::time::Instant::now();
        stream.write_all(request.as_bytes()).await.unwrap();
        // Read one response: headers, then exactly content-length bytes.
        let mut read = 0;
        loop {
            let got = stream.read(&mut buffer[read..]).await.unwrap();
            assert!(got > 0, "the relay closed the connection mid-response");
            read += got;
            let text = &buffer[..read];
            if let Some(end) = text.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = std::str::from_utf8(&text[..end])
                    .unwrap()
                    .to_ascii_lowercase();
                let length: usize = head
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length: "))
                    .unwrap()
                    .parse()
                    .unwrap();
                if read >= end + 4 + length {
                    break;
                }
            }
        }
        samples.push(start.elapsed());
    }
    samples.sort();
    let at = |q: f64| samples[((samples.len() - 1) as f64 * q) as usize];
    println!(
        "relay cache hit: handler {handler:?}/request; loopback keep-alive p50 {:?} p99 {:?} max {:?} over {ROUNDS} requests; catalog lookups {}",
        at(0.5),
        at(0.99),
        at(1.0),
        calls.load(Ordering::SeqCst)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// Regression (#632 review): a token holder forging `Open-Resolver-Via` must not make a relay
/// remember its upstream as down for everyone else.
#[tokio::test]
async fn a_forged_via_never_marks_an_upstream_down() {
    // A → B → C, where C answers from its catalog.
    let calls = Arc::new(AtomicUsize::new(0));
    let c = relay(
        &settings(),
        &[],
        Some(catalog_with(vector_payload(), Arc::clone(&calls))),
    );
    let (c_addr, _stop_c) = listen(c).await;
    let b = relay(&settings(), &[c_addr], None);
    let (b_addr, _stop_b) = listen(b).await;
    let a = relay(&settings(), &[b_addr], None);
    let path = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    // Three made-up relays: A forwards with four, so B may not forward to C.
    let request = axum::http::Request::get(&path)
        .header("authorization", format!("Bearer {TOKEN}"))
        .header(
            "open-resolver-via",
            "00000000000000a1,00000000000000a2,00000000000000a3",
        )
        .body(Body::empty())
        .unwrap();
    let response = a.router().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::LOOP_DETECTED);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    // An honest lookup right after goes through: B was not remembered down.
    let honest = get(&a, &path).await;
    assert_eq!(honest.status, StatusCode::OK, "{}", honest.body);
    assert_eq!(honest.body["provenance"]["hops"], 2);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn info_lists_only_what_some_source_answers() {
    // An upstream that may not vouch for content ids and no client-wide attester keys: it is
    // never asked for content ids, and with no catalog the relay does not offer them.
    let fake = Fake::start(|_| Reply::json(503, serde_json::json!({}))).await;
    let untrusted = ResolverSettings::parse(
        Some(&format!("http://{} trust=none", fake.addr)),
        None,
        &|_| None,
        &|_| None,
    )
    .unwrap();
    let relay = Arc::new(Relay::new(
        &settings(),
        Arc::new(Resolvers::new(&untrusted)),
        None,
        None,
    ));
    let info = get(&relay, "/v1/info").await;
    assert_eq!(
        info.body["namespaces"],
        serde_json::json!(["sha256", "btih", "key"])
    );
    let reply = get(
        &relay,
        &format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID)),
    )
    .await;
    assert_eq!(reply.body["error"]["code"], "unsupported_namespace");
    // With an attester key set it is asked, but an unattested answer from it does not apply:
    // no source applied, so the namespace is unsupported, not unavailable.
    let name = content_id(PLACEHOLDER_ID);
    let answering = Fake::start(move |_| found(&bare(&name), 300)).await;
    let attested_only = ResolverSettings::parse(
        Some(&format!("http://{} trust=none", answering.addr)),
        Some("8139770ea87d175f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394"),
        &|_| None,
        &|_| None,
    )
    .unwrap();
    let relay = Arc::new(Relay::new(
        &settings(),
        Arc::new(Resolvers::new(&attested_only)),
        None,
        None,
    ));
    let reply = get(
        &relay,
        &format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID)),
    )
    .await;
    assert_eq!(reply.status, StatusCode::BAD_REQUEST);
    assert_eq!(reply.body["error"]["code"], "unsupported_namespace");
}

#[test]
fn an_attestation_key_file_others_can_read_is_refused() {
    let env = |name: &str| -> Option<std::ffi::OsString> {
        match name {
            "OUTPACE_RESOLVER_BIND" => Some("127.0.0.1:8653".into()),
            "OUTPACE_RESOLVER_ATTESTATION_KEY_FILE" => Some("key".into()),
            _ => None,
        }
    };
    let seed = "02".repeat(32);
    let read = |_: &std::path::Path| Some(seed.clone());
    // World-readable, or writable by anyone but the owner: refused.
    for mode in [0o100644, 0o100604, 0o100660, 0o100602, 0o100620] {
        let refused = RelaySettings::parse_with(&env, &read, &|_| Some(mode)).unwrap_err();
        assert!(refused.contains("chmod 600"), "{refused}");
        assert!(!refused.contains("0202"), "{refused}");
    }
    // Owner-only or group-readable (a secret mount's 0440/0640): accepted.
    for mode in [0o100600, 0o100400, 0o100640, 0o100440] {
        let accepted = RelaySettings::parse_with(&env, &read, &|_| Some(mode))
            .unwrap()
            .unwrap();
        assert!(accepted.attestation.is_some());
    }
}

/// #674: the relay's `*_FILE` settings are paths and accept a non-UTF-8 value; its text
/// settings reject one, naming the variable.
#[cfg(unix)]
#[test]
fn relay_file_settings_accept_non_utf8_paths() {
    use std::os::unix::ffi::OsStrExt;
    let raw = std::ffi::OsStr::from_bytes(b"/run/secrets/tokens-\xff");
    let env = |name: &str| -> Option<std::ffi::OsString> {
        match name {
            "OUTPACE_RESOLVER_BIND" => Some("127.0.0.1:8653".into()),
            "OUTPACE_RESOLVER_TOKENS_FILE" => Some(raw.to_owned()),
            _ => None,
        }
    };
    let read = |path: &std::path::Path| {
        (path.as_os_str() == raw).then(|| "relay-token-0123456789\n".to_owned())
    };
    let settings = RelaySettings::parse(&env, &read).unwrap().unwrap();
    assert_eq!(settings.token_count(), 1);

    // Without the bind, a non-UTF-8 path still counts as set.
    let unbound = |name: &str| (name == "OUTPACE_RESOLVER_TOKENS_FILE").then(|| raw.to_owned());
    assert_eq!(
        RelaySettings::parse(&unbound, &read).unwrap_err(),
        "OUTPACE_RESOLVER_TOKENS_FILE needs OUTPACE_RESOLVER_BIND"
    );

    let rate = |name: &str| match name {
        "OUTPACE_RESOLVER_BIND" => Some("127.0.0.1:8653".into()),
        "OUTPACE_RESOLVER_RATE" => Some(std::ffi::OsStr::from_bytes(b"60\xff").to_owned()),
        _ => None,
    };
    assert_eq!(
        RelaySettings::parse(&rate, &read).unwrap_err(),
        "OUTPACE_RESOLVER_RATE must be valid UTF-8"
    );
}

#[tokio::test]
async fn bundle_answers_are_relayed_but_never_kept() {
    const SIGNED: &[u8] =
        include_bytes!("../../../../tests/vectors/open-resolver/signed.resolver-bundle");
    const SIGNER: &str = "ed4928c628d1c2c6eae90338905995612959273a5c63f93636c14614ac8737d1";
    let dir = std::env::temp_dir().join(format!(
        "outpace-relay-bundle-{:016x}",
        rand::random::<u64>()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("a.resolver-bundle");
    std::fs::write(&path, SIGNED).unwrap();
    let text = path.to_str().unwrap().replace('\\', "/");
    let url = match text.strip_prefix('/') {
        Some(rest) => format!("file:///{rest}"),
        None => format!("file:///{text}"),
    };
    let sources = ResolverSettings::parse(
        Some(&format!("{url} signer={SIGNER}")),
        None,
        &|_| None,
        &|_| None,
    )
    .unwrap();
    let relay = Arc::new(Relay::with_clock(
        &settings(),
        Arc::new(Resolvers::new(&sources).with_clock(|| NOW)),
        None,
        None,
        || NOW,
    ));
    let path_name = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    let reply = get(&relay, &path_name).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["ttl"], 300);
    assert_eq!(reply.body["provenance"]["hops"], 1);
    assert_eq!(relay.cache.len(), 0);
    // Deleting the bundle revokes its answers at once: nothing kept can answer stale.
    std::fs::remove_dir_all(&dir).unwrap();
    let reply = get(&relay, &path_name).await;
    assert_ne!(reply.status, StatusCode::OK);
}

/// Serve `relay` on loopback within `limits`.
async fn listen_with(
    relay: Relay,
    limits: listen::Limits,
) -> (SocketAddr, tokio::sync::watch::Sender<bool>) {
    let listener = tokio::net::TcpListener::bind(loopback()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, cancel) = tokio::sync::watch::channel(false);
    tokio::spawn(Arc::new(relay.with_limits(limits)).serve(listener, cancel));
    (addr, stop)
}

/// Read from `stream` until it closes or `limit` passes; `true` when it closed.
async fn closes_within(stream: &mut tokio::net::TcpStream, limit: Duration) -> bool {
    use tokio::io::AsyncReadExt;
    let mut buffer = [0u8; 1024];
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        match tokio::time::timeout_at(deadline, stream.read(&mut buffer)).await {
            Err(_) => return false,
            Ok(Ok(0) | Err(_)) => return true,
            Ok(Ok(_)) => {}
        }
    }
}

#[tokio::test]
async fn slow_headers_and_idle_connections_are_closed() {
    use tokio::io::AsyncWriteExt;
    let limits = listen::Limits {
        connections: 8,
        per_peer: 8,
        header: Duration::from_millis(300),
        idle: Duration::from_secs(30),
    };
    let relay = Relay::new(&settings(), Arc::default(), Some(blocked_catalog()), None);
    let (addr, _stop) = listen_with(relay, limits).await;
    // Headers that never finish.
    let mut slow = tokio::net::TcpStream::connect(addr).await.unwrap();
    slow.write_all(b"GET /v1/info HTTP/1.1\r\nhost: relay\r\n")
        .await
        .unwrap();
    assert!(closes_within(&mut slow, Duration::from_secs(3)).await);
    // A prompt request is still served.
    let mut prompt = tokio::net::TcpStream::connect(addr).await.unwrap();
    prompt
        .write_all(b"GET /v1/info HTTP/1.1\r\nhost: relay\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut reply = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut prompt, &mut reply)
        .await
        .unwrap();
    assert!(reply.starts_with(b"HTTP/1.1 200"));
}

#[tokio::test]
async fn connections_over_the_cap_wait_for_a_free_slot() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let limits = listen::Limits {
        connections: 2,
        per_peer: 2,
        header: Duration::from_secs(5),
        idle: Duration::from_secs(5),
    };
    let relay = Relay::new(&settings(), Arc::default(), Some(blocked_catalog()), None);
    let (addr, _stop) = listen_with(relay, limits).await;
    let first = tokio::net::TcpStream::connect(addr).await.unwrap();
    let _second = tokio::net::TcpStream::connect(addr).await.unwrap();
    // Let the relay accept both.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut third = tokio::net::TcpStream::connect(addr).await.unwrap();
    third
        .write_all(b"GET /v1/info HTTP/1.1\r\nhost: relay\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut buffer = [0u8; 256];
    let waited = tokio::time::timeout(Duration::from_millis(500), third.read(&mut buffer)).await;
    assert!(waited.is_err(), "served beyond the connection cap");
    // A slot frees up: the waiting connection is served.
    drop(first);
    let read = tokio::time::timeout(Duration::from_secs(3), third.read(&mut buffer))
        .await
        .expect("served once a slot is free")
        .unwrap();
    assert!(buffer[..read].starts_with(b"HTTP/1.1 200"));
}

#[tokio::test]
async fn an_idle_keep_alive_connection_is_closed() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let limits = listen::Limits {
        connections: 8,
        per_peer: 8,
        header: Duration::from_secs(30),
        idle: Duration::from_millis(400),
    };
    let relay = Relay::new(&settings(), Arc::default(), Some(blocked_catalog()), None);
    let (addr, _stop) = listen_with(relay, limits).await;
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    // One complete keep-alive request, then nothing: the idle timeout, not the header timeout,
    // ends the connection.
    stream
        .write_all(b"GET /v1/info HTTP/1.1\r\nhost: relay\r\n\r\n")
        .await
        .unwrap();
    let mut buffer = [0u8; 4096];
    let read = stream.read(&mut buffer).await.unwrap();
    assert!(buffer[..read].starts_with(b"HTTP/1.1 200"));
    assert!(closes_within(&mut stream, Duration::from_secs(3)).await);
}

/// Send `requests` on one connection and return each raw response head.
async fn heads(addr: SocketAddr, requests: &[&str]) -> Vec<String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut heads = Vec::new();
    for request in requests {
        if stream.write_all(request.as_bytes()).await.is_err() {
            break;
        }
        let mut buffer = Vec::new();
        let mut chunk = [0u8; 4096];
        let head = loop {
            let read = stream.read(&mut chunk).await.unwrap();
            if read == 0 {
                return heads;
            }
            buffer.extend_from_slice(&chunk[..read]);
            if let Some(end) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&buffer[..end]).to_ascii_lowercase();
                let length: usize = head
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length: "))
                    .map_or(0, |value| value.parse().unwrap());
                while buffer.len() < end + 4 + length {
                    let read = stream.read(&mut chunk).await.unwrap();
                    assert!(read > 0, "the connection closed inside a response body");
                    buffer.extend_from_slice(&chunk[..read]);
                }
                break head;
            }
        };
        heads.push(head);
    }
    heads
}

#[tokio::test]
async fn error_replies_and_long_lived_connections_are_closed() {
    let relay = Relay::new(&settings(), Arc::default(), Some(blocked_catalog()), None);
    let (addr, _stop) = listen_with(relay, listen::Limits::DEFAULT).await;
    // A request without a token gets its `401` and the connection closes: no keep-alive slot.
    let path = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    let unauthenticated = format!("GET {path} HTTP/1.1\r\nhost: relay\r\n\r\n");
    let heads = heads(addr, &[&unauthenticated, &unauthenticated]).await;
    assert_eq!(heads.len(), 1, "{heads:?}");
    assert!(heads[0].starts_with("http/1.1 401"));
    assert!(heads[0].contains("connection: close"));
    // Cheap keep-alive requests end after MAX_REQUESTS.
    let info = "GET /v1/info HTTP/1.1\r\nhost: relay\r\n\r\n";
    let many = vec![info; listen::MAX_REQUESTS + 1];
    let heads = self::heads(addr, &many).await;
    assert_eq!(heads.len(), listen::MAX_REQUESTS);
    assert!(heads.last().unwrap().contains("connection: close"));
    assert!(!heads[0].contains("connection: close"));
}

/// Regression (#632 re-review): a relay's upstream failing for one lookup must not make a
/// downstream relay skip it for every user.
#[tokio::test]
async fn an_upstream_failure_behind_a_relay_never_marks_the_relay_down() {
    // B has a working catalog and a dead upstream C; A asks B.
    let dead = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_addr = dead.local_addr().unwrap();
    drop(dead);
    let calls = Arc::new(AtomicUsize::new(0));
    let b = relay(
        &settings(),
        &[dead_addr],
        Some(catalog_with(vector_payload(), Arc::clone(&calls))),
    );
    let (b_addr, _stop_b) = listen(b).await;
    let a = relay(&settings(), &[b_addr], None);
    // Only C could answer an infohash for B, and C is dead: B answers `504`, and so does A.
    let infohash = format!("/v1/resolve/btih:{}", crate::resolvers::tests::VECTOR_BTIH);
    let reply = get(&a, &infohash).await;
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT, "{}", reply.body);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    // A did not remember B down: the next content id goes through B to its catalog.
    let reply = get(&a, &format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID))).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_relay_answers_within_its_budget_and_is_not_remembered_down() {
    // B's only source is slow until switched; B's budget is short.
    let slow = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let state = Arc::clone(&slow);
    let name = content_id(PLACEHOLDER_ID);
    let fake = Fake::start(move |_| {
        let mut reply = found(&bare(&name), 300);
        if state.load(Ordering::SeqCst) {
            reply.delay = Duration::from_secs(5);
        }
        reply
    })
    .await;
    let b = Relay::new(
        &settings(),
        Arc::new(Resolvers::new(&upstreams(&[fake.addr]))),
        None,
        None,
    )
    .with_budget(Budget {
        lookup: Duration::from_millis(300),
        batch: Duration::from_secs(2),
    });
    let (b_addr, _stop_b) = listen(Arc::new(b)).await;
    let a = relay(&settings(), &[b_addr], None);
    let path = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    let began = std::time::Instant::now();
    let reply = get(&a, &path).await;
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT, "{}", reply.body);
    assert!(
        began.elapsed() < Duration::from_secs(3),
        "{:?}",
        began.elapsed()
    );
    // The source recovers: A asks B again at once and gets the answer.
    slow.store(false, Ordering::SeqCst);
    let reply = get(&a, &path).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
}

#[tokio::test]
async fn a_slow_batch_returns_partial_results_within_its_deadline() {
    let payload = vector_payload();
    let catalog: CatalogFetch = Arc::new(move |key| {
        let payload = payload.clone();
        Box::pin(async move {
            if key[19] % 2 == 1 {
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
            Ok(payload)
        })
    });
    let relay = Arc::new(
        Relay::new(&settings(), Arc::default(), Some(catalog), None).with_budget(Budget {
            lookup: Duration::from_millis(300),
            batch: Duration::from_millis(700),
        }),
    );
    let names: Vec<String> = (0..16u8)
        .map(|index| content_id(&format!("{:040x}", u128::from(index) + 1)))
        .collect();
    let began = std::time::Instant::now();
    let reply = post(&relay, serde_json::json!({ "names": names })).await;
    assert!(
        began.elapsed() < Duration::from_secs(3),
        "{:?}",
        began.elapsed()
    );
    assert_eq!(reply.status, StatusCode::OK);
    let results = reply.body["results"].as_array().unwrap();
    assert_eq!(results.len(), names.len());
    assert!(results.iter().any(|result| result["status"] == "found"));
    let unavailable: Vec<_> = results
        .iter()
        .filter(|result| result["status"] == "unavailable")
        .collect();
    assert!(!unavailable.is_empty());
    for result in unavailable {
        assert_eq!(result["reason"], "upstream_unavailable");
        assert_eq!(result["retry_after"], 0);
    }
}

/// A controllable relay clock per test, in Unix seconds.
macro_rules! test_clock {
    ($name:ident) => {
        static $name: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(NOW);
    };
}

fn set_name(text: &str) -> Name {
    Name::parse(text).unwrap()
}

#[tokio::test]
async fn every_source_has_a_slot_including_the_imported_bundles() {
    // Four listed resolvers without the name, and imported bundles with it as the fifth source.
    const SIGNED: &[u8] =
        include_bytes!("../../../../tests/vectors/open-resolver/signed.resolver-bundle");
    const SIGNER: &str = "ed4928c628d1c2c6eae90338905995612959273a5c63f93636c14614ac8737d1";
    let dir = std::env::temp_dir().join(format!(
        "outpace-relay-imported-{:016x}",
        rand::random::<u64>()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let bundle = dir.join("a.resolver-bundle");
    std::fs::write(&bundle, SIGNED).unwrap();
    let mut fakes = Vec::new();
    for _ in 0..4 {
        fakes.push(Fake::start(|hit| not_found(&hit.path["/v1/resolve/".len()..], 60)).await);
    }
    let mut sources = upstreams(&fakes.iter().map(|fake| fake.addr).collect::<Vec<_>>());
    let mut signer = [0u8; 32];
    hex::decode_to_slice(SIGNER, &mut signer).unwrap();
    sources.imported = vec![crate::resolvers::BundleConfig {
        path: bundle,
        signer: Some(signer),
        trust: ace_resolve::SourceTrust {
            vouches: true,
            pinned: None,
        },
    }];
    let relay = Arc::new(Relay::with_clock(
        &settings(),
        Arc::new(Resolvers::new(&sources).with_clock(|| NOW)),
        None,
        None,
        || NOW,
    ));
    let reply = get(
        &relay,
        &format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID)),
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    // A local bundle forwards nothing: the loop guard does not keep it from answering.
    let request = axum::http::Request::get(format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID)))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header(
            "open-resolver-via",
            "0000000000000001,0000000000000002,0000000000000003,0000000000000004",
        )
        .body(Body::empty())
        .unwrap();
    let response = relay.router().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let _ = std::fs::remove_dir_all(&dir);
}

test_clock!(SUPERSEDED_NOW);

#[tokio::test]
async fn a_newer_pointer_that_is_not_kept_still_supersedes_the_kept_one() {
    let seq7 = include_str!("../../../../tests/vectors/open-resolver/key-demo.json");
    let seq8 = include_str!("../../../../tests/vectors/open-resolver/key-demo-seq8.json");
    let older = RecordSet::decode(seq7.trim_end().as_bytes()).unwrap();
    let newer = RecordSet::decode(seq8.trim_end().as_bytes()).unwrap();
    let name = older.name.clone();
    let step = Arc::new(AtomicUsize::new(0));
    let state = Arc::clone(&step);
    let fake = Fake::start(move |_| match state.load(Ordering::SeqCst) {
        0 => found(&older, 1),
        1 => found(&newer, 0),
        _ => Reply::json(503, serde_json::json!({"status": "unavailable"})),
    })
    .await;
    let relay = Arc::new(Relay::with_clock(
        &settings(),
        Arc::new(Resolvers::new(&upstreams(&[fake.addr])).with_clock(|| NOW)),
        None,
        None,
        || SUPERSEDED_NOW.load(Ordering::SeqCst),
    ));
    let path = format!("/v1/resolve/{name}");
    assert_eq!(get(&relay, &path).await.body["chain"][0]["seq"], 7);
    // Both the relay's kept answer and the resolver client's cache run out.
    SUPERSEDED_NOW.fetch_add(5, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    step.store(1, Ordering::SeqCst);
    let newer_reply = get(&relay, &path).await;
    assert_eq!(newer_reply.body["chain"][0]["seq"], 8);
    assert_eq!(newer_reply.body["ttl"], 0);
    // The source then fails: the relay never falls back to the superseded seq 7.
    step.store(2, Ordering::SeqCst);
    let reply = get(&relay, &path).await;
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT, "{}", reply.body);
}

test_clock!(TIMEOUT_NOW);

#[tokio::test]
async fn a_source_that_times_out_still_lets_its_saved_answer_answer_stale() {
    let slow = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let state = Arc::clone(&slow);
    let payload = vector_payload();
    let catalog: CatalogFetch = Arc::new(move |_| {
        let (payload, slow) = (payload.clone(), state.load(Ordering::SeqCst));
        Box::pin(async move {
            if slow {
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
            Ok(payload)
        })
    });
    let relay = Arc::new(
        Relay::with_clock(&settings(), Arc::default(), Some(catalog), None, || {
            TIMEOUT_NOW.load(Ordering::SeqCst)
        })
        .with_budget(Budget {
            lookup: Duration::from_millis(300),
            batch: Duration::from_secs(2),
        }),
    );
    let path = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    assert_eq!(get(&relay, &path).await.body["stale"], false);
    TIMEOUT_NOW.fetch_add(CATALOG_TTL.as_secs() + 1, Ordering::SeqCst);
    slow.store(true, Ordering::SeqCst);
    let reply = get(&relay, &path).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    assert_eq!(reply.body["stale"], true);
    assert_eq!(reply.body["ttl"], 0);
}

test_clock!(RACE_NOW);

#[tokio::test]
async fn the_fallback_reads_the_cache_again_after_waiting() {
    let name = content_id(PLACEHOLDER_ID);
    let answer = bare(&name);
    let failing = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let state = Arc::clone(&failing);
    let fake = Fake::start(move |_| {
        if state.load(Ordering::SeqCst) {
            let mut reply = Reply::json(503, serde_json::json!({"status": "unavailable"}));
            reply.delay = Duration::from_millis(800);
            reply
        } else {
            found(&answer, 1)
        }
    })
    .await;
    let relay = Arc::new(Relay::with_clock(
        &settings(),
        Arc::new(Resolvers::new(&upstreams(&[fake.addr]))),
        None,
        None,
        || RACE_NOW.load(Ordering::SeqCst),
    ));
    let path = format!("/v1/resolve/{name}");
    assert_eq!(get(&relay, &path).await.status, StatusCode::OK);
    RACE_NOW.fetch_add(5, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    failing.store(true, Ordering::SeqCst);
    // While this lookup waits on the failing source, another one keeps a fresh answer.
    let waiting = tokio::spawn({
        let relay = Arc::clone(&relay);
        async move { get(&relay, &path).await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let fresh = cache::Entry::new(
        &bare(&content_id(PLACEHOLDER_ID)),
        RACE_NOW.load(Ordering::SeqCst),
        300,
        None,
        relay.resolvers.iter().next().unwrap().fingerprint(),
        STALE_LIMIT,
    );
    relay
        .cache
        .put(set_name(&content_id(PLACEHOLDER_ID)), Arc::new(fresh));
    let reply = waiting.await.unwrap();
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.body["stale"], false,
        "the fresher answer, not the stale copy"
    );
}

#[test]
fn stale_use_stops_at_the_signed_expiry() {
    let entry = cache::Entry::timing(1_000, 10, Some(2_000), STALE_LIMIT);
    assert!(stale_allowed(&entry, 1_999));
    assert!(!stale_allowed(&entry, 2_000));
    assert!(!stale_allowed(&entry, 2_000 + CLOCK_SKEW));
    let windowed = cache::Entry::timing(1_000, 10, None, 60);
    assert!(stale_allowed(&windowed, 1_070));
    assert!(!stale_allowed(&windowed, 1_071));
}

test_clock!(WINDOW_NOW);

#[tokio::test]
async fn an_upstream_stale_if_error_of_zero_is_respected() {
    let name = content_id(PLACEHOLDER_ID);
    let answer = bare(&name);
    let failing = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let state = Arc::clone(&failing);
    let fake = Fake::start(move |_| {
        if state.load(Ordering::SeqCst) {
            Reply::json(503, serde_json::json!({"status": "unavailable"}))
        } else {
            found(&answer, 1).header("cache-control", "private, max-age=1, stale-if-error=0")
        }
    })
    .await;
    let relay = Arc::new(Relay::with_clock(
        &settings(),
        Arc::new(Resolvers::new(&upstreams(&[fake.addr]))),
        None,
        None,
        || WINDOW_NOW.load(Ordering::SeqCst),
    ));
    let path = format!("/v1/resolve/{name}");
    assert_eq!(get(&relay, &path).await.status, StatusCode::OK);
    WINDOW_NOW.fetch_add(2, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    failing.store(true, Ordering::SeqCst);
    let reply = get(&relay, &path).await;
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT, "{}", reply.body);
}

#[tokio::test]
async fn weak_and_wildcard_validators_revalidate_a_current_answer_only() {
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = relay(
        &settings(),
        &[],
        Some(catalog_with(vector_payload(), calls)),
    );
    let path = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    let first = get(&relay, &path).await;
    let etag = header(&first, "etag").unwrap().to_owned();
    for validator in [
        format!("W/{etag}"),
        "*".to_owned(),
        format!("\"other\", {etag}"),
    ] {
        let request = axum::http::Request::get(&path)
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("if-none-match", validator.as_str())
            .body(Body::empty())
            .unwrap();
        let response = relay.router().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED, "{validator}");
    }
}

#[tokio::test]
async fn an_upstream_stale_answer_stays_stale_and_is_never_confirmed() {
    let name = content_id(PLACEHOLDER_ID);
    let answer = bare(&name);
    let fake = Fake::start(move |_| {
        let mut reply = found(&answer, 300);
        let mut body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        body["stale"] = true.into();
        reply.body = serde_json::to_vec(&body).unwrap();
        reply
    })
    .await;
    let relay = relay(&settings(), &[fake.addr], None);
    let path = format!("/v1/resolve/{name}");
    let reply = get(&relay, &path).await;
    assert_eq!(reply.body["stale"], true);
    assert_eq!(reply.body["ttl"], 0);
    let request = axum::http::Request::get(&path)
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("if-none-match", header(&reply, "etag").unwrap())
        .body(Body::empty())
        .unwrap();
    let response = relay.router().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn batch_ttls_count_down_while_the_batch_runs() {
    let payload = vector_payload();
    let catalog: CatalogFetch = Arc::new(move |key| {
        let payload = payload.clone();
        Box::pin(async move {
            if key[19] == 2 {
                tokio::time::sleep(Duration::from_millis(2_100)).await;
            }
            Ok(payload)
        })
    });
    let relay = Arc::new(
        Relay::new(&settings(), Arc::default(), Some(catalog), None).with_budget(Budget {
            lookup: Duration::from_secs(4),
            batch: Duration::from_secs(8),
        }),
    );
    let fast = content_id(&format!("{:040x}", 1));
    let slow = content_id(&format!("{:040x}", 2));
    let reply = post(&relay, serde_json::json!({ "names": [fast, slow] })).await;
    let results = reply.body["results"].as_array().unwrap();
    let fast_ttl = results[0]["ttl"].as_u64().unwrap();
    assert!(fast_ttl <= CATALOG_TTL.as_secs() - 2, "{fast_ttl}");
    // The last answer barely waited (rounded up to at most a second).
    assert!(results[1]["ttl"].as_u64().unwrap() >= CATALOG_TTL.as_secs() - 1);
}

#[test]
fn a_batch_body_never_passes_its_limit() {
    let short = |index: usize| {
        format!("{{\"status\":\"unavailable\",\"reason\":\"too_large\",\"i\":{index}}}")
    };
    let rows: Vec<(String, String)> = (0..8)
        .map(|index| {
            (
                format!("{{\"big\":\"{}\"}}", "x".repeat(1_500)),
                short(index),
            )
        })
        .collect();
    for limit in [8 * 600, 6_000, 9_000, 20_000] {
        let body = fit_rows(rows.clone(), limit);
        assert!(body.len() <= limit, "{} > {limit}", body.len());
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["results"].as_array().unwrap().len(), 8);
    }
    // With room, every full row is kept.
    let body = fit_rows(rows, 1 << 20);
    assert_eq!(body.matches("too_large").count(), 0);
}

#[tokio::test]
async fn bundle_reads_stay_bounded_when_they_stall() {
    const SIGNED: &[u8] =
        include_bytes!("../../../../tests/vectors/open-resolver/signed.resolver-bundle");
    const SIGNER: &str = "ed4928c628d1c2c6eae90338905995612959273a5c63f93636c14614ac8737d1";
    let dir = std::env::temp_dir().join(format!(
        "outpace-relay-stall-{:016x}",
        rand::random::<u64>()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let bundle = dir.join("a.resolver-bundle");
    std::fs::write(&bundle, SIGNED).unwrap();
    let mut sources = upstreams(&[]);
    let mut signer = [0u8; 32];
    hex::decode_to_slice(SIGNER, &mut signer).unwrap();
    sources.imported = vec![crate::resolvers::BundleConfig {
        path: bundle,
        signer: Some(signer),
        trust: ace_resolve::SourceTrust {
            vouches: true,
            pinned: None,
        },
    }];
    let resolvers = Arc::new(Resolvers::new(&sources).with_clock(|| NOW));
    // Every bundle-read slot is taken, as by reads stuck on a stalled filesystem.
    let held = Arc::clone(&resolvers.bundle_work)
        .acquire_many_owned(resolvers.bundle_work.available_permits() as u32)
        .await
        .unwrap();
    let relay = Arc::new(
        Relay::with_clock(&settings(), Arc::clone(&resolvers), None, None, || NOW).with_budget(
            Budget {
                lookup: Duration::from_millis(300),
                batch: Duration::from_secs(2),
            },
        ),
    );
    let path = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    let began = std::time::Instant::now();
    let reply = get(&relay, &path).await;
    // No new read starts: the lookup gives up within its budget, and nothing piles up.
    assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT, "{}", reply.body);
    assert!(began.elapsed() < Duration::from_secs(2));
    assert_eq!(resolvers.bundle_work.available_permits(), 0);
    drop(held);
    let reply = get(&relay, &path).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn a_pinned_source_restores_only_answers_its_pins_attest() {
    let dir =
        std::env::temp_dir().join(format!("outpace-relay-pins-{:016x}", rand::random::<u64>()));
    let name = content_id(PLACEHOLDER_ID);
    let answer = bare(&name);
    let fake = Fake::start(move |_| found(&answer, 300)).await;
    let first = Arc::new(Relay::new(
        &settings(),
        Arc::new(Resolvers::new(&upstreams(&[fake.addr]))),
        None,
        Some(&dir),
    ));
    assert_eq!(
        get(&first, &format!("/v1/resolve/{name}")).await.status,
        StatusCode::OK
    );
    first.cache.flush();
    drop(first);
    // The same resolver, now pinning an attester: the unattested answer is not restored.
    let pinned = ResolverSettings::parse(
        Some(&format!(
            "http://{} token-env=T attesters=8139770ea87d175f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394",
            fake.addr
        )),
        None,
        &|_| None,
        &|_| Some(TOKEN.to_owned()),
    )
    .unwrap();
    let mut restored = None;
    for _ in 0..100 {
        let relay = Relay::new(
            &settings(),
            Arc::new(Resolvers::new(&pinned)),
            None,
            Some(&dir),
        );
        if relay.cache.is_persistent() {
            restored = Some(relay);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        restored
            .expect("the cache directory stayed locked")
            .cache
            .len(),
        0
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn one_writer_keeps_every_change() {
    let dir = std::env::temp_dir().join(format!(
        "outpace-relay-writer-{:016x}",
        rand::random::<u64>()
    ));
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = Relay::new(
        &settings(),
        Arc::default(),
        Some(catalog_with(vector_payload(), Arc::clone(&calls))),
        Some(&dir),
    );
    let relay = Arc::new(relay);
    // Changes keep arriving while the delayed writer runs.
    for index in 1..=40u8 {
        let id = format!("{:040x}", u128::from(index));
        assert_eq!(
            get(&relay, &format!("/v1/resolve/{}", content_id(&id)))
                .await
                .status,
            StatusCode::OK
        );
        if index % 10 == 0 {
            tokio::time::sleep(Duration::from_millis(60)).await;
        }
    }
    drop(relay);
    let reopened = reopen(&dir, Some(catalog_with(vector_payload(), calls))).await;
    assert_eq!(reopened.cache.len(), 40);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_namespace_an_upstream_adds_is_offered_after_its_info_refreshes() {
    // An upstream whose `/v1/info` first lists content ids only, then adds infohashes.
    let wide = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let state = Arc::clone(&wide);
    let infohash = format!("btih:{}", crate::resolvers::tests::VECTOR_BTIH);
    let answer = bare(&infohash);
    let app = axum::Router::new().fallback(move |request: axum::extract::Request| {
        let (state, answer) = (Arc::clone(&state), answer.clone());
        async move {
            let body = if request.uri().path() == "/v1/info" {
                let namespaces = if state.load(Ordering::SeqCst) {
                    serde_json::json!(["acestream", "btih"])
                } else {
                    serde_json::json!(["acestream"])
                };
                serde_json::json!({"protocol": "open-resolver", "version": 1, "namespaces": namespaces})
            } else {
                let mut body = answer.to_json();
                body["status"] = "found".into();
                body["ttl"] = 300.into();
                body
            };
            axum::response::Response::builder()
                .header("content-type", "application/json")
                .body(axum::body::Body::from(body.to_string()))
                .unwrap()
        }
    });
    let listener = tokio::net::TcpListener::bind(loopback()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    let relay = relay(&settings(), &[addr], None);
    let path = format!("/v1/resolve/{infohash}");
    let until = |accepted: bool| {
        let (relay, path) = (Arc::clone(&relay), path.clone());
        async move {
            for _ in 0..100 {
                let reply = get(&relay, &path).await;
                if (reply.status == StatusCode::OK) == accepted {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            false
        }
    };
    assert!(until(false).await, "infohashes were never refused");
    wide.store(true, Ordering::SeqCst);
    assert!(until(true).await, "the added namespace was never offered");
}

#[cfg(unix)]
#[tokio::test]
async fn restored_content_ids_need_the_current_attestation_key() {
    let dir = std::env::temp_dir().join(format!(
        "outpace-relay-rekey-{:016x}",
        rand::random::<u64>()
    ));
    let calls = Arc::new(AtomicUsize::new(0));
    let open = |seed: [u8; 32], dir: &std::path::Path| {
        Relay::new(
            &settings().with_attestation_seed(seed),
            Arc::default(),
            Some(catalog_with(vector_payload(), Arc::clone(&calls))),
            Some(dir),
        )
    };
    let first = Arc::new(open([2; 32], &dir));
    assert_eq!(
        get(
            &first,
            &format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID))
        )
        .await
        .status,
        StatusCode::OK
    );
    first.cache.flush();
    drop(first);
    let reopen_with = |seed: [u8; 32]| {
        let dir = dir.clone();
        async move {
            for _ in 0..100 {
                let relay = open(seed, &dir);
                if relay.cache.is_persistent() {
                    return relay;
                }
                drop(relay);
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            panic!("the cache directory stayed locked");
        }
    };
    // A rotated key: the answer kept under the old one is dropped, to be fetched and attested
    // again.
    let rotated = reopen_with([3; 32]).await;
    assert_eq!(rotated.cache.len(), 0);
    drop(rotated);
    // The same key: it is restored.
    let same = reopen_with([2; 32]).await;
    assert_eq!(same.cache.len(), 1);
    drop(same);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn info_asks_the_upstreams_again() {
    let wide = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let state = Arc::clone(&wide);
    let app = axum::Router::new().fallback(move |request: axum::extract::Request| {
        let state = Arc::clone(&state);
        async move {
            let namespaces = if state.load(Ordering::SeqCst) {
                serde_json::json!(["acestream", "btih"])
            } else {
                serde_json::json!(["acestream"])
            };
            let body = if request.uri().path() == "/v1/info" {
                serde_json::json!({"protocol": "open-resolver", "version": 1, "namespaces": namespaces})
            } else {
                serde_json::json!({"error": {"code": "not_found"}})
            };
            axum::response::Response::builder()
                .header("content-type", "application/json")
                .body(axum::body::Body::from(body.to_string()))
                .unwrap()
        }
    });
    let listener = tokio::net::TcpListener::bind(loopback()).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    // Only `/v1/info` is ever asked of this relay.
    let relay = relay(&settings(), &[addr], None);
    let until = |wanted: serde_json::Value| {
        let relay = Arc::clone(&relay);
        async move {
            for _ in 0..100 {
                if get(&relay, "/v1/info").await.body["namespaces"] == wanted {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            false
        }
    };
    // `key` is the relay's own: publishers may put records for it.
    assert!(until(serde_json::json!(["key", "acestream"])).await);
    wide.store(true, Ordering::SeqCst);
    assert!(until(serde_json::json!(["btih", "key", "acestream"])).await);
}

#[tokio::test]
async fn every_via_field_line_counts() {
    // An upstream that would answer, if the loop guard let the lookup through.
    let name = content_id(PLACEHOLDER_ID);
    let answer = bare(&name);
    let fake = Fake::start(move |_| found(&answer, 300)).await;
    let relay = relay(&settings(), &[fake.addr], None);
    let path = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    let send = |lines: Vec<String>| {
        let (relay, path) = (Arc::clone(&relay), path.clone());
        async move {
            let mut request =
                axum::http::Request::get(&path).header("authorization", format!("Bearer {TOKEN}"));
            for line in lines {
                request = request.header("open-resolver-via", line);
            }
            let response = relay
                .router()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            (
                status,
                body["error"]["code"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
            )
        }
    };
    // This relay's id on a second field line is still a loop.
    let looped = send(vec!["0000000000000001".into(), relay.id.to_string()]).await;
    assert_eq!(looped, (StatusCode::LOOP_DETECTED, "loop_detected".into()));
    // A malformed second line stops forwarding, like a list at the limit.
    let malformed = send(vec!["0000000000000001".into(), "not-a-relay-id".into()]).await;
    assert!(!matches!(malformed.1.as_str(), "loop_detected"));
    let lines = send(vec![
        "0000000000000001,0000000000000002".into(),
        "0000000000000003,0000000000000004".into(),
    ])
    .await;
    assert_eq!(lines.0, StatusCode::LOOP_DETECTED);
    assert_eq!(lines.1, "hop_limit");
}

#[test]
fn if_none_match_reads_quoted_entity_tags() {
    let headers = |value: &str| {
        let mut headers = HeaderMap::new();
        headers.insert(header::IF_NONE_MATCH, HeaderValue::from_str(value).unwrap());
        headers
    };
    let etag = "\"abc\"";
    assert!(none_match(&headers("\"abc\""), etag));
    assert!(none_match(&headers("W/\"abc\""), etag));
    assert!(none_match(&headers("\"x,y\", W/\"abc\""), etag));
    assert!(none_match(&headers("*"), etag));
    // A comma inside a tag is part of it; `*` counts only as the whole value.
    assert!(!none_match(&headers("\"abc,def\""), etag));
    assert!(!none_match(&headers("\"x\", *"), etag));
    assert!(!none_match(&headers("abc"), etag));
    assert_eq!(
        entity_tags("\"a,b\" , W/\"c\""),
        Some(vec!["\"a,b\"", "\"c\""])
    );
    assert_eq!(entity_tags("\"a\" \"b\""), None);
}

#[tokio::test]
async fn current_answers_say_how_long_they_may_serve_after_errors() {
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = relay(
        &settings(),
        &[],
        Some(catalog_with(vector_payload(), calls)),
    );
    let path = format!("/v1/resolve/{}", content_id(PLACEHOLDER_ID));
    let reply = get(&relay, &path).await;
    let control = header(&reply, "cache-control").unwrap().to_owned();
    assert!(
        control.contains(&format!("stale-if-error={STALE_LIMIT}")),
        "{control}"
    );
    // The same on a `304`.
    let request = axum::http::Request::get(&path)
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("if-none-match", header(&reply, "etag").unwrap())
        .body(Body::empty())
        .unwrap();
    let response = relay.router().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    let control = response.headers()["cache-control"]
        .to_str()
        .unwrap()
        .to_owned();
    assert!(control.contains("stale-if-error="), "{control}");
    // An upstream's shorter window is passed on.
    let name = content_id(OTHER_ID);
    let answer = bare(&name);
    let fake = Fake::start(move |_| {
        found(&answer, 300).header("cache-control", "private, max-age=300, stale-if-error=60")
    })
    .await;
    let relay = relay_with(&[fake.addr]);
    let reply = get(&relay, &format!("/v1/resolve/{name}")).await;
    let control = header(&reply, "cache-control").unwrap();
    assert!(control.contains("stale-if-error=60"), "{control}");
}

fn relay_with(upstream: &[SocketAddr]) -> Arc<Relay> {
    relay(&settings(), upstream, None)
}

test_clock!(BATCH_EXPIRY_NOW);

#[tokio::test]
async fn a_batch_row_whose_signature_expired_meanwhile_is_unavailable() {
    let payload = vector_payload();
    let catalog: CatalogFetch = Arc::new(move |_| {
        let payload = payload.clone();
        Box::pin(async move {
            // The slow name: the clock moves past the kept answer's expiry meanwhile.
            BATCH_EXPIRY_NOW.fetch_add(5, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(100)).await;
            Ok(payload)
        })
    });
    let relay = Arc::new(Relay::with_clock(
        &settings(),
        Arc::default(),
        Some(catalog),
        None,
        || BATCH_EXPIRY_NOW.load(Ordering::SeqCst),
    ));
    let kept = content_id(PLACEHOLDER_ID);
    let entry = cache::Entry::new(
        &bare(&kept),
        NOW,
        300,
        Some(NOW + 2),
        CATALOG_SOURCE,
        STALE_LIMIT,
    );
    relay.cache.put(set_name(&kept), Arc::new(entry));
    let slow = content_id(OTHER_ID);
    let reply = post(&relay, serde_json::json!({ "names": [kept, slow] })).await;
    let results = reply.body["results"].as_array().unwrap();
    assert_eq!(results[0]["status"], "unavailable", "{}", reply.body);
    assert_eq!(results[1]["status"], "found");
}

#[cfg(unix)]
#[tokio::test]
async fn a_steady_stream_of_changes_writes_at_most_once_per_delay() {
    let dir =
        std::env::temp_dir().join(format!("outpace-relay-pace-{:016x}", rand::random::<u64>()));
    let calls = Arc::new(AtomicUsize::new(0));
    let relay = Arc::new(Relay::new(
        &settings(),
        Arc::default(),
        Some(catalog_with(vector_payload(), calls)),
        Some(&dir),
    ));
    let began = std::time::Instant::now();
    for index in 1..=60u8 {
        let id = format!("{:040x}", u128::from(index));
        get(&relay, &format!("/v1/resolve/{}", content_id(&id))).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let elapsed = began.elapsed();
    let bound = (elapsed.as_millis() / 50) as usize + 1;
    assert!(
        relay.cache.writes() <= bound,
        "{} writes in {elapsed:?}",
        relay.cache.writes()
    );
    assert!(relay.cache.writes() >= 1);
    drop(relay);
    let _ = std::fs::remove_dir_all(&dir);
}

mod records;

#[test]
fn path_name_rejects_signed_escape() {
    assert_eq!(parse_path_name("a%2Fb").as_deref(), Some("a/b"));
    assert_eq!(parse_path_name("a%+1"), None);
    assert_eq!(parse_path_name("a%-1"), None);
}
