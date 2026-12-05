use super::*;
use crate::provider::ProviderRegistry;
use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use std::collections::BTreeMap;
use std::ffi::OsString;
use tower::ServiceExt;

const PLACEHOLDER_ID: &str = "0123456789abcdef0123456789abcdef01234567";

async fn get_engine(config: &Config) -> (StatusCode, Option<String>, Value) {
    let app = mount(
        Router::new(),
        EngineSummary::from_config(config, vec!["ace".to_owned()]),
        StreamManager::new(ProviderRegistry::new()),
    );
    let response = app
        .oneshot(Request::get("/engine").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .map(|value| value.to_str().unwrap().to_owned());
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, content_type, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn reports_version_sessions_and_default_features() {
    let (status, content_type, body) = get_engine(&Config::default()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(content_type.as_deref(), Some("application/json"));
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(body["build"]["os"], std::env::consts::OS);
    assert!(body["uptime_seconds"].is_u64());
    assert!(body["memory"]["allocator"].is_string());
    assert_eq!(body["sessions"]["active_sessions"], 0);
    assert_eq!(body["sessions"]["viewers"], 0);
    assert_eq!(body["sessions"]["occupied_sessions"], 0);
    assert!(body["sessions"]["max_sessions"].is_null());

    let features = &body["features"];
    assert_eq!(features["compat"], true);
    assert_eq!(features["hls_as_ts"], false);
    assert_eq!(features["search"], false);
    assert_eq!(features["cast"], false);
    assert_eq!(features["managed_hls"], false);
    assert_eq!(features["srt"], false);
    assert_eq!(features["broadcasts"], true);
    assert_eq!(features["audio_normalization"]["enabled"], false);
    assert_eq!(body["config"]["peers"]["mode"], "public");
}

#[tokio::test]
async fn features_follow_what_is_mounted() {
    let mut config = Config {
        enable_cast: true,
        managed_hls: true,
        hls_as_ts: true,
        live_audio_normalize: true,
        max_sessions: 3,
        ..Config::default()
    };
    config.acestream_services.enabled = true;
    config.srt.bind = Some("127.0.0.1:9000".parse().unwrap());
    let (_, _, body) = get_engine(&config).await;
    let features = &body["features"];
    assert_eq!(features["cast"], true);
    assert_eq!(features["managed_hls"], true);
    assert_eq!(features["hls_as_ts"], true);
    assert_eq!(features["search"], true);
    assert_eq!(features["srt"], true);
    assert_eq!(features["audio_normalization"]["enabled"], true);
    assert_eq!(features["audio_normalization"]["live"], true);
    assert_eq!(body["config"]["listen"]["srt"], "127.0.0.1:9000");
    assert_eq!(body["config"]["sessions"]["max_sessions"], 3);

    // HLS-as-TS lives inside the compat surface, and private mode never mounts search.
    config.experimental_ace_compat = false;
    config.peer_policy =
        ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:1234")).unwrap();
    let (_, _, body) = get_engine(&config).await;
    assert_eq!(body["features"]["compat"], false);
    assert_eq!(body["features"]["hls_as_ts"], false);
    assert_eq!(body["features"]["search"], false);
    assert_eq!(body["features"]["inbound"], false);
    assert_eq!(body["config"]["peers"]["mode"], "private");
    assert_eq!(body["config"]["peers"]["allowed_peer_count"], 1);
    // No inbound listener and no DHT key-name publisher in private mode.
    assert!(body["config"]["listen"]["peer"].is_null());
    config.broadcast_key_names = true;
    let (_, _, body) = get_engine(&config).await;
    assert_eq!(body["features"]["broadcast_key_names"], false);
    assert_eq!(body["networks"], json!(["ace"]));
}

#[tokio::test]
async fn never_exposes_secrets_or_paths() {
    let resolver_token = "sentinelResolverToken0123456789";
    let relay_token = "sentinelRelayToken0123456789abc";
    let resolvers = crate::resolvers::ResolverSettings::parse(
        Some("https://sentinel-resolver.example/ token-env=SENTINEL_RESOLVER_TOKEN"),
        None,
        &|_| None,
        &|name| (name == "SENTINEL_RESOLVER_TOKEN").then(|| resolver_token.to_owned()),
    )
    .unwrap();
    let relay = crate::relay::RelaySettings::parse(
        &|name| match name {
            "OUTPACE_RESOLVER_BIND" => Some(OsString::from("127.0.0.1:8653")),
            "OUTPACE_RESOLVER_TOKENS" => Some(OsString::from(relay_token)),
            _ => None,
        },
        &|_| None,
    )
    .unwrap();
    assert!(relay.is_some());
    let mut broadcast_sources = BTreeMap::new();
    broadcast_sources.insert(
        "sentinel-broadcast".to_owned(),
        serde_json::from_value(json!({ "url": "http://sentinel-source.example/live" })).unwrap(),
    );
    let mut config = Config {
        proxy: ace_swarm::proxy::ProxySettings::from_values(
            Some("socks5://sentinel-user:sentinel-proxy-pass@sentinel-proxy.example:1080"),
            Some("on"),
        )
        .unwrap(),
        resolvers,
        relay,
        support_sources: crate::support_config::SupportSources::parse(Some(&format!(
            r#"{{"sentinel-support":"{PLACEHOLDER_ID}"}}"#
        )))
        .unwrap(),
        private_descriptors: crate::local_descriptors::DescriptorPaths::from_config(Some(
            r#"{"sentinel-alias":"/sentinel/descriptor-path.acelive"}"#,
        ))
        .unwrap(),
        broadcast_sources,
        allowed_hosts: crate::http::host_guard::AllowedHosts::parse("sentinel-host.example")
            .unwrap(),
        data_dir: "/sentinel/data-dir".into(),
        cache_dir: "/sentinel/cache-dir".into(),
        ..Config::default()
    };
    config.srt.passphrase_file = Some("/sentinel/srt-passphrase-file".into());
    config.peer_policy =
        ace_swarm::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:1234")).unwrap();
    config.acestream_identity = crate::config::AcestreamIdentitySettings {
        enabled: true,
        device_id: Some("sentinel-device-id".into()),
        hardware_key: Some("sentinel-hardware-key".into()),
        user_agent: Some("sentinel-user-agent".into()),
        ..Default::default()
    };

    let (status, _, body) = get_engine(&config).await;
    assert_eq!(status, StatusCode::OK);
    let text = body.to_string();
    for secret in [
        resolver_token,
        relay_token,
        "sentinel-resolver",
        "sentinel-user",
        "sentinel-proxy",
        PLACEHOLDER_ID,
        "sentinel-support",
        "sentinel-alias",
        "sentinel-broadcast",
        "sentinel-source",
        "sentinel-host",
        "sentinel-device",
        "sentinel-hardware",
        "sentinel-user-agent",
        "/sentinel/",
        "127.0.0.1:1234",
    ] {
        assert!(!text.contains(secret), "{secret} leaked: {text}");
    }
    // Secrets are reported only as set or counted.
    let summary = &body["config"];
    assert_eq!(summary["proxy"]["endpoint_set"], true);
    assert_eq!(summary["proxy"]["mode"], "on");
    assert_eq!(summary["srt"]["passphrase_set"], true);
    assert_eq!(summary["resolvers"]["count"], 1);
    assert_eq!(summary["listen"]["resolver_relay"], "127.0.0.1:8653");
    assert_eq!(summary["acestream_identity"], true);
    assert_eq!(summary["support_source_count"], 1);
    assert_eq!(summary["broadcast_source_count"], 1);
    assert_eq!(summary["private_descriptors_set"], true);
    assert_eq!(body["features"]["support_sources"], true);
    assert_eq!(body["features"]["resolver_relay"], true);
}
