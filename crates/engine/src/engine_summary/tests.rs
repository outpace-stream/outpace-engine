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
    assert_eq!(
        body["properties"],
        json!({"revision": 0, "pending": {"reload": [], "restart": []}})
    );
    assert_eq!(body["sessions"]["active_sessions"], 0);
    assert_eq!(body["sessions"]["viewers"], 0);
    assert_eq!(body["sessions"]["occupied_sessions"], 0);
    assert!(body["sessions"]["max_sessions"].is_null());
    let idle = json!({
        "downloaded": 0, "download_rate": null, "uploaded": 0, "upload_rate": null,
    });
    assert_eq!(
        body["traffic"],
        json!({ "played": idle, "seeding": idle, "broadcast": idle, "total": idle })
    );

    let features = &body["features"];
    assert_eq!(features["compat"], true);
    assert_eq!(features["hls_as_ts"], false);
    assert_eq!(features["search"], false);
    assert_eq!(features["search_sources"], json!([]));
    assert_eq!(features["cast"], false);
    assert_eq!(features["managed_hls"], false);
    assert_eq!(features["srt"], false);
    assert_eq!(features["broadcasts"], true);
    assert_eq!(features["audio_normalization"]["enabled"], false);
    assert_eq!(body["config"]["peers"]["mode"], "public");
}

#[tokio::test]
async fn http_addresses_are_listed_only_for_a_reachable_bind() {
    let mut config = Config::default();
    assert!(config.bind.ip().is_loopback());
    let (_, _, body) = get_engine(&config).await;
    assert_eq!(body["http_addresses"], json!([]));

    config.bind = "0.0.0.0:7000".parse().unwrap();
    let (_, _, body) = get_engine(&config).await;
    for entry in body["http_addresses"].as_array().unwrap() {
        assert_eq!(entry["port"], 7000);
        assert!(entry["interface"].is_string() && entry["prefix_length"].is_u64());
        let address: std::net::IpAddr = entry["address"].as_str().unwrap().parse().unwrap();
        assert!(!address.is_loopback());
    }
}

#[tokio::test]
async fn http_addresses_follow_the_bound_listener() {
    let config = Config::default();
    let summary = EngineSummary::from_config(&config, vec!["ace".to_owned()]);
    let network = summary.network();
    let manager = StreamManager::new(ProviderRegistry::new());
    let app = mount(Router::new(), summary, manager);
    // Two listeners in a row, as after a reload that moved it: the cached list must follow.
    for port in [7001, 7002] {
        let bound = Bound {
            address: SocketAddr::from(([0, 0, 0, 0], port)),
            ipv6_only: false,
        };
        network.update(|network| network.set_http(bound));
        let request = Request::get("/engine").body(Body::empty()).unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        let expected = http_addresses_json(bound);
        assert_eq!(body["http_addresses"], expected);
    }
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
    assert_eq!(features["search_sources"], json!(["acestream"]));
    assert_eq!(features["srt"], true);
    assert_eq!(features["audio_normalization"]["enabled"], true);
    assert_eq!(features["audio_normalization"]["live"], true);
    assert_eq!(body["config"]["listen"]["srt"], "127.0.0.1:9000");
    assert_eq!(body["config"]["sessions"]["max_sessions"], 3);

    // HLS-as-TS lives inside the compat surface, and private mode never mounts search.
    config.experimental_ace_compat = false;
    config.peer_policy =
        acestream_swarm::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:1234"))
            .unwrap();
    let (_, _, body) = get_engine(&config).await;
    assert_eq!(body["features"]["compat"], false);
    assert_eq!(body["features"]["hls_as_ts"], false);
    assert_eq!(body["features"]["search"], false);
    assert_eq!(body["features"]["search_sources"], json!([]));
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
        proxy: net::proxy::ProxySettings::from_values(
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
        media_cors_origins: crate::http::media_cors::MediaCorsOrigins::parse(
            "https://sentinel-dash.example",
        )
        .unwrap(),
        data_dir: "/sentinel/data-dir".into(),
        cache_dir: "/sentinel/cache-dir".into(),
        ..Config::default()
    };
    config.srt.passphrase_file = Some("/sentinel/srt-passphrase-file".into());
    config.peer_policy =
        acestream_swarm::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:1234"))
            .unwrap();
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
        "sentinel-dash",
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
    assert_eq!(summary["http"]["media_cors_origin_count"], 1);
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

async fn get_engine_summary(summary: EngineSummary) -> Value {
    let app = mount(
        Router::new(),
        summary,
        StreamManager::new(ProviderRegistry::new()),
    );
    let response = app
        .oneshot(Request::get("/engine").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test]
async fn network_reports_disabled_subsystems_without_live_handles() {
    let (_, _, body) = get_engine(&Config::default()).await;
    let network = &body["network"];
    assert_eq!(network["mode"], "public");
    assert_eq!(network["inbound"], json!({ "enabled": false }));
    assert_eq!(
        network["port_mapping"],
        json!({ "enabled": false, "state": "disabled" })
    );
    let dht = &network["dht"];
    assert!(dht["bootstrap"].is_string());
    assert!(dht["lookups_started"].is_u64());
    assert!(dht["lookups_in_flight"].is_u64());
    assert!(dht["cached_nodes"].is_u64());
}

#[tokio::test]
async fn network_reports_private_mode_as_disabled() {
    let config = Config {
        peer_policy: acestream_swarm::peer_policy::PeerPolicy::from_private_peers(Some(
            "127.0.0.1:1234",
        ))
        .unwrap(),
        ..Config::default()
    };
    let (_, _, body) = get_engine(&config).await;
    let network = &body["network"];
    assert_eq!(network["mode"], "private");
    assert_eq!(network["inbound"]["enabled"], false);
    assert_eq!(network["port_mapping"]["state"], "disabled");
    assert_eq!(network["dht"]["enabled"], false);
    assert_eq!(network["dht"]["disabled_reason"], "private");
}

#[tokio::test]
async fn network_reads_live_listener_reachability_and_mapping_state() {
    use net::portmap::{PortMapState, PortMapStatus};
    use std::net::{IpAddr, Ipv4Addr};

    let accepting = Arc::new(AtomicBool::new(true));
    let monitor = Arc::new(ReachabilityMonitor::new());
    let (status_tx, status_rx) = tokio::sync::watch::channel(PortMapStatus::default());
    let config = Config {
        enable_port_mapping: true,
        ..Config::default()
    };
    let summary = EngineSummary::from_config(&config, vec!["ace".to_owned()]).with_network(|n| {
        n.inbound(InboundListener {
            bound: "0.0.0.0:8621".parse().unwrap(),
            accepting: accepting.clone(),
        })
        .reachability(Some(monitor.clone()))
        .port_mapping(Some(status_rx))
    });
    let summary = Arc::new(summary);
    let read = || async { get_engine_summary((*summary).clone()).await["network"].clone() };

    let network = read().await;
    assert_eq!(network["inbound"]["enabled"], true);
    assert_eq!(network["inbound"]["bound"], "0.0.0.0:8621");
    assert_eq!(network["inbound"]["accepting"], true);
    assert_eq!(network["inbound"]["accepted_total"], 0);
    assert_eq!(network["inbound"]["reachable"], false);
    assert!(network["inbound"]["observed_ip"].is_null());
    assert_eq!(network["inbound"]["cross_check"], "skipped");
    assert_eq!(network["port_mapping"]["enabled"], true);
    assert_eq!(network["port_mapping"]["backend"], "auto");
    assert_eq!(network["port_mapping"]["state"], "probing");
    assert!(network["port_mapping"]["protocol"].is_null());

    // Each request reads the state the network tasks publish at that moment.
    let external = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7));
    let refreshed = UNIX_EPOCH + std::time::Duration::from_secs(1_000);
    status_tx.send_replace(PortMapStatus {
        state: PortMapState::Mapped,
        protocol: Some("pcp"),
        external_ip: Some(external),
        external_port: Some(8621),
        lease_seconds: Some(3600),
        last_refresh: Some(refreshed),
        expires_at: Some(refreshed + std::time::Duration::from_secs(3600)),
        last_error: Some("upnp"),
    });
    monitor.note_inbound_peer();
    monitor.observe_yourip(external);
    let network = read().await;
    let mapping = &network["port_mapping"];
    assert_eq!(mapping["state"], "mapped");
    assert_eq!(mapping["protocol"], "pcp");
    assert_eq!(mapping["external_ip"], "203.0.113.7");
    assert_eq!(mapping["external_port"], 8621);
    assert_eq!(mapping["lease_seconds"], 3600);
    assert_eq!(mapping["last_refresh_unix"], 1_000);
    assert_eq!(mapping["expires_unix"], 4_600);
    assert_eq!(mapping["last_error"], "upnp");
    assert_eq!(network["inbound"]["accepted_total"], 1);
    assert_eq!(network["inbound"]["reachable"], true);
    assert_eq!(network["inbound"]["observed_ip"], "203.0.113.7");
    assert_eq!(network["inbound"]["observed_agreeing"], 1);
    assert_eq!(network["inbound"]["cross_check"], "match");

    status_tx.send_modify(|status| {
        status.state = PortMapState::Expired;
        status.external_ip = None;
        status.external_port = None;
    });
    accepting.store(false, Ordering::Relaxed);
    let network = read().await;
    assert_eq!(network["port_mapping"]["state"], "expired");
    assert_eq!(network["inbound"]["accepting"], false);
    assert_eq!(network["inbound"]["cross_check"], "skipped");
}
