//! Environment decoding, validation and publication of process-wide settings.
use super::disk::{preflight_disk_cache_paths, validate_cache_budget};
use crate::broadcast_options::{parse_broadcast_options, BroadcastOptionsError};
use crate::broadcast_pull::{
    parse_non_global_source_opt_in, parse_source_configs, validate_source_map,
};
use crate::config::{CacheType, Config, MAX_DESCRIPTOR_FALLBACK_ENTRIES};
use crate::props::{self, Prop};
use acestream_swarm::config_env;
use net::http_fetch::FetchPolicy;
use std::net::SocketAddrV4;

/// Default tracker for minted broadcasts (B1) — the same public UDP tracker `AceProvider`
/// uses for content-id discovery and as its fallback where a descriptor has none. A freshly minted broadcast
/// self-announces to this tracker *and* DHT (`ace_provider::announce_infohash_periodically`,
/// spawned from `http.rs`'s ingest handler) as soon as it's minted, independent of whether
/// anything is locally following it — a pure origin needs to be discoverable too.
pub(super) const DEFAULT_BROADCAST_TRACKERS: &[&str] =
    &["udp://t1.torrentstream.org:2710/announce"];

/// The data directory `outpace serve` would use: `OUTPACE_DATA_DIR`, else the default. Like
/// every path variable it accepts a non-UTF-8 value. For
/// commands that only touch stored data (`outpace descriptors`): [`config_from_env`] also runs
/// serve-time checks, such as requiring a resolver for `OUTPACE_RESOLVER_ATTESTERS`, that
/// would stop them before the import that satisfies those checks.
pub fn data_dir_from_env() -> std::path::PathBuf {
    match config_env::var_os(props::ENGINE_DATA_DIR.env) {
        Some(dir) => dir.into(),
        None => Config::default().data_dir,
    }
}

pub fn config_from_env() -> Result<Config, Box<dyn std::error::Error>> {
    env_config()
        .map_err(props::annotate_env_error)
        .map_err(props::layers::explain_installed)
}

/// The configuration the current overlay describes (the installed one, or the one
/// [`config_env::with_scoped`] gives this thread), run through every synchronous check
/// [`super::build_runtime`] makes before its side effects: nothing is created, written or installed.
/// Errors are not annotated with property paths. `PATCH /properties` checks candidates with it.
pub(crate) fn checked_config() -> Result<Config, Box<dyn std::error::Error>> {
    let config = env_config()?;
    crate::engine_identity::validate(&config.acestream_identity)?;
    config.srt.prepare(cfg!(feature = "srt"))?;
    crate::private_network::validate_private_config(&config, &bootstrap_peers_from_env())?;
    crate::outbound_proxy::validate_proxy_config(&config)?;
    crate::broadcast_options::validate_broadcast_options(&config.broadcast_options)?;
    crate::broadcast::validate_key_labels(&config)?;
    validate_session_buffer(config.session_buffer)?;
    validate_descriptor_fallback_entries(config.descriptor_fallback_entries)?;
    if let Some(relay) = &config.relay {
        relay.validate()?;
    }
    config.private_descriptors.load()?;
    crate::broadcast::preflight_broadcasts(&config)?;
    preflight_disk_cache_paths(&config)?;
    Ok(config)
}

/// [`config_from_env`] before its errors are annotated with property paths. Every variable
/// name comes from the [`props`] registry; the compound parsers it delegates to (SRT, proxy,
/// resolvers, relay, identity, private mode, catalog hosts) read their own variables.
fn env_config() -> Result<Config, Box<dyn std::error::Error>> {
    // Read later, outside this function, by readers that cannot fail: checked here so a
    // non-UTF-8 value stops startup instead of reading as unset.
    for prop in [
        &props::DISCOVERY_TRACKERS,
        &props::DISCOVERY_BOOTSTRAP_PEERS,
    ] {
        strict_env(prop.env)?;
    }
    let defaults = Config::default();
    let mut config = Config {
        allow_non_global_broadcast_source: parse_non_global_source_opt_in(
            strict_env(props::BROADCAST_SOURCES_ALLOW_NON_GLOBAL.env)?.as_deref(),
        ),
        // Exact `1` switches, like the broadcast-source opt-in.
        tracker_allow_non_global: strict_env(props::DISCOVERY_TRACKER_ALLOW_NON_GLOBAL.env)?
            .as_deref()
            == Some("1"),
        transport_allow_non_global: strict_env(props::DISCOVERY_TRANSPORT_ALLOW_NON_GLOBAL.env)?
            .as_deref()
            == Some("1"),
        // Set with any value, even empty, means on; `0` does not turn it off.
        seed_debug: config_env::var_os(props::DIAGNOSTICS_SEED_DEBUG.env).is_some(),
        ..defaults
    };
    config.srt = crate::srt::config::SrtConfig::from_lookup(config_env::var_os)?;
    config.support_sources = match utf8_env(props::SUPPORT_SOURCES.env, || {
        crate::support_config::SupportConfigError
    })? {
        Some(raw) => crate::support_config::SupportSources::parse(Some(&raw))?,
        None => Default::default(),
    };
    apply_broadcast_options_env(&mut config, config_env::var(props::BROADCAST_OPTIONS.env))?;
    let raw_sources = utf8_env(props::BROADCAST_SOURCES.env, || "invalid_source_config")?;
    config.broadcast_sources = parse_source_configs(raw_sources.as_deref())?;
    validate_source_map(
        &config.broadcast_sources,
        FetchPolicy {
            allow_non_global: config.allow_non_global_broadcast_source,
        },
    )?;
    env_override(&mut config.bind, &props::HTTP_BIND)?;
    if let Some(raw) = utf8_env(props::HTTP_ALLOWED_HOSTS.env, || {
        "OUTPACE_ALLOWED_HOSTS must be valid UTF-8"
    })? {
        config.allowed_hosts = crate::http::host_guard::AllowedHosts::parse(&raw)
            .map_err(|error| format!("OUTPACE_ALLOWED_HOSTS {error}"))?;
    }
    if let Some(raw) = strict_env(props::HTTP_MEDIA_CORS_ORIGINS.env)? {
        config.media_cors_origins = crate::http::media_cors::MediaCorsOrigins::parse(&raw)
            .map_err(|error| format!("OUTPACE_MEDIA_CORS_ORIGINS {error}"))?;
    }
    if let Some(raw) = strict_env(props::HTTP_HOST_CHECK.env)? {
        config.host_check = crate::http::host_guard::HostCheck::parse(&raw)
            .ok_or("OUTPACE_HOST_CHECK must be default or strict")?;
    }
    env_override(&mut config.rtmp_bind, &props::BROADCAST_INGEST_RTMP_BIND)?;
    if let Some(dir) = config_env::var_os(props::ENGINE_DATA_DIR.env) {
        config.data_dir = dir.into();
    }
    if let Some(v) = config_env::var_os(props::ENGINE_MAX_SESSIONS.env) {
        config.max_sessions = v
            .to_str()
            .ok_or("invalid OUTPACE_MAX_SESSIONS")?
            .parse()
            .map_err(|_| "invalid OUTPACE_MAX_SESSIONS: expected nonnegative integer")?;
    }
    env_override(&mut config.peer_listen, &props::PEER_LISTEN)?;
    env_override(&mut config.seed_store_bytes, &props::STORE_SEED_MAX_BYTES)?;
    env_override(
        &mut config.seed_retention_secs,
        &props::STORE_SEED_RETENTION_SECS,
    )?;
    if let Some(v) = strict_env(props::STORE_CACHE_TYPE.env)? {
        config.cache_type = match v.as_str() {
            "memory" => CacheType::Memory,
            "disk" => CacheType::Disk,
            other => return Err(format!("invalid OUTPACE_CACHE_TYPE: {other}").into()),
        };
    }
    if let Some(v) = config_env::var_os(props::STORE_CACHE_DIR.env) {
        config.cache_dir = v.into();
    } else {
        // `Config::default()` derived its cache dir from the default data dir; re-derive it
        // now that `OUTPACE_DATA_DIR` may have selected a different root.
        config.cache_dir = config.data_dir.join("cache");
    }
    env_override(
        &mut config.vod_disk_reserve_bytes,
        &props::STORE_VOD_DISK_RESERVE_BYTES,
    )?;
    if let Some(v) = parse_env(&props::STREAM_PREFETCH_PIECES)? {
        config.prefetch_pieces = Some(v);
    }
    bool_env_override(&mut config.skip_repeats, &props::STREAM_SKIP_REPEATS)?;
    env_override(
        &mut config.startup_buffer.target_ms,
        &props::STREAM_PREBUFFER_DURATION_MS,
    )?;
    env_override(
        &mut config.startup_buffer.max_bytes,
        &props::STREAM_PREBUFFER_MAX_BYTES,
    )?;
    env_override(
        &mut config.startup_buffer.timeout_ms,
        &props::STREAM_PREBUFFER_TIMEOUT_MS,
    )?;
    if let Some(n) = parse_env::<usize>(&props::STREAM_SESSION_BUFFER)? {
        validate_session_buffer(n)?;
        config.session_buffer = n;
    }
    env_override(
        &mut config.live_recovery.request_timeout_ms,
        &props::STREAM_RECOVERY_REQUEST_TIMEOUT_MS,
    )?;
    env_override(
        &mut config.live_recovery.stale_upstream_timeout_ms,
        &props::STREAM_RECOVERY_STALE_UPSTREAM_TIMEOUT_MS,
    )?;
    env_override(
        &mut config.live_recovery.request_check_interval_ms,
        &props::STREAM_RECOVERY_REQUEST_CHECK_INTERVAL_MS,
    )?;
    env_override(
        &mut config.live_recovery.max_active_upstreams,
        &props::STREAM_RECOVERY_MAX_ACTIVE_UPSTREAMS,
    )?;
    env_override(
        &mut config.live_recovery.max_parallel_connect,
        &props::STREAM_RECOVERY_MAX_PARALLEL_CONNECT,
    )?;
    env_override(
        &mut config.live_recovery.max_piece_advance,
        &props::STREAM_RECOVERY_MAX_PIECE_ADVANCE,
    )?;
    env_override(
        &mut config.live_recovery.max_reasm_pieces_ahead,
        &props::STREAM_RECOVERY_MAX_REASM_PIECES_AHEAD,
    )?;
    bool_env_override(
        &mut config.live_audio_normalize,
        &props::STREAM_AUDIO_LIVE_NORMALIZE,
    )?;
    bool_env_override(
        &mut config.hls_audio.normalize,
        &props::STREAM_AUDIO_HLS_NORMALIZE,
    )?;
    if let Some(v) = config_env::var_os(props::STREAM_AUDIO_FFMPEG_PATH.env) {
        config.hls_audio.ffmpeg_path = v.into();
    }
    env_override(
        &mut config.hls.segment_packets,
        &props::STREAM_HLS_SEGMENT_PACKETS,
    )?;
    env_override(
        &mut config.hls.window_segments,
        &props::STREAM_HLS_WINDOW_SEGMENTS,
    )?;
    env_override(
        &mut config.hls.segment_duration_ms,
        &props::STREAM_HLS_SEGMENT_DURATION_MS,
    )?;
    env_override(
        &mut config.hls.startup_segments,
        &props::STREAM_HLS_STARTUP_SEGMENTS,
    )?;
    env_override(
        &mut config.hls.startup_timeout_ms,
        &props::STREAM_HLS_STARTUP_TIMEOUT_MS,
    )?;
    env_override(
        &mut config.hls_history.max_seconds,
        &props::STREAM_HLS_HISTORY_MAX_SECONDS,
    )?;
    env_override(
        &mut config.hls_history.max_bytes,
        &props::STREAM_HLS_HISTORY_MAX_BYTES,
    )?;
    env_override(
        &mut config.hls_history.global_max_bytes,
        &props::STREAM_HLS_HISTORY_TOTAL_BYTES,
    )?;
    env_override(&mut config.max_unchoked, &props::PEER_INBOUND_MAX_UNCHOKED)?;
    env_override(
        &mut config.max_inbound_peers,
        &props::PEER_INBOUND_MAX_CONNECTIONS,
    )?;
    apply_inbound_per_stream_env(
        &mut config,
        config_env::var(props::PEER_INBOUND_MAX_PER_STREAM.env),
    )?;
    env_override(&mut config.seed_ttl_secs, &props::STORE_SEED_TTL_SECS)?;
    bool_env_override(&mut config.enable_seeding, &props::PEER_SEEDING_ENABLED)?;
    // Read once: the proxy and private-network checks below need the explicit setting, not
    // just the resolved value.
    let enable_inbound_env = bool_from_env(props::PEER_INBOUND_ENABLED.env)?;
    if let Some(v) = enable_inbound_env {
        config.enable_inbound = v;
    }
    bool_env_override(&mut config.adopt_inbound, &props::PEER_INBOUND_ADOPT)?;
    let enable_port_mapping_env = bool_from_env(props::PEER_PORT_MAPPING_ENABLED.env)?;
    if let Some(v) = enable_port_mapping_env {
        config.enable_port_mapping = v;
    }
    env_override(
        &mut config.port_map_backend,
        &props::PEER_PORT_MAPPING_BACKEND,
    )?;
    if let Some(v) = parse_env(&props::PEER_PORT_MAPPING_EXTERNAL_PORT)? {
        config.port_map_external_port = Some(v);
    }
    if let Some(v) = bool_from_env(props::COMPAT_ENABLED.env)? {
        config.experimental_ace_compat = v;
    } else if let Some(v) = bool_from_env(props::COMPAT_ENABLED.aliases[0])? {
        config.experimental_ace_compat = v;
    }
    env_override(
        &mut config.ace_ts_startup_timeout_ms,
        &props::COMPAT_TS_STARTUP_TIMEOUT_MS,
    )?;
    if config.ace_ts_startup_timeout_ms > 600_000 {
        return Err("OUTPACE_ACE_TS_STARTUP_TIMEOUT_MS must be between 0 and 600000".into());
    }
    config.acestream_services = crate::acestream_search::SearchSettings {
        enabled: bool_from_env(props::COMPAT_SEARCH_ENABLED.env)?.unwrap_or(false),
    };
    bool_env_override(
        &mut config.bep9_content_id_fallback,
        &props::DISCOVERY_BEP9_CONTENT_ID_FALLBACK,
    )?;
    if let Some(v) = utf8_env(props::DISCOVERY_DESCRIPTOR_FALLBACK_ENTRIES.env, || {
        "OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES must be valid UTF-8"
    })? {
        config.descriptor_fallback_entries = v.parse().map_err(|_| {
            format!("OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES must be an integer from 0 to {MAX_DESCRIPTOR_FALLBACK_ENTRIES}")
        })?;
        validate_descriptor_fallback_entries(config.descriptor_fallback_entries)?;
    }
    bool_env_override(
        &mut config.broadcast_catalog_register,
        &props::BROADCAST_CATALOG_REGISTER,
    )?;
    bool_env_override(&mut config.broadcast_key_names, &props::BROADCAST_KEY_NAMES)?;
    bool_env_override(&mut config.managed_hls, &props::STREAM_ORIGIN_HLS_MANAGED)?;
    bool_env_override(&mut config.hls_as_ts, &props::STREAM_ORIGIN_HLS_AS_TS)?;
    bool_env_override(&mut config.metrics, &props::DIAGNOSTICS_METRICS_ENABLED)?;
    bool_env_override(&mut config.enable_cast, &props::CAST_ENABLED)?;
    bool_env_override(&mut config.enable_lists, &props::LISTS_ENABLED)?;
    bool_env_override(&mut config.enable_tvbus, &props::TVBUS_ENABLED)?;
    config.proxy = crate::outbound_proxy::settings_from_env()?;
    config.catalog_hosts =
        catalog_hosts_from_env(config_env::var(props::DISCOVERY_CATALOG_HOSTS.env))?;
    config.resolvers =
        crate::resolvers::ResolverSettings::from_env()?.with_imported(&config.data_dir)?;
    config.relay = crate::relay::RelaySettings::from_env()?;
    crate::outbound_proxy::normalize_proxy_env(
        &mut config,
        enable_inbound_env,
        enable_port_mapping_env,
    )?;
    // Preserve presence: explicit public-network settings conflict, implicit defaults normalize.
    let private_peers = optional_private_env(props::PRIVATE_PEERS.env)?;
    let private_descriptors = optional_private_env(props::PRIVATE_DESCRIPTORS.env)?;
    crate::private_network::apply_private_env(
        &mut config,
        private_peers.as_deref(),
        private_descriptors.as_deref(),
        enable_inbound_env,
        enable_port_mapping_env,
        config_env::var_os(props::DISCOVERY_TRACKERS.env).is_some(),
    )?;
    if config.peer_policy.is_private() {
        if let Some(raw) = optional_private_env(props::DISCOVERY_BOOTSTRAP_PEERS.env)?
            .filter(|raw| !raw.is_empty())
        {
            let bootstrap = acestream_swarm::peer_policy::PeerPolicy::from_private_peers(Some(
                &raw,
            ))
            .map_err(|_| {
                crate::private_network::PrivateConfigError("private_mode_invalid_bootstrap_peers")
            })?;
            crate::private_network::validate_private_config(&config, &bootstrap.endpoints())?;
        }
    }
    config
        .acestream_services
        .validate(config.peer_policy.is_private())?;
    config.acestream_identity = crate::engine_identity::settings_from_env()?;
    config.live_recovery.validate()?;
    config.startup_buffer.validate()?;
    config.hls.validate()?;
    config.hls_history.validate()?;
    config.normalization_config().validate()?;
    validate_cache_budget(&config)?;
    config.support_sources.validate(&config)?;
    Ok(config)
}

/// `OUTPACE_CATALOG_HOSTS`: unset keeps the built-in hosts. Diagnostics never echo the value.
fn catalog_hosts_from_env(
    raw: Result<String, std::env::VarError>,
) -> Result<acestream_swarm::catalog_hosts::CatalogHosts, Box<dyn std::error::Error>> {
    match utf8_value(raw, || "OUTPACE_CATALOG_HOSTS must be valid UTF-8")? {
        Some(raw) => acestream_swarm::catalog_hosts::CatalogHosts::parse(&raw)
            .map_err(|error| format!("OUTPACE_CATALOG_HOSTS {error}").into()),
        None => Ok(Default::default()),
    }
}

fn optional_private_env(name: &'static str) -> Result<Option<String>, Box<dyn std::error::Error>> {
    Ok(utf8_env(name, || "invalid private network setting")?)
}

pub(super) fn apply_broadcast_options_env(
    config: &mut Config,
    raw: Result<String, std::env::VarError>,
) -> Result<(), BroadcastOptionsError> {
    config.broadcast_options =
        parse_broadcast_options(utf8_value(raw, || BroadcastOptionsError)?.as_deref())?;
    Ok(())
}

pub(super) fn apply_inbound_per_stream_env(
    config: &mut Config,
    raw: Result<String, std::env::VarError>,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(value) = utf8_value(raw, || "OUTPACE_MAX_INBOUND_PER_STREAM must be valid UTF-8")? {
        config.max_inbound_per_stream = value.parse::<usize>().map_err(|_| {
            "OUTPACE_MAX_INBOUND_PER_STREAM must be an unsigned integer fitting usize"
        })?;
    }
    Ok(())
}

/// The inbound limits of `config`.
pub(crate) fn inbound_policy_from_config(
    config: &Config,
) -> acestream_swarm::listen::InboundPolicy {
    acestream_swarm::listen::InboundPolicy {
        max_inbound: config.max_inbound_peers,
        max_per_stream: config.max_inbound_per_stream,
        max_unchoked: config.max_unchoked,
    }
}

/// Construct the actual listener domain once, including canonical admission capacity. Its
/// limits are the registry's, which `PATCH /properties` changes in place.
pub(super) fn inbound_admission_from_config(
    registry: &acestream_swarm::listen::SeedRegistry,
    config: &Config,
) -> acestream_swarm::listen::InboundAdmission {
    registry.admission(inbound_policy_from_config(config))
}

pub(super) fn validate_descriptor_fallback_entries(
    entries: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    if entries > MAX_DESCRIPTOR_FALLBACK_ENTRIES {
        return Err(format!(
            "OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES must be at most {MAX_DESCRIPTOR_FALLBACK_ENTRIES}"
        )
        .into());
    }
    Ok(())
}

/// A strictly read variable: unset is `None`, a non-UTF-8 value is the caller's error.
///
/// Policy (#674): path-valued `OUTPACE_*` variables are read with `var_os` and accept any
/// bytes; every other `OUTPACE_*` variable rejects a non-UTF-8 value with an error naming it.
fn utf8_env<E>(name: &str, non_unicode: impl FnOnce() -> E) -> Result<Option<String>, E> {
    utf8_value(config_env::var(name), non_unicode)
}

/// [`utf8_env`] with the standard `"{name} must be valid UTF-8"` error.
pub(crate) fn strict_env(name: &str) -> Result<Option<String>, String> {
    utf8_env(name, || format!("{name} must be valid UTF-8"))
}

/// [`utf8_env`] over an already read value, for helpers that take the lookup result.
pub(super) fn utf8_value<E>(
    raw: Result<String, std::env::VarError>,
    non_unicode: impl FnOnce() -> E,
) -> Result<Option<String>, E> {
    match raw {
        Ok(raw) => Ok(Some(raw)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(non_unicode()),
    }
}

/// Parse a property's variable with [`FromStr`](std::str::FromStr). Unset reads as absent, a
/// non-UTF-8 value is rejected naming the variable (see [`strict_env`]), and a parse failure
/// returns the parser's error prefixed with the variable unless it already names it.
fn parse_env<T>(prop: &Prop) -> Result<Option<T>, Box<dyn std::error::Error>>
where
    T: std::str::FromStr,
    T::Err: Into<Box<dyn std::error::Error>>,
{
    match strict_env(prop.env)? {
        Some(raw) => raw.parse::<T>().map(Some).map_err(|error| {
            let error: Box<dyn std::error::Error> = error.into();
            if error.to_string().contains(prop.env) {
                error
            } else {
                format!("{}: {error}", prop.env).into()
            }
        }),
        None => Ok(None),
    }
}

/// Overwrite `slot` when [`parse_env`] finds a value.
pub(super) fn env_override<T>(slot: &mut T, prop: &Prop) -> Result<(), Box<dyn std::error::Error>>
where
    T: std::str::FromStr,
    T::Err: Into<Box<dyn std::error::Error>>,
{
    if let Some(value) = parse_env(prop)? {
        *slot = value;
    }
    Ok(())
}

/// `stream.session_buffer` bounds. A session allocates every slot of its channel when it starts,
/// and tokio panics on a capacity it cannot hold, so the depth has a ceiling.
fn validate_session_buffer(depth: usize) -> Result<(), String> {
    use crate::config::MAX_SESSION_BUFFER;
    if !(1..=MAX_SESSION_BUFFER).contains(&depth) {
        return Err(format!(
            "OUTPACE_SESSION_BUFFER must be >= 1 and <= {MAX_SESSION_BUFFER}"
        ));
    }
    Ok(())
}

/// Overwrite `slot` when [`bool_from_env`] finds a value for the property's variable.
fn bool_env_override(slot: &mut bool, prop: &Prop) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(value) = bool_from_env(prop.env)? {
        *slot = value;
    }
    Ok(())
}

pub(crate) fn bool_from_env(name: &str) -> Result<Option<bool>, Box<dyn std::error::Error>> {
    let value = match config_env::var(name) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(format!("{name} must be valid UTF-8 and one of: 1, true, 0, false").into());
        }
    };
    match value.as_str() {
        "1" | "true" => Ok(Some(true)),
        "0" | "false" => Ok(Some(false)),
        _ => Err(format!("invalid {name}: {value:?}; expected one of: 1, true, 0, false").into()),
    }
}

pub fn bootstrap_peers_from_env() -> Vec<SocketAddrV4> {
    // OUTPACE_ACE_PEERS=ip:port,ip:port — bootstrap peers for the proven live path
    // until DHT / ut_metadata discovery is wired.
    config_env::var(props::DISCOVERY_BOOTSTRAP_PEERS.env)
        .unwrap_or_default()
        .split(',')
        .filter_map(|s| s.trim().parse().ok())
        .collect()
}

/// Resolve the tracker list minted into broadcast descriptors and used for broadcast
/// self-announce. `OUTPACE_TRACKERS` — comma-separated `scheme://…` (typically
/// `udp://host:port/announce`) URLs — FULLY REPLACES `DEFAULT_BROADCAST_TRACKERS` when set
/// (non-empty after trimming); unset or blank leaves the public default in place so behavior is
/// byte-identical to before.
///
/// Per-entry handling (see `classify_tracker_entry`):
/// - No `scheme://` prefix: obviously unusable — a broadcast pointed only at such entries would
///   be undiscoverable — so it is dropped with a warning rather than minted into a broken
///   descriptor. Ditto entries longer than the announce path's
///   [`acestream_swarm::discover::MAX_TRACKER_URL_LEN`], which its resolver would skip anyway.
/// - Well-formed but not lowercase `udp://` (e.g. `http://…`, `ws://…`, `UDP://…`): KEPT —
///   other consumers of the minted descriptor may use it — but outpace's own self-announce
///   resolver (`acestream_swarm::discover::resolve_trackers`) only strips a literal lowercase
///   `udp://` prefix, so outpace itself will never announce there; a warning says so.
/// - The kept list is clamped to [`acestream_swarm::discover::MAX_TRACKERS`] with a warning — the
///   same cap the announce path applies.
///
/// If *every* override entry is dropped the result is empty (DHT-only discovery); we deliberately
/// do NOT reinstate the public default in that case, since the operator explicitly opted out of
/// it and silently re-announcing on a public tracker would defeat the point of the override.
pub fn broadcast_trackers_from_env() -> Vec<String> {
    use acestream_swarm::discover::{MAX_TRACKERS, MAX_TRACKER_URL_LEN};
    let raw = config_env::var(props::DISCOVERY_TRACKERS.env).unwrap_or_default();
    if raw.trim().is_empty() {
        return DEFAULT_BROADCAST_TRACKERS
            .iter()
            .map(|s| s.to_string())
            .collect();
    }
    let mut out = Vec::new();
    for s in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        match classify_tracker_entry(s) {
            TrackerEntryClass::Udp => out.push(s.to_string()),
            TrackerEntryClass::NonUdpScheme => {
                crate::alog!(
                    "[broadcast] WARNING: OUTPACE_TRACKERS entry {s:?} is not a lowercase udp:// URL; outpace only self-announces to udp:// trackers, so this entry is minted into broadcast descriptors for other clients only"
                );
                out.push(s.to_string());
            }
            TrackerEntryClass::TooLong => {
                crate::alog!(
                    "[broadcast] WARNING: ignoring over-long OUTPACE_TRACKERS entry ({} bytes > {MAX_TRACKER_URL_LEN} max); the announce path would skip it anyway",
                    s.len()
                );
            }
            TrackerEntryClass::Malformed => {
                crate::alog!(
                    "[broadcast] WARNING: ignoring malformed OUTPACE_TRACKERS entry {s:?} (no scheme:// prefix); it will not be minted into broadcast descriptors"
                );
            }
        }
    }
    if out.len() > MAX_TRACKERS {
        crate::alog!(
            "[broadcast] WARNING: OUTPACE_TRACKERS has {} usable entries; keeping only the first {MAX_TRACKERS} (the announce path's cap)",
            out.len()
        );
        out.truncate(MAX_TRACKERS);
    }
    out
}

/// How one `OUTPACE_TRACKERS` entry is treated. Pure classification (no logging) so the warn
/// branches of [`broadcast_trackers_from_env`] are unit-testable without capturing stderr.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TrackerEntryClass {
    /// Lowercase `udp://…` — minted into descriptors AND self-announced by outpace.
    Udp,
    /// Well-formed `scheme://rest` but not lowercase `udp://` (e.g. `http://`, `ws://`,
    /// `UDP://`). Kept in the minted descriptor for other clients, but never self-announced:
    /// `acestream_swarm::discover::resolve_trackers` only strips a literal lowercase `udp://` prefix.
    NonUdpScheme,
    /// Longer than [`acestream_swarm::discover::MAX_TRACKER_URL_LEN`]; the announce path skips such
    /// entries, so minting them would be dead weight — dropped.
    TooLong,
    /// No `scheme://` prefix — obviously unusable, dropped. This is only a minimal sanity
    /// check, not a full URL validator.
    Malformed,
}

pub(super) fn classify_tracker_entry(s: &str) -> TrackerEntryClass {
    if s.len() > acestream_swarm::discover::MAX_TRACKER_URL_LEN {
        return TrackerEntryClass::TooLong;
    }
    match s.split_once("://") {
        Some((scheme, rest)) if !scheme.is_empty() && !rest.is_empty() => {
            if scheme == "udp" {
                TrackerEntryClass::Udp
            } else {
                TrackerEntryClass::NonUdpScheme
            }
        }
        _ => TrackerEntryClass::Malformed,
    }
}

/// Install the process-wide discovery and diagnostics settings `config` changes from the
/// library defaults, before any lookup: the catalog hosts (never in private mode, which
/// contacts no catalog), the tracker and transport-fetch opt-ins and detailed seeding logs. A
/// setting left at its default is not written, so a fresh process starts from the library
/// defaults and an embedder's own setting is kept. Each field of `config` then holds what the
/// process uses, inherited settings included, so the property store reports them and moves
/// from them. `PATCH /properties` replaces them later through [`publish_process_policy`].
pub(crate) fn install_process_policy(config: &mut Config) {
    if !config.peer_policy.is_private() {
        if !config.catalog_hosts.is_built_in() {
            acestream_swarm::catalog_hosts::install(&config.catalog_hosts);
        }
        config.catalog_hosts = acestream_swarm::catalog_hosts::current();
    }
    if config.tracker_allow_non_global {
        acestream_swarm::discover::set_tracker_allow_non_global(true);
    }
    config.tracker_allow_non_global =
        acestream_swarm::discover::TrackerPolicy::current().allow_non_global;
    if config.transport_allow_non_global {
        acestream_swarm::resolve::set_transport_allow_non_global(true);
    }
    config.transport_allow_non_global = acestream_swarm::resolve::allow_non_global_transport();
    if config.seed_debug {
        acestream_swarm::seed::set_seed_debug(true);
    }
    config.seed_debug = acestream_swarm::seed::seed_debug();
}

/// Give the process-wide settings of [`install_process_policy`] the values of `config`, defaults
/// included. That function only opts in, so an engine that starts again in the same process
/// ([`crate::embed`]) would otherwise keep what an earlier one allowed.
pub(crate) fn reset_process_policy(config: &Config) {
    acestream_swarm::catalog_hosts::install(&config.catalog_hosts);
    acestream_swarm::discover::set_tracker_allow_non_global(config.tracker_allow_non_global);
    acestream_swarm::resolve::set_transport_allow_non_global(config.transport_allow_non_global);
    acestream_swarm::seed::set_seed_debug(config.seed_debug);
}

/// Move the process-wide settings of [`install_process_policy`] from `previous` to `config`,
/// writing only those that changed: every later announce, transport fetch and catalog lookup,
/// and every seeding session that starts afterwards, uses them.
pub(crate) fn publish_process_policy(previous: &Config, config: &Config) {
    if previous.catalog_hosts != config.catalog_hosts && !config.peer_policy.is_private() {
        acestream_swarm::catalog_hosts::install(&config.catalog_hosts);
    }
    if previous.tracker_allow_non_global != config.tracker_allow_non_global {
        acestream_swarm::discover::set_tracker_allow_non_global(config.tracker_allow_non_global);
    }
    if previous.transport_allow_non_global != config.transport_allow_non_global {
        acestream_swarm::resolve::set_transport_allow_non_global(config.transport_allow_non_global);
    }
    if previous.seed_debug != config.seed_debug {
        acestream_swarm::seed::set_seed_debug(config.seed_debug);
    }
}

/// The checks [`super::build_runtime`] runs on a [`Config`] that read a property `PATCH /properties`
/// applies to the running engine, against the rest of that `Config`. The property store runs
/// them on the configuration it would publish, so a change the running `Config` (an
/// embedder's included) could not start with is held instead of applied.
pub(crate) fn validate_live_fields(config: &Config) -> Result<(), Box<dyn std::error::Error>> {
    config
        .acestream_services
        .validate(config.peer_policy.is_private())?;
    // The session scope's cross-field rules, which a value set without any layer (an
    // embedder's `Config`) takes part in too.
    validate_session_buffer(config.session_buffer)?;
    config.startup_buffer.validate()?;
    config.live_recovery.validate()?;
    config.hls.validate()?;
    config.hls_history.validate()?;
    config.normalization_config().validate()?;
    crate::broadcast::validate_key_labels(config)?;
    validate_cache_budget(config)?;
    crate::broadcast::validate_store_fits_profiles(config)?;
    Ok(())
}

/// The checks [`super::build_runtime`] runs on a whole [`Config`] that read a property a reload
/// applies, besides [`validate_live_fields`] and what the units check themselves. The property store runs them on the configuration
/// a unit would reload to, so one the running `Config` could not start with is held. The SRT
/// settings are left to their unit, which reads the passphrase file: another unit's reload must
/// not depend on it.
pub(crate) fn validate_unit_fields(config: &Config) -> Result<(), Box<dyn std::error::Error>> {
    validate_live_fields(config)?;
    config.support_sources.validate(config)?;
    crate::private_network::validate_private_config(config, &[])?;
    crate::outbound_proxy::validate_proxy_config(config)?;
    if let Some(relay) = &config.relay {
        relay.validate()?;
    }
    Ok(())
}
