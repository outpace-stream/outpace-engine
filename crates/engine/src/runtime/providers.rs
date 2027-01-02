//! Validate and assemble providers before listener startup. The manager owns its
//! session reaper. EngineRuntime hands the seed reaper to the serving future,
//! which joins it through RuntimeTasks on startup failure and normal shutdown.
use super::{
    broadcast_trackers_from_env, configuration::validate_descriptor_fallback_entries, disk,
    inbound_policy_from_config, install_process_policy, units, validate_live_fields, EngineRuntime,
    RuntimeTasks,
};
use crate::ace_provider::AceProvider;
use crate::broadcast::{preflight_broadcasts, BroadcastRegistry};
use crate::broadcast_options::validate_broadcast_options;
use crate::broadcast_pull::validate_source_map;
use crate::config::{load_or_create_identity, Config};
use crate::http::BroadcastState;
use crate::manager::StreamManager;
use crate::provider::ProviderRegistry;
use net::http_fetch::FetchPolicy;
use std::net::SocketAddrV4;
use std::sync::Arc;

#[cfg(test)]
pub(super) fn ace_provider_from_config(provider: AceProvider, config: &Config) -> AceProvider {
    let resolvers = Arc::new(crate::resolvers::Resolvers::new(&config.resolvers));
    resolvers.log_configuration();
    let policy = crate::session_policy::SessionPolicy::from_config(config, None).fixed();
    ace_provider_with_resolvers(provider, config, resolvers, policy)
}

/// [`ace_provider_from_config`] with resolvers the relay (#614) shares: one down-memory, cache
/// and replay memory per resolver for playback and relaying alike.
/// New sessions read prefetch, repeat skipping, startup buffering and live recovery from `policy`.
fn ace_provider_with_resolvers(
    provider: AceProvider,
    config: &Config,
    resolvers: Arc<crate::resolvers::Resolvers>,
    policy: crate::session_policy::SessionPolicyRx,
) -> AceProvider {
    provider
        .with_resolvers(resolvers)
        .with_bep9_content_id_fallback(config.bep9_content_id_fallback)
        .with_descriptor_fallback(
            config.descriptor_fallback_dir(),
            config.descriptor_fallback_entries,
        )
        .with_session_policy(policy)
}

pub async fn build_runtime(
    mut config: Config,
    bootstrap_peers: Vec<SocketAddrV4>,
) -> Result<EngineRuntime, Box<dyn std::error::Error>> {
    validate_live_fields(&config)?;
    crate::engine_identity::validate(&config.acestream_identity)?;
    let srt_config = config.srt.prepare(cfg!(feature = "srt"))?;
    config.support_sources.validate(&config)?;
    crate::private_network::validate_private_config(&config, &bootstrap_peers)?;
    crate::outbound_proxy::validate_proxy_config(&config)?;
    // Validate the complete ordered map before normalizer, filesystem, identity, or
    // runtime side effects, including when Config was constructed directly in Rust.
    let source_policy = FetchPolicy {
        allow_non_global: config.allow_non_global_broadcast_source,
    };
    let source_configs = validate_source_map(&config.broadcast_sources, source_policy)?;
    validate_broadcast_options(&config.broadcast_options)?;
    validate_descriptor_fallback_entries(config.descriptor_fallback_entries)?;
    if let Some(relay) = &config.relay {
        relay.validate()?;
    }
    let local_descriptors = config.private_descriptors.load()?;
    preflight_broadcasts(&config)?;
    disk::preflight_disk_cache_paths(&config)?;
    let normalizer = crate::hls_audio::preflight(&config.normalization_config()).await?;

    // This must precede identity creation and, critically, the disk cache's remove_dir_all.
    // `build_runtime` is the single validation boundary for both env-derived Config and direct
    // library/test callers, and it runs before any destructive operation.
    disk::prepare_disk_cache_paths(&mut config)?;
    let identity = Arc::new(load_or_create_identity(&config.data_dir)?);
    // Signed handshakes advertise the port we actually listen on (`p`), or 0 when inbound is off.
    acestream_swarm::engine_profile::set_listen_port(if config.enable_inbound {
        config.peer_listen.port()
    } else {
        0
    });
    crate::engine_identity::apply(&config)?;
    // Before any provider, listener or announcer opens a socket.
    net::proxy::install(&config.proxy);
    install_process_policy(&mut config);

    disk::reset_disk_cache(&config)?;

    // Register enabled providers: "ace", and "tvbus" when it is switched on.
    let seed_registry = acestream_swarm::listen::SeedRegistry::new();
    seed_registry.set_inbound_policy(inbound_policy_from_config(&config));
    if config.adopt_inbound {
        if config.enable_inbound {
            seed_registry.enable_inbound_adoption();
        } else {
            crate::alog!("[inbound] OUTPACE_ADOPT_INBOUND has no effect while inbound is off");
        }
    }
    // Public-reachability monitor (issue #22): only created when inbound serving is on. With
    // inbound off we can never be dialed, so nothing harvests `yourip` or counts inbound peers
    // and the whole feature is inert — no behavior change (issue #22 task 5).
    let reachability = config
        .enable_inbound
        .then(|| Arc::new(acestream_swarm::reachability::ReachabilityMonitor::new()));
    let (reachability_tx, reachability_rx) = tokio::sync::watch::channel(reachability.clone());
    let mut registry = ProviderRegistry::new();
    // The single resolved external inbound endpoint. Advertise the *peer* port, never the HTTP
    // API port (issue #21); `None` when inbound serving is off (no listener to back it). Both
    // the leech/seeder self-announce and `broadcasts.inbound_peer_port` are threaded from this
    // one value so tracker + DHT + PEX advertise one identical endpoint.
    let inbound_peer_port = config.enable_inbound.then_some(config.peer_listen.port());
    let (announce_port_tx, announce_port_rx) = tokio::sync::watch::channel(inbound_peer_port);
    // Parsed once, so its warnings are logged once: minted into new broadcasts and added to
    // the content-id lookup trackers (#578). Private mode contacts no trackers.
    let process_trackers = if config.peer_policy.is_private() {
        vec![]
    } else {
        broadcast_trackers_from_env()
    };
    // Only playback (the `ace` network) and the relay ask resolvers.
    let ace = config.networks.iter().any(|n| n == "ace");
    let resolvers = Arc::new(crate::resolvers::Resolvers::new(&config.resolvers));
    if ace || config.relay.is_some() {
        resolvers.log_configuration();
    }
    let broadcast_registry = BroadcastRegistry::with_persist_and_options(
        &config.data_dir,
        config.cache_type,
        config.cache_dir.clone(),
        config.broadcast_options.clone(),
    )?;
    // The `session` scope (design 5.1): the provider, the manager and the origin relay read it
    // when they create a session, packager or lease; `PATCH /properties` publishes to it.
    let (session_policy_tx, session_policy) = tokio::sync::watch::channel(Arc::new(
        crate::session_policy::SessionPolicy::from_config(&config, normalizer),
    ));
    // Seed store bounds, the VOD reserve and the reaper TTL: shared by the provider, the
    // broadcasts and the reaper, and updated in place by `PATCH /properties`.
    let store_policy = crate::store_policy::StorePolicy::from_config(&config);
    let mut key_lookup: Option<Arc<dyn Fn() -> crate::relay::KeyLookup + Send + Sync>> = None;
    let mut playback_resolvers = None;
    let mut descriptor_fallback = None;
    if config.networks.iter().any(|n| n == "ace") {
        let provider = AceProvider::new(identity.clone(), config.peer_listen.port())
            .with_peer_policy(config.peer_policy.clone())
            .with_trackers(crate::ace_provider::content_id_lookup_trackers(
                &process_trackers,
            ))
            .with_local_descriptors(local_descriptors.clone())
            .with_bootstrap_peers(bootstrap_peers)
            .with_seed_registry(seed_registry.clone())
            .with_broadcast_registry(broadcast_registry.clone())
            .with_store_policy(store_policy.clone())
            .with_cache(config.cache_type, config.cache_dir.clone());
        let provider = ace_provider_with_resolvers(
            provider,
            &config,
            Arc::clone(&resolvers),
            session_policy.clone(),
        )
        .with_seeding_enabled(config.enable_seeding)
        .with_inbound_announce_port_receiver(announce_port_rx.clone())
        .with_reachability_receiver(reachability_rx);
        let provider = Arc::new(provider);
        playback_resolvers = Some(provider.shared_resolvers());
        descriptor_fallback = Some(provider.descriptor_fallback_store());
        let relay_provider = Arc::clone(&provider);
        key_lookup = Some(Arc::new(move || {
            crate::ace_provider::relay_key_lookup(Arc::clone(&relay_provider))
        }));
        registry.register_ace(provider);
    }
    let tvbus_inbound = config
        .enable_tvbus
        .then(|| crate::tvbus_provider::InboundSettings::from_config(&config));
    if let Some(inbound) = &tvbus_inbound {
        registry.register(Arc::new(crate::tvbus_provider::TvbusProvider::new(
            &config,
            store_policy.clone(),
            inbound.clone(),
            session_policy.clone(),
        )));
    }
    // Relay mode (#614): the open resolver API on its own listener, bound when serving starts.
    // Private mode never gets here with a relay (it is refused with the other private checks).
    // With the ace provider, the relay also looks `key:` names up in the DHT itself (#667).
    let relay_sources = units::RelaySources {
        playback: playback_resolvers.clone(),
        own: resolvers.clone(),
        key_lookup,
        cache_dir: crate::relay::cache_dir(&config.data_dir),
    };
    let relay = config.relay.as_ref().map(|settings| {
        units::RelaySources::build(
            settings,
            resolvers,
            relay_sources.key_lookup.as_ref().map(|lookup| lookup()),
            &relay_sources.cache_dir,
            None,
        )
    });
    let networks: Vec<String> = registry.networks().iter().map(|s| s.to_string()).collect();

    let manager = StreamManager::with_session_policy(registry, session_policy, config.max_sessions);
    manager.spawn_reaper();
    let broadcasts = BroadcastState {
        peer_policy: config.peer_policy.clone(),
        registry: broadcast_registry,
        seed_registry: seed_registry.clone(),
        // Process trackers select fresh identities only. Resumed announcements use the
        // validated transport's own list, including an empty list.
        trackers: process_trackers,
        store: store_policy.clone(),
        inbound_peer_port: announce_port_rx,
    };

    // Engine-wide traffic totals (#745) count inbound uploads from the seed registry and fold in
    // each broadcast as it is removed.
    manager.engine_traffic().attach(&broadcasts.registry);
    broadcasts
        .registry
        .set_traffic(manager.engine_traffic().clone());
    broadcasts.registry.set_source_policy(source_policy);
    // A private-mode daemon never publishes descriptors to the public catalog.
    broadcasts.registry.set_catalog_registration(
        config.broadcast_catalog_register && !config.peer_policy.is_private(),
    );
    broadcasts
        .registry
        .set_catalog_allowed(!config.peer_policy.is_private());
    crate::broadcast::configure_key_names(&broadcasts.registry, &config)?;

    // Reconstruct/reserve identities without starting announcements or readers. Serving
    // startup owns network work only after listeners are established.
    let reloaded = match broadcasts
        .registry
        .reload_persisted(
            &broadcasts.seed_registry,
            broadcasts.store_bytes(),
            &source_configs.keys().cloned().collect(),
        )
        .await
    {
        Ok(reloaded) => reloaded,
        Err(error) => {
            broadcasts.close_admissions();
            let _ = broadcasts.shutdown().await;
            manager.shutdown().await;
            return Err(Box::new(error));
        }
    };
    if !reloaded.is_empty() {
        crate::alog!(
            "[broadcast] reloaded {} persisted broadcast(s)",
            reloaded.len()
        );
    }

    // Start maintenance only once fallible construction has succeeded.
    let mut background = RuntimeTasks::default();
    // Runs even with a zero TTL (parked on the watch), so `store.seed.ttl_secs` can start it.
    background.spawn(crate::store_policy::run_seed_reaper(
        seed_registry.clone(),
        store_policy.seed_ttl(),
    ));
    Ok(EngineRuntime {
        config,
        networks,
        manager,
        seed_registry,
        broadcasts,
        reachability,
        reachability_tx,
        announce_port_tx,
        session_policy_tx,
        identity,
        source_configs,

        srt_config,
        relay,
        relay_sources,
        playback_resolvers,
        tvbus_inbound,
        descriptor_fallback,
        http_drain_limit: None,

        background,
    })
}
