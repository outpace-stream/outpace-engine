//! Shared outpace runtime setup for the daemon and CLI commands.
//!
//! The serving future owns the reloadable listener units, support service and
//! background tasks. serve_http_until_ready joins them on every return path,
//! then drains broadcasts and the stream manager. Dropping the future drops
//! the owners, aborting tasks that could otherwise outlive the daemon.
mod configuration;
mod disk;
#[cfg(test)]
use disk::preflight_disk_cache_paths;
mod providers;

use configuration::inbound_admission_from_config;
pub(crate) use configuration::{
    bool_from_env, checked_config, inbound_policy_from_config, install_process_policy,
    publish_process_policy, reset_process_policy, strict_env, validate_live_fields,
    validate_unit_fields,
};
pub use configuration::{
    bootstrap_peers_from_env, broadcast_trackers_from_env, config_from_env, data_dir_from_env,
};
pub use providers::build_runtime;

use crate::broadcast::{Broadcast, BroadcastError};
use crate::broadcast_pull::ValidatedSourceConfig;
use crate::config::Config;
#[cfg(test)]
use crate::http::router;
use crate::http::{AppState, BroadcastState};
use crate::manager::StreamManager;
#[cfg(test)]
use crate::{
    ace_provider::AceProvider,
    broadcast::preflight_broadcasts,
    config::{safe_in_memory_pool_limit, CacheType, MAX_DESCRIPTOR_FALLBACK_ENTRIES},
    props,
    provider::ProviderRegistry,
};
#[cfg(test)]
use configuration::{
    apply_broadcast_options_env, apply_inbound_per_stream_env, classify_tracker_entry, utf8_value,
    TrackerEntryClass, DEFAULT_BROADCAST_TRACKERS,
};
#[cfg(test)]
use disk::{prepare_disk_cache_paths, validate_cache_budget_for_object_limit};
use net::http_fetch::FetchPolicy;
#[cfg(test)]
use providers::ace_provider_from_config;
use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
#[cfg(all(test, unix))]
use {configuration::env_override, disk::DISK_CACHE_SENTINEL};

/// How often the daemon logs its public-reachability status (issue #22). Slow-changing signal,
/// so a couple of minutes keeps the noise low (cf. the 4-min seeder self-announce cadence).
const REACHABILITY_STATUS_INTERVAL: std::time::Duration = std::time::Duration::from_secs(120);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BroadcastIngestUrls {
    pub raw: String,
    pub rtmp: String,
}

pub struct EngineRuntime {
    pub config: Config,
    pub networks: Vec<String>,
    pub manager: Arc<StreamManager>,
    pub seed_registry: acestream_swarm::listen::SeedRegistry,
    pub broadcasts: BroadcastState,
    /// Daemon-wide public-reachability observability (issue #22). `Some` only when inbound
    /// serving is enabled — with inbound off we can't be dialed, so harvesting/counting is
    /// entirely absent and the status logger never runs.
    pub reachability: Option<Arc<acestream_swarm::reachability::ReachabilityMonitor>>,
    /// What the provider harvests `yourip` into: [`Self::reachability`], until a reload of the
    /// `peer` unit replaces it with the listener's new monitor.
    reachability_tx:
        tokio::sync::watch::Sender<Option<Arc<acestream_swarm::reachability::ReachabilityMonitor>>>,
    announce_port_tx: tokio::sync::watch::Sender<Option<u16>>,
    /// Publishes the `session` scope to the provider, the manager and the origin relay.
    session_policy_tx: tokio::sync::watch::Sender<Arc<crate::session_policy::SessionPolicy>>,
    identity: Arc<acestream_wire::identity::Identity>,
    source_configs: BTreeMap<String, ValidatedSourceConfig>,

    srt_config: Option<crate::srt::config::PreparedConfig>,
    /// The resolver relay (#614), when `OUTPACE_RESOLVER_BIND` is set.
    relay: Option<Arc<crate::relay::Relay>>,
    relay_sources: units::RelaySources,
    /// The playback provider's resolvers and descriptor fallback store, which
    /// `PATCH /properties` replaces and resizes. `None` without the `ace` network.
    playback_resolvers: Option<crate::resolvers::SharedResolvers>,
    descriptor_fallback: Option<crate::ace_provider::descriptor_fallback::DescriptorFallback>,
    tvbus_inbound: Option<Arc<crate::tvbus_provider::InboundSettings>>,

    /// How long a stop waits for open HTTP requests. `None`, the daemon's choice, waits until they
    /// end: its service manager has its own limit.
    pub(crate) http_drain_limit: Option<std::time::Duration>,

    background: RuntimeTasks,
}

/// Long-lived maintenance and listener tasks the runtime starts. Shutdown cancels and joins
/// them; dropping the owner (an unserved runtime, or a cancelled serving future) aborts them.
struct RuntimeTasks {
    cancel: tokio::sync::watch::Sender<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Default for RuntimeTasks {
    fn default() -> Self {
        Self {
            cancel: tokio::sync::watch::channel(false).0,
            tasks: Vec::new(),
        }
    }
}

impl RuntimeTasks {
    /// Run `future` until it finishes or the runtime is cancelled.
    fn spawn(&mut self, future: impl std::future::Future<Output = ()> + Send + 'static) {
        self.spawn_until(move |mut cancel| async move {
            if *cancel.borrow() {
                return;
            }
            tokio::select! {
                biased;
                _ = cancel.changed() => {}
                _ = future => {}
            }
        });
    }

    /// Start a task that observes cancellation itself, so it can clean up before returning.
    fn spawn_until<F, Fut>(&mut self, run: F)
    where
        F: FnOnce(tokio::sync::watch::Receiver<bool>) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        self.tasks.push(tokio::spawn(run(self.cancel.subscribe())));
    }

    async fn shutdown(&mut self) {
        self.cancel.send_replace(true);
        // Pop a handle only after it finished: if this future is dropped mid-join, every
        // unfinished task is still owned and aborted by `Drop`.
        while let Some(task) = self.tasks.last_mut() {
            let _ = task.await;
            self.tasks.pop();
        }
    }
}

impl Drop for RuntimeTasks {
    fn drop(&mut self) {
        self.cancel.send_replace(true);
        for task in &self.tasks {
            task.abort();
        }
    }
}

pub fn broadcast_ingest_urls(
    http_bind: SocketAddr,
    rtmp_bind: SocketAddr,
    public_host: Option<String>,
    name: &str,
) -> BroadcastIngestUrls {
    let public_host = public_host.as_deref();
    let raw_host = public_host
        .map(url_host)
        .unwrap_or_else(|| url_host_from_ip(http_bind.ip()));
    let rtmp_host = public_host
        .map(url_host)
        .unwrap_or_else(|| url_host_from_ip(rtmp_bind.ip()));
    BroadcastIngestUrls {
        raw: format!(
            "http://{}:{}/broadcast/{}",
            raw_host,
            http_bind.port(),
            name
        ),
        rtmp: format!("rtmp://{}:{}/live/{}", rtmp_host, rtmp_bind.port(), name),
    }
}

fn url_host(host: &str) -> String {
    host.parse()
        .map(url_host_from_ip)
        .unwrap_or_else(|_| host.to_string())
}

fn url_host_from_ip(ip: IpAddr) -> String {
    match ip {
        IpAddr::V4(ip) => ip.to_string(),
        IpAddr::V6(ip) => format!("[{ip}]"),
    }
}

pub async fn serve_http(runtime: EngineRuntime) -> Result<(), Box<dyn std::error::Error>> {
    // Registered first: until then a SIGHUP ends the process, as it does by default. One during
    // startup is a reload once the engine serves.
    let hangup = hangup::Hangup::install();
    serve_http_until_ready(runtime, shutdown_signal(), None, hangup).await
}

/// [`serve_http`] with a caller-supplied shutdown trigger instead of Ctrl+C/SIGTERM, for
/// callers that deliver stop requests another way (the Windows SCM, [`crate::embed`]). It
/// installs no signal handler.
/// `ready` runs once every listener is bound and startup has succeeded, just before serving.
pub async fn serve_http_with_shutdown(
    runtime: EngineRuntime,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    ready: impl FnOnce() + Send + 'static,
) -> Result<(), Box<dyn std::error::Error>> {
    let ready: ReadyHook = Box::new(ready);
    serve_http_until_ready(runtime, shutdown, Some(ready), hangup::Hangup::none()).await
}

/// The real serving/cleanup path accepts a shutdown future, allowing controlled local
/// lifecycle tests without process-global signal/environment mutation.
#[cfg(test)]
pub(crate) async fn serve_http_until(
    runtime: EngineRuntime,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> Result<(), Box<dyn std::error::Error>> {
    serve_http_until_ready(runtime, shutdown, None, hangup::Hangup::none()).await
}

type ReadyHook = Box<dyn FnOnce() + Send>;

async fn serve_http_until_ready(
    mut runtime: EngineRuntime,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    ready: Option<ReadyHook>,
    hangup: hangup::Hangup,
) -> Result<(), Box<dyn std::error::Error>> {
    let manager = runtime.manager.clone();
    let broadcasts = runtime.broadcasts.clone();
    // Owned here, outside the serving future: every startup error, HTTP exit or cancellation
    // of this future stops the listeners, their connections and maintenance.
    let mut background = std::mem::take(&mut runtime.background);
    let mut support = None;
    let mut listeners = None;
    let result = serve_http_inner(
        runtime,
        shutdown,
        ready,
        hangup,
        &mut support,
        &mut listeners,
        &mut background,
    )
    .await;
    // Retain this owner outside startup/HTTP serving: every returned error joins
    // native cleanup before registry deletion can release a producer authority.
    broadcasts.close_admissions();
    let srt_cleanup = match &listeners {
        Some(listeners) => listeners.shutdown().await,
        None => Ok(()),
    };
    let result = match (result, srt_cleanup) {
        (Ok(()), Err(error)) => Err(Box::new(error) as Box<dyn std::error::Error>),
        (result, _) => result,
    };
    background.shutdown().await;

    // Retain the service outside the serving future so every returned startup/HTTP
    // error still joins support before the shared manager is shut down.
    let support_cleanup = if let Some(service) = support {
        service.shutdown().await
    } else {
        true
    };
    let result = if result.is_ok() && !support_cleanup {
        Err(Box::new(std::io::Error::other("support cleanup failed")) as Box<dyn std::error::Error>)
    } else {
        result
    };
    broadcasts.close_admissions();
    let cleanup = broadcasts.shutdown().await;
    // Both listener/startup errors and normal HTTP draining must finish HLS cleanup.
    let manager_cleanup = manager.shutdown().await;
    if !manager_cleanup {
        crate::alog!("[runtime] stream manager cleanup failed");
    }
    match (result, cleanup) {
        (Err(error), cleanup) => {
            if let Err(cleanup) = cleanup {
                crate::alog!("[broadcast] cleanup: {}", cleanup.code());
            }
            Err(error)
        }
        (Ok(()), Err(error)) => Err(Box::new(error)),
        (Ok(()), Ok(())) if !manager_cleanup => Err(Box::new(std::io::Error::other(
            "stream manager cleanup failed",
        ))),
        (Ok(()), Ok(())) => Ok(()),
    }
}

/// Resolves when `shutdown` does, or when the SRT listener running then ends by itself, which
/// sets `failed`. `current` holds that listener's completion; a reload replaces it.
async fn supervised_srt_shutdown(
    shutdown: impl std::future::Future<Output = ()>,
    mut current: tokio::sync::watch::Receiver<Option<tokio::sync::watch::Receiver<bool>>>,
    failed: std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    let exited = async move {
        loop {
            let completed = current.borrow_and_update().clone();
            let ended = async move {
                let Some(mut completed) = completed else {
                    return std::future::pending::<()>().await;
                };
                // A dropped sender is an end too.
                let _ = completed.wait_for(|completed| *completed).await;
            };
            tokio::select! { biased;
                changed = current.changed() => {
                    if changed.is_err() {
                        return std::future::pending::<()>().await;
                    }
                    continue;
                }
                () = ended => {}
            }
            // A reload retires the listener in `current` before it stops it, so an end that came
            // after that is expected, also when it was seen first.
            if !current.has_changed().unwrap_or(true) {
                return;
            }
        }
    };
    tokio::select! { biased;
        () = shutdown => {},
        () = exited => { failed.store(true, std::sync::atomic::Ordering::Release); },
    }
}

async fn serve_http_inner(
    runtime: EngineRuntime,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    ready: Option<ReadyHook>,
    hangup: hangup::Hangup,
    support_owner: &mut Option<Arc<crate::support::SupportService>>,
    listeners_owner: &mut Option<Arc<units::ListenerUnits>>,
    background: &mut RuntimeTasks,
) -> Result<(), Box<dyn std::error::Error>> {
    let EngineRuntime {
        config,
        networks,
        manager,
        seed_registry,
        broadcasts,
        reachability: _,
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
        http_drain_limit,

        background: _,
    } = runtime;
    let shutdown = Box::pin(shutdown);

    // Startup banner: plain `eprintln!` on purpose. These lines are read live by whoever
    // just ran the daemon, so they intentionally skip the `alog!` timestamp/`[tag]` prefix.
    // Operational events that fire *later* (RTMP death, shutdown) do use `alog!`; see the
    // `logging` crate docs before adding a line here.
    eprintln!(
        "outpace: node_id={} data_dir={}",
        hex_node_id(&identity),
        config.data_dir.display()
    );

    if let Some(count) = config.peer_policy.endpoint_count() {
        eprintln!("outpace: private peer mode ({count} allowed outbound endpoints; inbound peers and public discovery/advertising disabled)");
    }
    // The relay always applies the public-destination policy; there is no opt-out. Its
    // retained replay shares the native packagers' history configuration and budget.
    // The relay, HLS-as-TS, search and cast services always exist (none starts a task until
    // used), so `PATCH /properties` can switch them for new requests through their gates.
    let origin_hls = {
        let (history, budget) = manager.history_context();
        let relay = crate::origin_hls::OriginHls::new_with_session_policy(
            FetchPolicy::default(),
            history,
            budget,
        );
        relay.set_accepting(config.managed_hls);
        relay
    };
    // Like the relay, HLS-as-TS always applies the public-destination policy.
    let hls_as_ts = crate::hls_as_ts::HlsAsTs::new(FetchPolicy::default());
    hls_as_ts.set_accepting(config.hls_as_ts);
    // AceStream search conflicts with private peer mode, which only a restart changes.
    let acestream_search = if config.peer_policy.is_private() {
        None
    } else {
        Some(Arc::new(
            crate::acestream_search::SearchService::new(crate::acestream_search::SearchSettings {
                enabled: true,
            })
            .map_err(|_| "invalid AceStream search service configuration")?,
        ))
    };
    let search = crate::http::Search::new(acestream_search, &config);
    let ace_sessions = Arc::new(
        crate::http::AceSessionStore::default().with_direct_ts_startup_timeout(
            std::time::Duration::from_millis(config.ace_ts_startup_timeout_ms),
        ),
    );
    let (guards_tx, guards) = tokio::sync::watch::channel(Arc::new(
        crate::http::guards::HttpGuards::from_config(&config),
    ));
    let properties = crate::props::store::PropertyStore::from_process(
        &config,
        crate::props::store::Targets {
            guards: Some(guards_tx),
            manager: Some(manager.clone()),
            origin_hls: Some(origin_hls.clone()),
            hls_as_ts: Some(hls_as_ts.clone()),
            ace_sessions: Some(ace_sessions.clone()),
            search: Some(search.sources.clone()),
            session: Some(session_policy_tx),
            seeds: Some(seed_registry.clone()),
            store: Some(broadcasts.store.clone()),
            tvbus: tvbus_inbound.clone(),
            broadcasts: Some(broadcasts.registry.clone()),
            resolvers: playback_resolvers,
            descriptor_fallback,
            process: true,
        },
    );
    let state = AppState {
        peer_policy: config.peer_policy.clone(),
        manager,
        networks: networks.clone(),
        resolve_content_ids_in_getstream: true,
        ace_sessions,
        experimental_ace_compat: config.experimental_ace_compat,
        search: Some(search),
        origin_hls: Some(origin_hls),
        hls_as_ts: Some(hls_as_ts),
        broadcasts: Some(broadcasts.clone()),
    };

    let summary = crate::engine_summary::EngineSummary::from_config(&config, networks.clone());
    let cast = Arc::new(crate::cast::CastService::new());
    // Exists without declarations too, so that a reload can add the first one.
    let support = crate::support::SupportService::new(state.manager.clone(), seed_registry.clone());
    *support_owner = Some(support.clone());
    let listeners = units::ListenerUnits::new(
        units::Shared {
            broadcasts: broadcasts.clone(),
            seed_registry: seed_registry.clone(),
            tvbus: tvbus_inbound,
            identity,
            announce_port: announce_port_tx,
            reachability: reachability_tx,
            relay_sources,
            network: summary.network(),
            cast: cast.clone(),
            data_dir: config.data_dir.clone(),
            support: support.clone(),
        },
        &config,
    );
    *listeners_owner = Some(listeners.clone());

    // Inbound seeding (S2): ON by default, matching the Acestream engine's out-of-the-box
    // behavior as a full P2P participant (bind the peer port, accept inbound peers, seed,
    // self-announce). Piece headers are preserved/generated and official-consumer piece
    // acceptance is live-proven (note 33). Opt out with `OUTPACE_ENABLE_INBOUND=0`. With
    // `OUTPACE_ENABLE_PORT_MAPPING` the peer port is also mapped on the home gateway (#20).
    listeners.start_peer(&config).await?;

    // Bind HTTP before starting broadcast-owned network work. RTMP keeps its existing
    // dependency listener/bind behavior; its owned handle is stopped on every exit path.
    let listener = tokio::net::TcpListener::bind(config.bind).await?;
    if let Some(relay) = relay {
        let bound = listeners.start_relay(relay).await?;
        eprintln!(
            "outpace: resolver relay listening on http://{bound}/v1 ({}; put HTTPS in front with a reverse proxy)",
            if config.relay.as_ref().is_some_and(|relay| relay.token_count() > 0) {
                "bearer tokens required"
            } else {
                "loopback, no tokens"
            }
        );
    }
    if let Some(srt) = srt_config {
        if let Some(address) = listeners.start_srt(srt).await? {
            eprintln!("outpace: encrypted SRT ingest listening on {address}");
        }
    }
    let srt_failed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut shutdown = Box::pin(supervised_srt_shutdown(
        shutdown,
        listeners.srt_completion().await,
        srt_failed.clone(),
    ));
    listeners
        .start_rtmp(config.rtmp_bind, !config.support_sources.is_empty())
        .await?;
    eprintln!(
        "outpace: RTMP ingest listening on rtmp://{}/live/<name>",
        config.rtmp_bind
    );
    eprintln!(
        "outpace: listening on http://{} networks={:?}",
        config.bind, networks
    );
    eprintln!(
        "  MPEG-TS: http://{}/streams/ace/cid:<content-id>",
        config.bind
    );
    eprintln!(
        "  HLS:     http://{}/streams/ace/cid:<content-id>.m3u8",
        config.bind
    );
    eprintln!("  Live ids: bare hex or cid: selects a content id; ih: selects a verified infohash");
    eprintln!("  status:  http://{}/streams", config.bind);
    if config.metrics {
        eprintln!("  metrics: http://{}/metrics", config.bind);
    }
    eprintln!("  cast:    http://{}/cast/targets", config.bind);
    if config.bind.ip().is_loopback() {
        eprintln!("outpace: casting is enabled but OUTPACE_BIND is loopback; renderers cannot fetch streams until it is a LAN address");
    }
    let cancel_background = background.cancel.clone();
    let mut background_cancelled = background.cancel.subscribe();
    let draining_broadcasts = broadcasts.clone();
    let draining_manager = state.manager.clone();
    let result: Result<(), Box<dyn std::error::Error>> = async {
        let startup = async {
            // API traffic cannot race these claims.
            listeners.start_sources(source_configs).await?;
            for name in broadcasts.registry.names().await {
                broadcasts.ensure_announcing(&name).await?;
            }
            Ok::<(), BroadcastError>(())
        };
        tokio::select! {
            biased;
            () = &mut shutdown => return Ok(()),
            result = startup => result?,
        }
        // Bind all required listeners and finish fallible broadcast setup before
        // autonomous acquisition. No declarations means no supervisor/coordinator.
        support
            .apply(&config.support_sources)
            .await
            .map_err(|_| std::io::Error::other("support startup failed"))?;
        let draining_support = support.clone();
        let manager = state.manager.clone();
        let networks = state.networks.clone();
        let mut app = crate::http::router_with_gates(state, Some(support), Some(cast), true);
        if config.enable_lists {
            app = app.merge(
                crate::http::lists::router(config.data_dir.join("lists.json"), config.enable_tvbus)
                    .await?,
            );
        }
        app = crate::engine_summary::mount_with_properties(
            app,
            summary,
            manager.clone(),
            Some(properties.clone()),
        );
        app = crate::http::events::mount(app, manager.clone());
        // Weak, like the drain below: only the serving future keeps the listeners running.
        let reloadable = Arc::downgrade(&listeners);
        properties.attach_units(reloadable.clone());
        let reloads = hangup::Reloads::new(Arc::downgrade(&properties), hangup);
        app = crate::props::api::mount_store(app, properties);
        // The Host guard, media CORS, the route gates and the metrics switch, read live from
        // the properties store.
        let app = crate::http::guards::GuardedApp::new(
            app,
            |app| crate::metrics::instrument(app, manager, &networks),
            guards,
        );
        if let Some(ready) = ready {
            ready();
        }
        let _serving = listeners.start_http(listener, app).await;
        // A task of its own: cancelling the outer serving future drops the runtime tasks owner,
        // which must wake it to release its state too.
        let drained = tokio::spawn(async move {
            tokio::select! {
                () = shutdown => {}
                () = reloads.run() => {}
                () = async {
                    while !*background_cancelled.borrow_and_update() {
                        if background_cancelled.changed().await.is_err() {
                            break;
                        }
                    }
                } => {}
            }
            // Close/cancel before HTTP graceful drain can wait on a live request body.
            draining_broadcasts.close_admissions();
            if let Some(listeners) = reloadable.upgrade() {
                listeners.begin_stop().await;
            }
            cancel_background.send_replace(true);
            if !draining_support.shutdown().await {
                crate::alog!("[support] shutdown cleanup failed");
            }
            // Continuous stream responses end only when their source sender closes, so
            // stop the manager before HTTP drain waits on those bodies. Otherwise any
            // connected viewer holds shutdown open. Support is already stopped above.
            if !draining_manager.shutdown().await {
                crate::alog!("[runtime] stream manager cleanup failed");
            }
            if let Err(error) = draining_broadcasts.shutdown().await {
                crate::alog!("[broadcast] shutdown: {}", error.code());
            }
        });
        let _ = drained.await;
        listeners.drain_http(http_drain_limit).await;
        Ok(())
    }
    .await;
    if srt_failed.load(std::sync::atomic::Ordering::Acquire) {
        return Err(std::io::Error::other("srt_listener_exited_unexpectedly").into());
    }
    result
}

/// Only the listener belongs to the runtime. rtmp-rs owns established connections; the
/// registry's producer cancellation/barriers fence their subsequent broadcast callbacks.
struct OwnedRtmpListener {
    cancel: tokio::sync::watch::Sender<bool>,
    task: Option<tokio::task::JoinHandle<()>>,
}
impl OwnedRtmpListener {
    async fn start_checked(
        bind: SocketAddr,
        broadcasts: BroadcastState,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let (sender, ready) = tokio::sync::oneshot::channel();
        let mut listener = Self::start_with_ready(bind, broadcasts, Some(sender));
        if ready.await.is_err() {
            if let Some(task) = listener.task.take() {
                let _ = task.await;
            }
            return Err(Box::new(std::io::Error::other(
                "RTMP listener failed to start",
            )));
        }
        Ok(listener)
    }
    fn start(bind: SocketAddr, broadcasts: BroadcastState) -> Self {
        Self::start_with_ready(bind, broadcasts, None)
    }
    fn start_with_ready(
        bind: SocketAddr,
        broadcasts: BroadcastState,
        ready: Option<tokio::sync::oneshot::Sender<()>>,
    ) -> Self {
        let (cancel, rx) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(async move {
            if crate::rtmp::serve_rtmp_with_ready(bind, broadcasts, rx, ready)
                .await
                .is_err()
            {
                crate::alog!("[rtmp] ingest stopped: listener_failed");
            }
        });
        Self {
            cancel,
            task: Some(task),
        }
    }
    async fn stop(&mut self, deadline: tokio::time::Instant) {
        self.cancel.send_replace(true);
        if let Some(mut task) = self.task.take() {
            if tokio::time::timeout_at(deadline, &mut task).await.is_err() {
                task.abort();
                let _ = task.await;
            }
        }
    }
}
impl Drop for OwnedRtmpListener {
    fn drop(&mut self) {
        self.cancel.send_replace(true);
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

mod hangup;
mod units;

async fn shutdown_signal() {
    interrupted().await;
    crate::alog!("[runtime] shutdown signal received; draining HTTP connections");
}

/// Wait for Ctrl+C, or for SIGTERM.
pub(crate) async fn interrupted() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C signal handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}

pub async fn mint_broadcast(
    runtime: &EngineRuntime,
    name: &str,
) -> Result<Broadcast, BroadcastError> {
    runtime.broadcasts.mint(name).await
}

async fn propagate_mapped_announce_port(
    mapped_rx: tokio::sync::watch::Receiver<Option<net::portmap::MappedEndpoint>>,
    announce_tx: tokio::sync::watch::Sender<Option<u16>>,
    local_port: u16,
) {
    propagate_mapped_announce_port_with(
        mapped_rx,
        announce_tx,
        local_port,
        acestream_swarm::engine_profile::set_listen_port,
    )
    .await
}

async fn propagate_mapped_announce_port_with(
    mut mapped_rx: tokio::sync::watch::Receiver<Option<net::portmap::MappedEndpoint>>,
    announce_tx: tokio::sync::watch::Sender<Option<u16>>,
    local_port: u16,
    on_listen_port: impl Fn(u16),
) {
    let publish = |port: u16| {
        on_listen_port(port);
        announce_tx.send_if_modified(|current| {
            let next = Some(port);
            if *current != next {
                *current = next;
                true
            } else {
                false
            }
        });
    };
    loop {
        let port = mapped_rx
            .borrow_and_update()
            .as_ref()
            .map_or(local_port, |endpoint| endpoint.external_port);
        publish(port);
        if mapped_rx.changed().await.is_err() {
            publish(local_port);
            // Keep the sender alive so existing announce loops continue their normal periodic
            // fallback announces after the mapping task has ended.
            return std::future::pending().await;
        }
    }
}

/// Clears the inbound listener's `accepting` flag when its serve task ends.
struct AcceptingGuard(Arc<std::sync::atomic::AtomicBool>);

impl Drop for AcceptingGuard {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Periodically log the daemon's public-reachability status (issue #22): whether an unsolicited
/// inbound peer has confirmed us reachable, the public IP peers echo via `yourip`, and — when a
/// gateway mapping (#20) is present — a `yourip` vs mapped-external-IP cross-check that warns on
/// a mismatch (the double-NAT / CGNAT signature). `endpoint_rx` is `None` when port mapping is
/// disabled, in which case the cross-check is simply skipped.
async fn reachability_status_loop(
    monitor: Arc<acestream_swarm::reachability::ReachabilityMonitor>,
    endpoint_rx: Option<tokio::sync::watch::Receiver<Option<net::portmap::MappedEndpoint>>>,
    listener_port: u16,
) {
    use acestream_swarm::reachability::CrossCheck;
    let started = tokio::time::Instant::now();
    let mut ticker = tokio::time::interval(REACHABILITY_STATUS_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticker.tick().await;
        let mapped = endpoint_rx.as_ref().and_then(|rx| rx.borrow().clone());
        let mapped_ip = mapped.as_ref().and_then(|e| e.external_ip);
        // The status line's "external" endpoint is the gateway-mapped one (only when the backend
        // reported an external IP); the observed `yourip` is always reported separately.
        let external = mapped
            .as_ref()
            .and_then(|e| e.external_ip.map(|ip| (ip, e.external_port)));
        crate::alog!("[reachability] {}", monitor.status_line(external));
        if monitor.take_troubleshooting_hint(started.elapsed()) {
            let advertised_port = mapped
                .as_ref()
                .map_or(listener_port, |endpoint| endpoint.external_port);
            crate::alog!(
                "[reachability] HINT: after 10 minutes, no inbound peers; check advertised peer TCP port {advertised_port}: router port forwarding may be missing, a host/VPN/WARP firewall may block inbound connections, or UPnP/NAT-PMP may be disabled or unanswered"
            );
        }
        if let CrossCheck::Mismatch { observed, mapped } = monitor.cross_check(mapped_ip) {
            crate::alog!(
                "[reachability] WARNING: observed public IP {observed} (from peer yourip) differs from the mapped external IP {mapped} — likely double-NAT / CGNAT (the gateway mapped a private upstream address); inbound dials to {mapped} may never reach us"
            );
        }
    }
}

fn hex_node_id(identity: &acestream_wire::identity::Identity) -> String {
    hex::encode(identity.node_id())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod tests_options51;
#[cfg(test)]
mod tests_pull206;

#[cfg(test)]
mod inbound_policy_tests;

#[cfg(test)]
#[path = "runtime/support_tests.rs"]
mod support_tests;

#[cfg(all(test, target_os = "linux"))]
#[path = "runtime/support_topology_tests.rs"]
mod support_topology_tests;

#[cfg(test)]
mod tests_srt;

#[cfg(test)]
#[path = "runtime/tests_host_guard.rs"]
mod tests_host_guard;
#[cfg(test)]
#[path = "runtime/tests_shutdown_drain.rs"]
mod tests_shutdown_drain;
#[cfg(test)]
#[path = "runtime/tests_task_ownership.rs"]
mod tests_task_ownership;

#[cfg(test)]
mod listen_port_tests {
    use super::propagate_mapped_announce_port_with;
    use net::portmap::MappedEndpoint;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    #[tokio::test]
    async fn propagate_mapped_port_updates_and_restores_listen_port() {
        const LOCAL: u16 = 8621;
        const EXTERNAL: u16 = 49152;
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_cb = seen.clone();
        let (mapped_tx, mapped_rx) = tokio::sync::watch::channel(None);
        let (announce_tx, mut announce_rx) = tokio::sync::watch::channel(Some(LOCAL));
        let task = tokio::spawn(propagate_mapped_announce_port_with(
            mapped_rx,
            announce_tx,
            LOCAL,
            move |port| seen_cb.lock().unwrap().push(port),
        ));

        tokio::time::timeout(Duration::from_secs(1), async {
            while seen.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // Initial `None -> LOCAL` matches the existing value, so announce_rx is not spuriously marked changed.
        assert!(!announce_rx.has_changed().unwrap());

        mapped_tx
            .send(Some(MappedEndpoint {
                external_ip: None,
                external_port: EXTERNAL,
                lease_duration: Duration::from_secs(3600),
                backend: "test",
            }))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while *announce_rx.borrow_and_update() != Some(EXTERNAL) {
                announce_rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();

        mapped_tx.send(None).unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while *announce_rx.borrow_and_update() != Some(LOCAL) {
                announce_rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();

        mapped_tx
            .send(Some(MappedEndpoint {
                external_ip: None,
                external_port: EXTERNAL + 1,
                lease_duration: Duration::from_secs(3600),
                backend: "test",
            }))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while *announce_rx.borrow_and_update() != Some(EXTERNAL + 1) {
                announce_rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();

        drop(mapped_tx);
        tokio::time::timeout(Duration::from_secs(1), announce_rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*announce_rx.borrow(), Some(LOCAL));
        assert_eq!(
            *seen.lock().unwrap(),
            vec![LOCAL, EXTERNAL, LOCAL, EXTERNAL + 1, LOCAL]
        );
        task.abort();
    }

    #[tokio::test]
    async fn propagate_mapped_port_restores_zero_when_inbound_disabled() {
        const EXTERNAL: u16 = 49200;
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_cb = seen.clone();
        let (mapped_tx, mapped_rx) = tokio::sync::watch::channel(None);
        let (announce_tx, mut announce_rx) = tokio::sync::watch::channel(Some(0));
        let task = tokio::spawn(propagate_mapped_announce_port_with(
            mapped_rx,
            announce_tx,
            0,
            move |port| seen_cb.lock().unwrap().push(port),
        ));

        mapped_tx
            .send(Some(MappedEndpoint {
                external_ip: None,
                external_port: EXTERNAL,
                lease_duration: Duration::from_secs(3600),
                backend: "test",
            }))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while *announce_rx.borrow_and_update() != Some(EXTERNAL) {
                announce_rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();

        drop(mapped_tx);
        tokio::time::timeout(Duration::from_secs(1), announce_rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*announce_rx.borrow(), Some(0));
        assert_eq!(seen.lock().unwrap().last().copied(), Some(0));
        task.abort();
    }
}
