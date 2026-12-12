//! The property store (design section 5.1): the API layer above the startup layers, the
//! revision, the configured and effective configurations, and which changes are pending.
//!
//! Writes (`PATCH /properties`) serialize on one writer lock. Each write builds a candidate:
//! the startup layers plus the changed API layer, reduced to the environment form every
//! parser reads, and runs it through the startup parser and checks
//! ([`crate::runtime::checked_config`]) with an overlay that only the validating thread sees
//! ([`config_env::with_scoped`]). The running engine never reads that overlay: the API layer
//! is not installed, and a property reaches the engine only through the targets this store
//! publishes to.
//!
//! The published properties ([`WIRED`]) are the `http_guards` scope (Host guard, media CORS,
//! the compat, search, cast and metrics route gates, `compat.ts_startup_timeout_ms` and the
//! origin-HLS switches), `engine.max_sessions`, and the `session` scope: the `stream.*` values
//! new sessions, HLS packagers and relay leases copy when they are created
//! ([`crate::session_policy`]). A change to audio conversion runs the FFmpeg preflight as part
//! of validation, so a broken `stream.audio.ffmpeg_path` is refused, never half applied. Every
//! other change is stored and reported as pending until the next start. Before wired changes are published, the
//! configuration the engine would then run (its effective values with those changes) is
//! checked too. If that fails, the wired changes are added one at a time, greedily in
//! [`WIRED`] order, and the ones that cannot run yet are held as pending with `blocked_by`
//! naming the pending properties they need ([`blockers`]); the others still apply.
//!
//! Reads never wait for the writer: they clone the `Arc` of the last committed state.

use super::api::{apply_fields, Snapshot};
use super::layers::{raw_value, Layers, Setting, Source};
use super::{DefaultValue, Prop, PROPS};
use crate::config::Config;
use crate::hls_audio::PreparedNormalizer;
use crate::http::guards::HttpGuards;
use crate::session_policy::SessionPolicy;
use ace_swarm::config_env::{self, Overlay};
use serde_json::{json, Map, Value as JsonValue};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::watch;

/// How the store reads the process environment; tests pass a fixed map.
pub type Env = Arc<dyn Fn(&str) -> Option<OsString> + Send + Sync>;

/// The properties a write applies to the running engine in this build. Each is `live` in the
/// registry; [`apply_wired`] copies exactly these fields.
pub static WIRED: &[&Prop] = &[
    &super::ENGINE_MAX_SESSIONS,
    &super::HTTP_ALLOWED_HOSTS,
    &super::HTTP_HOST_CHECK,
    &super::HTTP_MEDIA_CORS_ORIGINS,
    &super::COMPAT_ENABLED,
    &super::COMPAT_TS_STARTUP_TIMEOUT_MS,
    &super::COMPAT_SEARCH_ENABLED,
    &super::STREAM_ORIGIN_HLS_MANAGED,
    &super::STREAM_ORIGIN_HLS_AS_TS,
    &super::CAST_ENABLED,
    &super::DIAGNOSTICS_METRICS_ENABLED,
    // The session scope: read when a session, packager or relay lease is created.
    &super::STREAM_SESSION_BUFFER,
    &super::STREAM_PREFETCH_PIECES,
    &super::STREAM_PREBUFFER_DURATION_MS,
    &super::STREAM_PREBUFFER_MAX_BYTES,
    &super::STREAM_PREBUFFER_TIMEOUT_MS,
    &super::STREAM_RECOVERY_REQUEST_TIMEOUT_MS,
    &super::STREAM_RECOVERY_STALE_UPSTREAM_TIMEOUT_MS,
    &super::STREAM_RECOVERY_REQUEST_CHECK_INTERVAL_MS,
    &super::STREAM_RECOVERY_MAX_ACTIVE_UPSTREAMS,
    &super::STREAM_RECOVERY_MAX_PARALLEL_CONNECT,
    &super::STREAM_RECOVERY_MAX_PIECE_ADVANCE,
    &super::STREAM_RECOVERY_MAX_REASM_PIECES_AHEAD,
    &super::STREAM_HLS_SEGMENT_PACKETS,
    &super::STREAM_HLS_WINDOW_SEGMENTS,
    &super::STREAM_HLS_SEGMENT_DURATION_MS,
    &super::STREAM_HLS_STARTUP_SEGMENTS,
    &super::STREAM_HLS_STARTUP_TIMEOUT_MS,
    &super::STREAM_HLS_HISTORY_MAX_SECONDS,
    &super::STREAM_HLS_HISTORY_MAX_BYTES,
    &super::STREAM_AUDIO_HLS_NORMALIZE,
    &super::STREAM_AUDIO_LIVE_NORMALIZE,
    &super::STREAM_AUDIO_FFMPEG_PATH,
];

fn is_wired(prop: &Prop) -> bool {
    WIRED.iter().any(|wired| wired.path == prop.path)
}

/// How a change to `prop` applies in this build, derived from [`WIRED`]: `"now"` for a
/// property a `PATCH /properties` applies to the running engine, `"restart"` for one whose
/// change stays pending until the next start. The registry's `apply` class is the planned
/// behaviour; this is the current one.
pub fn applies(prop: &Prop) -> &'static str {
    if is_wired(prop) {
        "now"
    } else {
        "restart"
    }
}

/// Copy [`WIRED`] property `prop`'s field from `next` into `effective`. Only a property whose
/// value changes is copied, so a field the running configuration set without any layer (an
/// embedder's [`Config`]) is never reset to what the environment parses to.
fn apply_wired(effective: &mut Config, next: &Config, prop: &Prop) {
    use super::*;
    match prop.path {
        path if path == ENGINE_MAX_SESSIONS.path => effective.max_sessions = next.max_sessions,
        path if path == HTTP_ALLOWED_HOSTS.path => {
            effective.allowed_hosts = next.allowed_hosts.clone()
        }
        path if path == HTTP_HOST_CHECK.path => effective.host_check = next.host_check,
        path if path == HTTP_MEDIA_CORS_ORIGINS.path => {
            effective.media_cors_origins = next.media_cors_origins.clone()
        }
        path if path == COMPAT_ENABLED.path => {
            effective.experimental_ace_compat = next.experimental_ace_compat
        }
        path if path == COMPAT_TS_STARTUP_TIMEOUT_MS.path => {
            effective.ace_ts_startup_timeout_ms = next.ace_ts_startup_timeout_ms
        }
        path if path == COMPAT_SEARCH_ENABLED.path => {
            effective.acestream_services = next.acestream_services.clone()
        }
        path if path == STREAM_ORIGIN_HLS_MANAGED.path => effective.managed_hls = next.managed_hls,
        path if path == STREAM_ORIGIN_HLS_AS_TS.path => effective.hls_as_ts = next.hls_as_ts,
        path if path == CAST_ENABLED.path => effective.enable_cast = next.enable_cast,
        path if path == DIAGNOSTICS_METRICS_ENABLED.path => effective.metrics = next.metrics,
        path if path == STREAM_SESSION_BUFFER.path => {
            effective.session_buffer = next.session_buffer
        }
        path if path == STREAM_PREFETCH_PIECES.path => {
            effective.prefetch_pieces = next.prefetch_pieces
        }
        path if path == STREAM_PREBUFFER_DURATION_MS.path => {
            effective.startup_buffer.target_ms = next.startup_buffer.target_ms
        }
        path if path == STREAM_PREBUFFER_MAX_BYTES.path => {
            effective.startup_buffer.max_bytes = next.startup_buffer.max_bytes
        }
        path if path == STREAM_PREBUFFER_TIMEOUT_MS.path => {
            effective.startup_buffer.timeout_ms = next.startup_buffer.timeout_ms
        }
        path if path == STREAM_RECOVERY_REQUEST_TIMEOUT_MS.path => {
            effective.live_recovery.request_timeout_ms = next.live_recovery.request_timeout_ms
        }
        path if path == STREAM_RECOVERY_STALE_UPSTREAM_TIMEOUT_MS.path => {
            effective.live_recovery.stale_upstream_timeout_ms =
                next.live_recovery.stale_upstream_timeout_ms
        }
        path if path == STREAM_RECOVERY_REQUEST_CHECK_INTERVAL_MS.path => {
            effective.live_recovery.request_check_interval_ms =
                next.live_recovery.request_check_interval_ms
        }
        path if path == STREAM_RECOVERY_MAX_ACTIVE_UPSTREAMS.path => {
            effective.live_recovery.max_active_upstreams = next.live_recovery.max_active_upstreams
        }
        path if path == STREAM_RECOVERY_MAX_PARALLEL_CONNECT.path => {
            effective.live_recovery.max_parallel_connect = next.live_recovery.max_parallel_connect
        }
        path if path == STREAM_RECOVERY_MAX_PIECE_ADVANCE.path => {
            effective.live_recovery.max_piece_advance = next.live_recovery.max_piece_advance
        }
        path if path == STREAM_RECOVERY_MAX_REASM_PIECES_AHEAD.path => {
            effective.live_recovery.max_reasm_pieces_ahead =
                next.live_recovery.max_reasm_pieces_ahead
        }
        path if path == STREAM_HLS_SEGMENT_PACKETS.path => {
            effective.hls.segment_packets = next.hls.segment_packets
        }
        path if path == STREAM_HLS_WINDOW_SEGMENTS.path => {
            effective.hls.window_segments = next.hls.window_segments
        }
        path if path == STREAM_HLS_SEGMENT_DURATION_MS.path => {
            effective.hls.segment_duration_ms = next.hls.segment_duration_ms
        }
        path if path == STREAM_HLS_STARTUP_SEGMENTS.path => {
            effective.hls.startup_segments = next.hls.startup_segments
        }
        path if path == STREAM_HLS_STARTUP_TIMEOUT_MS.path => {
            effective.hls.startup_timeout_ms = next.hls.startup_timeout_ms
        }
        path if path == STREAM_HLS_HISTORY_MAX_SECONDS.path => {
            effective.hls_history.max_seconds = next.hls_history.max_seconds
        }
        path if path == STREAM_HLS_HISTORY_MAX_BYTES.path => {
            effective.hls_history.max_bytes = next.hls_history.max_bytes
        }
        path if path == STREAM_AUDIO_HLS_NORMALIZE.path => {
            effective.hls_audio.normalize = next.hls_audio.normalize
        }
        path if path == STREAM_AUDIO_LIVE_NORMALIZE.path => {
            effective.live_audio_normalize = next.live_audio_normalize
        }
        path if path == STREAM_AUDIO_FFMPEG_PATH.path => {
            effective.hls_audio.ffmpeg_path = next.hls_audio.ffmpeg_path.clone()
        }
        path => unreachable!("{path} is not wired"),
    }
}

/// What the store publishes wired changes to. A missing target is skipped (tests).
#[derive(Default)]
pub struct Targets {
    pub guards: Option<watch::Sender<Arc<HttpGuards>>>,
    pub manager: Option<Arc<crate::manager::StreamManager>>,
    pub origin_hls: Option<Arc<crate::origin_hls::OriginHls>>,
    pub hls_as_ts: Option<Arc<crate::hls_as_ts::HlsAsTs>>,
    pub ace_sessions: Option<Arc<crate::http::AceSessionStore>>,
    /// The `session` scope the provider, the manager and the origin relay read.
    pub session: Option<watch::Sender<Arc<SessionPolicy>>>,
}

/// A change to the prepared FFmpeg that [`Targets::publish`] installs: `None` keeps the one
/// the published session policy holds, `Some` replaces it (`Some(None)` when conversion is off).
type NormalizerChange = Option<Option<PreparedNormalizer>>;

impl Targets {
    /// Make the running engine use `config`'s wired values.
    fn publish(&self, config: &Config, normalizer: NormalizerChange) {
        if let Some(session) = &self.session {
            let normalizer = normalizer.unwrap_or_else(|| session.borrow().normalizer().cloned());
            session.send_replace(Arc::new(SessionPolicy::from_config(config, normalizer)));
        }
        if let Some(guards) = &self.guards {
            guards.send_replace(Arc::new(HttpGuards::from_config(config)));
        }
        if let Some(manager) = &self.manager {
            manager.set_max_sessions(config.max_sessions);
        }
        if let Some(relay) = &self.origin_hls {
            relay.set_accepting(config.managed_hls);
        }
        if let Some(service) = &self.hls_as_ts {
            service.set_accepting(config.hls_as_ts);
        }
        if let Some(sessions) = &self.ace_sessions {
            sessions.set_direct_ts_startup_timeout(Duration::from_millis(
                config.ace_ts_startup_timeout_ms,
            ));
        }
    }
}

/// One validated `PATCH /properties` request.
#[derive(Debug, Default)]
pub struct PatchRequest {
    pub set: Vec<(&'static Prop, Setting)>,
    pub unset: Vec<&'static Prop>,
    pub if_revision: Option<u64>,
    pub dry_run: bool,
}

/// What a write did, or would do with `dry_run`.
#[derive(Debug)]
pub struct PatchOutcome {
    pub revision: u64,
    pub applied: Vec<JsonValue>,
    pub pending: Vec<JsonValue>,
    pub unchanged: Vec<&'static str>,
    pub dry_run: bool,
}

impl PatchOutcome {
    pub fn to_json(&self) -> JsonValue {
        let mut body = json!({
            "revision": self.revision,
            "applied": self.applied,
            "pending": self.pending,
            "unchanged": self.unchanged,
        });
        if self.dry_run {
            body["dry_run"] = true.into();
        }
        body
    }
}

/// Why a write was refused.
#[derive(Debug)]
pub enum PatchError {
    /// `if_revision` is not the current revision, which is given.
    RevisionConflict(u64),
    /// The candidate configuration is invalid: `{"path", "code", "message"}` entries.
    Validation(Vec<JsonValue>),
    /// Validation could not run (its task panicked).
    Internal,
}

pub struct PropertyStore {
    /// Serializes writes and saves.
    writer: Arc<tokio::sync::Mutex<save::WriterState>>,
    state: RwLock<Arc<State>>,
    env: Env,
    targets: Targets,
    file_io: save::FileIo,
}

/// One committed revision.
struct State {
    revision: u64,
    /// The startup layers plus the API layer.
    layers: Arc<Layers>,
    /// Every property's configured value in environment form, in [`PROPS`] order.
    configured_raw: Vec<Option<OsString>>,
    /// The values the running engine uses, in the same form and order.
    effective_raw: Vec<Option<OsString>>,
    configured: Arc<Config>,
    effective: Arc<Config>,
    snapshot: Arc<Snapshot>,
    /// Each held wired property and the pending properties it waits for ([`blockers`]).
    blocked: BTreeMap<&'static str, Vec<&'static str>>,
    /// The API-layer value each property was last saved with ([`save`]). Cleared by any
    /// write to the property, so a secret reads `saved` only for a value this process saved.
    saved: BTreeMap<&'static str, Option<OsString>>,
}

/// One consistent view of a committed revision.
pub struct Current {
    pub revision: u64,
    pub effective: Arc<Config>,
    pub snapshot: Arc<Snapshot>,
}

impl State {
    fn pending(&self, index: usize) -> bool {
        let prop = PROPS[index];
        // A derived default (`store.cache.dir` under a changed `engine.data_dir`) can differ
        // in the resolved configurations while no layer sets it. Only those are compared
        // resolved: a field an embedder set in the running `Config` without any layer is not
        // a pending change. A secret set through the API is pending whatever its value, so the
        // pending lists never tell whether a guess matched the running secret.
        self.configured_raw[index] != self.effective_raw[index]
            || (matches!(prop.default, DefaultValue::Derived(_))
                && self.configured_raw[index].is_none()
                && (prop.get)(&self.configured) != (prop.get)(&self.effective))
            || (prop.flags.secret() && !is_wired(prop) && self.layers.api.contains_key(prop.path))
    }

    /// What held wired property `prop` waits for: empty when it is not held.
    fn blocked_by(&self, prop: &Prop) -> &[&'static str] {
        self.blocked.get(prop.path).map_or(&[], Vec::as_slice)
    }

    /// The `pending` entry of property `index` for `GET /properties`, `None` when it is not.
    fn pending_entry(&self, index: usize) -> Option<JsonValue> {
        if !self.pending(index) {
            return None;
        }
        let prop = PROPS[index];
        let mut entry = pending_fields(prop, self.blocked_by(prop));
        if prop.flags.secret() {
            entry.insert("effective".into(), JsonValue::Null);
            entry.insert(
                "effective_set".into(),
                self.effective_raw[index]
                    .as_ref()
                    .is_some_and(|raw| !raw.is_empty())
                    .into(),
            );
        } else {
            entry.insert(
                "effective".into(),
                super::api::running_json(prop, self.effective_raw[index].clone(), &self.effective),
            );
        }
        Some(JsonValue::Object(entry))
    }

    fn build_snapshot(&mut self, env: &Env) {
        let pending: BTreeMap<&'static str, JsonValue> = (0..PROPS.len())
            .filter_map(|index| {
                self.pending_entry(index)
                    .map(|entry| (PROPS[index].path, entry))
            })
            .collect();
        self.snapshot = Arc::new(Snapshot::build_state(
            &self.layers,
            &self.configured,
            &self.effective,
            &|name| env(name),
            self.revision,
            pending,
            &self.saved,
        ));
    }
}

/// `needs`, the registry's apply class (with `unit` for a reload property, as in design
/// section 4.3) and, when held, `blocked_by`. Nothing applies a pending change before the next
/// start in this build: there is no reload yet.
fn pending_fields(prop: &Prop, blocked_by: &[&'static str]) -> Map<String, JsonValue> {
    let mut entry = Map::new();
    entry.insert("needs".into(), "restart".into());
    apply_fields(prop, &mut entry, "unit");
    if !blocked_by.is_empty() {
        entry.insert("blocked_by".into(), json!(blocked_by));
    }
    entry
}

impl PropertyStore {
    /// A store over `layers` (whose API layer should be empty), the running `config`, the
    /// environment `env` and the publish `targets`.
    pub fn new(layers: Layers, config: Config, env: Env, targets: Targets) -> Arc<Self> {
        Self::with_file_io(layers, config, env, targets, save::FileIo::default())
    }

    /// [`Self::new`] with the filesystem steps of a save replaced (tests inject failures).
    pub(crate) fn with_file_io(
        layers: Layers,
        config: Config,
        env: Env,
        targets: Targets,
        file_io: save::FileIo,
    ) -> Arc<Self> {
        let raw = raws(&layers, &env);
        let config = Arc::new(config);
        let mut state = State {
            revision: 0,
            layers: Arc::new(layers),
            configured_raw: raw.clone(),
            effective_raw: raw,
            configured: config.clone(),
            effective: config,
            snapshot: Arc::new(Snapshot::empty()),
            blocked: BTreeMap::new(),
            saved: BTreeMap::new(),
        };
        state.build_snapshot(&env);
        Arc::new(Self {
            writer: Arc::default(),
            state: RwLock::new(Arc::new(state)),
            env,
            targets,
            file_io,
        })
    }

    /// [`Self::new`] over the installed startup layers and the process environment.
    pub fn from_process(config: &Config, targets: Targets) -> Arc<Self> {
        let layers = super::layers::installed()
            .map(|layers| (*layers).clone())
            .unwrap_or_default();
        Self::new(
            layers,
            config.clone(),
            Arc::new(|name| std::env::var_os(name)),
            targets,
        )
    }

    fn state(&self) -> Arc<State> {
        self.state
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }

    pub fn revision(&self) -> u64 {
        self.state().revision
    }

    /// The revision, effective configuration and snapshot of one committed state.
    pub fn current(&self) -> Current {
        let state = self.state();
        Current {
            revision: state.revision,
            effective: state.effective.clone(),
            snapshot: state.snapshot.clone(),
        }
    }

    /// What `GET /properties` reports.
    pub fn snapshot(&self) -> Arc<Snapshot> {
        self.state().snapshot.clone()
    }

    /// The configuration the running engine uses.
    pub fn effective(&self) -> Arc<Config> {
        self.state().effective.clone()
    }

    /// Apply `request` to the API layer: validate the whole candidate, then commit all of it
    /// or nothing. With `dry_run`, report without committing.
    pub async fn patch(&self, request: PatchRequest) -> Result<PatchOutcome, PatchError> {
        let _writer = self.writer.lock().await;
        let current = self.state();
        if let Some(expected) = request.if_revision {
            if expected != current.revision {
                return Err(PatchError::RevisionConflict(current.revision));
            }
        }
        let mut layers = (*current.layers).clone();
        let mut changed: Vec<&'static Prop> = Vec::new();
        let mut unchanged: Vec<&'static str> = Vec::new();
        let mut supplied: Vec<OsString> = Vec::new();
        for (prop, setting) in request.set {
            let index = index_of(prop);
            supplied.extend(setting.raw.clone());
            // A secret is never reported unchanged: that would confirm a guessed value.
            if !prop.flags.secret() && setting.raw == current.configured_raw[index] {
                unchanged.push(prop.path);
                continue;
            }
            layers.api.insert(prop.path, setting);
            changed.push(prop);
        }
        for prop in request.unset {
            if layers.api.remove(prop.path).is_some() {
                changed.push(prop);
            } else {
                unchanged.push(prop.path);
            }
        }
        if changed.is_empty() {
            return Ok(PatchOutcome {
                revision: current.revision,
                applied: Vec::new(),
                pending: Vec::new(),
                unchanged,
                dry_run: request.dry_run,
            });
        }

        let env = self.env.clone();
        let base = current.clone();
        let evaluated =
            tokio::task::spawn_blocking(move || evaluate(layers, &base, &env, &supplied))
                .await
                .map_err(|_| PatchError::Internal)?;
        let mut next = match evaluated {
            Ok(next) => next,
            Err(error) => {
                log_probes("refused write", &changed);
                return Err(error);
            }
        };
        let normalizer = match preflight_audio(&current, &next).await {
            Ok(normalizer) => normalizer,
            Err(error) => {
                log_probes("refused write", &changed);
                return Err(error);
            }
        };

        let mut applied = Vec::new();
        let mut pending = Vec::new();
        for prop in &changed {
            let index = index_of(prop);
            let mut entry = Map::new();
            entry.insert("path".into(), prop.path.into());
            if next.pending(index) {
                entry.extend(pending_fields(prop, next.blocked_by(prop)));
                pending.push(JsonValue::Object(entry));
            } else {
                apply_fields(prop, &mut entry, "unit");
                applied.push(JsonValue::Object(entry));
            }
        }
        if request.dry_run {
            log_probes("dry run", &changed);
            return Ok(PatchOutcome {
                revision: current.revision,
                applied,
                pending,
                unchanged,
                dry_run: true,
            });
        }

        next.revision = current.revision + 1;
        for prop in &changed {
            next.saved.remove(prop.path);
        }
        next.build_snapshot(&self.env);
        let publish = !Arc::ptr_eq(&next.effective, &current.effective);
        let effective = next.effective.clone();
        let revision = next.revision;
        let blocked = next.blocked.clone();
        {
            // Publish under the state lock: a reader that sees this revision also sees the
            // engine running it (an admission after `GET /properties` uses the new cap).
            let mut state = self
                .state
                .write()
                .unwrap_or_else(|poison| poison.into_inner());
            *state = Arc::new(next);
            if publish {
                self.targets.publish(&effective, normalizer);
            }
        }
        log_commit(revision, &changed, &pending, &blocked);
        Ok(PatchOutcome {
            revision,
            applied,
            pending,
            unchanged,
            dry_run: false,
        })
    }
}

/// Run the FFmpeg preflight (bounded by its own timeout) for the audio conversion `next` would
/// run, when it is on and differs from the running one, and for the configured one when this
/// write changes it and it differs again: a broken executable is a validation error, never a
/// half-applied change. The result is the prepared FFmpeg to publish with `next`.
async fn preflight_audio(current: &State, next: &State) -> Result<NormalizerChange, PatchError> {
    let running = current.effective.normalization_config();
    let applied = next.effective.normalization_config();
    let configured = next.configured.normalization_config();
    let mut change = None;
    if applied != running {
        change = Some(preflight(&applied).await?);
    }
    if configured.normalize
        && configured != applied
        && configured != running
        && configured_audio_changes(current, next)
    {
        preflight(&configured).await?;
    }
    Ok(change)
}

/// Whether `next` configures another audio conversion than `current` does. An embedder's
/// running [`Config`] can keep the two apart from the effective one for good, and a write to
/// another property must not run the configured FFmpeg again. The raw values are compared too:
/// before the first write, `current.configured` is the running `Config`, not what the layers say.
fn configured_audio_changes(current: &State, next: &State) -> bool {
    [
        &super::STREAM_AUDIO_HLS_NORMALIZE,
        &super::STREAM_AUDIO_LIVE_NORMALIZE,
        &super::STREAM_AUDIO_FFMPEG_PATH,
    ]
    .into_iter()
    .map(index_of)
    .any(|index| current.configured_raw[index] != next.configured_raw[index])
        && current.configured.normalization_config() != next.configured.normalization_config()
}

async fn preflight(
    audio: &crate::config::HlsAudioConfig,
) -> Result<Option<PreparedNormalizer>, PatchError> {
    crate::hls_audio::preflight(audio).await.map_err(|error| {
        PatchError::Validation(vec![json!({
            "path": super::STREAM_AUDIO_FFMPEG_PATH.path,
            "code": "invalid_value",
            "message": error.to_string(),
        })])
    })
}

/// Log the local-access properties a write that commits nothing still validated. Validation
/// checks the paths they name on this host (that a file exists, a directory is writable), so a
/// dry run or a refused write can tell a caller about local files: it is audited like a
/// committed one. Property paths only, never values.
fn log_probes(what: &str, changed: &[&'static Prop]) {
    let paths: Vec<&str> = changed
        .iter()
        .filter(|prop| prop.flags.local_access())
        .map(|prop| prop.path)
        .collect();
    if !paths.is_empty() {
        crate::alog!(
            "[props] {what} from api checked local-access {}",
            paths.join(", ")
        );
    }
}

fn log_commit(
    revision: u64,
    changed: &[&'static Prop],
    pending: &[JsonValue],
    blocked: &BTreeMap<&'static str, Vec<&'static str>>,
) {
    let paths: Vec<&str> = changed.iter().map(|prop| prop.path).collect();
    crate::alog!(
        "[props] revision {revision}: changed {} from api; {} pending until restart",
        paths.join(", "),
        pending.len()
    );
    for prop in changed.iter().filter(|prop| prop.flags.local_access()) {
        crate::alog!("[props] set {} from api (local-access)", prop.path);
    }
    for (held, blocked_by) in blocked {
        crate::alog!(
            "[props] live change to {held} held until restart: it needs {}",
            blocked_by.join(", ")
        );
    }
}

fn index_of(prop: &Prop) -> usize {
    PROPS
        .iter()
        .position(|candidate| candidate.path == prop.path)
        .expect("a registry property")
}

/// Every property's value under `layers` and `env`, in environment form and [`PROPS`] order.
fn raws(layers: &Layers, env: &Env) -> Vec<Option<OsString>> {
    let overlay = layers.overlay_with(&|name| env(name).is_some());
    PROPS
        .iter()
        .map(|prop| raw_value(&overlay, prop, &|name| env(name)))
        .collect()
}

/// An overlay that answers every registered variable from `raw`, so the parser sees exactly
/// these values whatever the process environment holds. A deprecated alias reads as unset:
/// its value is already folded into the property's own.
fn exact_overlay(raw: &[Option<OsString>]) -> Overlay {
    let mut overlay = Overlay::default();
    for (prop, value) in PROPS.iter().zip(raw) {
        overlay.above.insert(prop.env.to_owned(), value.clone());
        for alias in prop.aliases {
            overlay.above.insert((*alias).to_owned(), None);
        }
    }
    overlay
}

/// The configuration `raw` describes, through the startup parser and checks.
fn check(raw: &[Option<OsString>]) -> Result<Config, Box<dyn std::error::Error>> {
    config_env::with_scoped(Arc::new(exact_overlay(raw)), crate::runtime::checked_config)
}

/// Build the state `layers` would commit: validate the configured candidate, then decide
/// which wired changes can run with the effective values of everything else. All of them are
/// tried together first; only if that fails is each tried on its own, so one change that
/// must wait for a restart never holds back the others.
fn evaluate(
    layers: Layers,
    current: &State,
    env: &Env,
    supplied: &[OsString],
) -> Result<State, PatchError> {
    let configured_raw = raws(&layers, env);
    let scrub = scrub_values(&layers, env, current, &configured_raw, supplied);
    let configured = check(&configured_raw)
        .map_err(|error| PatchError::Validation(vec![error_json(&*error, &scrub)]))?;
    let mut next_raw = current.effective_raw.clone();
    for (index, prop) in PROPS.iter().enumerate() {
        if is_wired(prop) {
            next_raw[index] = configured_raw[index].clone();
        }
    }
    let applied = if next_raw == current.effective_raw {
        None
    } else {
        runnable(next_raw, current).or_else(|| apply_each(&configured_raw, current))
    };
    let (effective_raw, effective) = match applied {
        Some((raw, effective)) => (raw, Arc::new(effective)),
        None => (current.effective_raw.clone(), current.effective.clone()),
    };
    let blocked = blockers(&configured_raw, &effective_raw);
    Ok(State {
        revision: current.revision,
        layers: Arc::new(layers),
        configured_raw,
        effective_raw,
        configured: Arc::new(configured),
        effective,
        snapshot: current.snapshot.clone(),
        blocked,
        saved: current.saved.clone(),
    })
}

/// Every value of a secret that a validation message must never repeat: the values this
/// request supplied, and each secret's value in every layer (image, file, environment, `--set`
/// and API), configured and effective, before and after this write.
fn scrub_values(
    layers: &Layers,
    env: &Env,
    current: &State,
    configured_raw: &[Option<OsString>],
    supplied: &[OsString],
) -> Vec<OsString> {
    let mut scrub = supplied.to_vec();
    for (index, prop) in PROPS.iter().enumerate() {
        if !prop.flags.secret() {
            continue;
        }
        let from_layers = [&*current.layers, layers].into_iter().flat_map(|layers| {
            [Source::Image, Source::File, Source::Cli, Source::Api]
                .into_iter()
                .filter_map(move |source| layers.value(prop, source))
                .filter_map(|setting| setting.raw.clone())
        });
        let from_env = std::iter::once(prop.env)
            .chain(prop.aliases.iter().copied())
            .filter_map(|name| env(name));
        let resolved = [
            &current.configured_raw[index],
            &current.effective_raw[index],
            &configured_raw[index],
        ]
        .into_iter()
        .filter_map(Clone::clone);
        scrub.extend(from_layers.chain(from_env).chain(resolved));
    }
    scrub.retain(|value| !value.is_empty());
    scrub.sort();
    scrub.dedup();
    scrub
}

/// Most validations [`blockers`] runs for one write; past it, a held change lists every other
/// pending property.
const MAX_BLOCKER_TRIALS: usize = 64;

/// What each held wired property waits for. A wired property is held when its configured
/// value differs from the effective one. Its blockers are the other pending properties (held
/// wired ones included) that, applied with it alone onto the effective values, give a
/// configuration the startup checks accept. When no single one does (the change needs several
/// at once), or the trial budget runs out, every other pending property is listed, so the field
/// is never empty and never omits a dependency.
fn blockers(
    configured_raw: &[Option<OsString>],
    effective_raw: &[Option<OsString>],
) -> BTreeMap<&'static str, Vec<&'static str>> {
    let differs = |index: usize| configured_raw[index] != effective_raw[index];
    let held: Vec<usize> = WIRED
        .iter()
        .map(|prop| index_of(prop))
        .filter(|&index| differs(index))
        .collect();
    let pending: Vec<usize> = (0..PROPS.len()).filter(|&index| differs(index)).collect();
    let mut budget = MAX_BLOCKER_TRIALS;
    held.iter()
        .map(|&held| {
            let others: Vec<usize> = pending.iter().copied().filter(|&i| i != held).collect();
            let mut needed = Vec::new();
            if others.len() <= budget {
                budget -= others.len();
                for &other in &others {
                    let mut trial = effective_raw.to_vec();
                    trial[held] = configured_raw[held].clone();
                    trial[other] = configured_raw[other].clone();
                    if check(&trial).is_ok() {
                        needed.push(other);
                    }
                }
            }
            if needed.is_empty() {
                needed = others;
            }
            (
                PROPS[held].path,
                needed.into_iter().map(|index| PROPS[index].path).collect(),
            )
        })
        .collect()
}

/// Add the wired changes to the effective values one at a time, in [`WIRED`] order, keeping
/// each one the configuration still accepts. `None` when none can run yet. Greedy: a change
/// accepted early is kept even when it makes a later one fail that would have run without it;
/// that later one is then held until restart.
fn apply_each(
    configured_raw: &[Option<OsString>],
    current: &State,
) -> Option<(Vec<Option<OsString>>, Config)> {
    let mut accepted: Option<(Vec<Option<OsString>>, Config)> = None;
    for prop in WIRED {
        let index = index_of(prop);
        let raw = accepted
            .as_ref()
            .map_or(&current.effective_raw, |(raw, _)| raw);
        if raw[index] == configured_raw[index] {
            continue;
        }
        let mut trial = raw.clone();
        trial[index] = configured_raw[index].clone();
        if let Some(next) = runnable(trial, current) {
            accepted = Some(next);
        }
    }
    accepted
}

/// The configuration the engine would run with the wired values of `raw`: the running
/// configuration with each wired field `raw` changes copied in. `None` unless `raw` passes the
/// startup checks and the result passes the checks startup runs on a whole [`Config`]
/// ([`crate::runtime::validate_live_fields`]). The second matters when the running `Config`
/// differs from what the environment parses to, as an embedder's private-mode one does.
fn runnable(
    raw: Vec<Option<OsString>>,
    current: &State,
) -> Option<(Vec<Option<OsString>>, Config)> {
    let next = check(&raw).ok()?;
    let mut effective = (*current.effective).clone();
    for (index, prop) in PROPS.iter().enumerate() {
        if is_wired(prop) && raw[index] != current.effective_raw[index] {
            apply_wired(&mut effective, &next, prop);
        }
    }
    crate::runtime::validate_live_fields(&effective).ok()?;
    Some((raw, effective))
}

/// A startup error as a `validation_failed` entry: the properties it names, and its message
/// with property paths, unless the message could repeat a value the request supplied.
fn error_json(error: &dyn std::error::Error, supplied: &[OsString]) -> JsonValue {
    let message = strip_assignments(&error.to_string());
    let mut paths: Vec<&'static str> = Vec::new();
    let mut rest = message.as_str();
    while let Some(at) = rest.find("OUTPACE_") {
        let from = &rest[at..];
        let len = from
            .bytes()
            .position(|byte| !(byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'))
            .unwrap_or(from.len());
        if let Some(prop) = super::by_env(&from[..len]) {
            if !paths.contains(&prop.path) {
                paths.push(prop.path);
            }
        }
        rest = &from[len..];
    }
    let annotated = super::annotate_message(&message).unwrap_or(message);
    let echoes = supplied.iter().any(|raw| {
        let raw = raw.to_string_lossy();
        raw.len() >= 3 && annotated.contains(raw.as_ref())
    });
    let mut entry = Map::new();
    if let Some(path) = paths.first() {
        entry.insert("path".into(), (*path).into());
    }
    if paths.len() > 1 {
        entry.insert("paths".into(), json!(paths));
    }
    entry.insert("code".into(), "invalid_value".into());
    entry.insert(
        "message".into(),
        if echoes {
            "invalid value".to_owned()
        } else {
            annotated
        }
        .into(),
    );
    JsonValue::Object(entry)
}

/// Drop the value of every `OUTPACE_NAME=value` in a startup message, keeping the name.
fn strip_assignments(message: &str) -> String {
    let mut out = String::with_capacity(message.len());
    let mut rest = message;
    while let Some(at) = rest.find("OUTPACE_") {
        let (before, from) = rest.split_at(at);
        out.push_str(before);
        let len = from
            .bytes()
            .position(|byte| !(byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'))
            .unwrap_or(from.len());
        out.push_str(&from[..len]);
        rest = &from[len..];
        if let Some(value) = rest.strip_prefix('=') {
            let end = value
                .find(|c: char| c.is_whitespace() || matches!(c, ',' | ';' | ')'))
                .unwrap_or(value.len());
            rest = &value[end..];
        }
    }
    out.push_str(rest);
    out
}

pub mod save;

#[cfg(test)]
mod tests;
