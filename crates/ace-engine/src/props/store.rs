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
//! In this step the published properties are the `http_guards` scope (Host guard, media CORS,
//! the compat, search, cast and metrics route gates, `compat.ts_startup_timeout_ms` and the
//! origin-HLS switches) and `engine.max_sessions` ([`WIRED`]). Every other change is stored
//! and reported as pending until the next start. Before wired changes are published, the
//! configuration the engine would then run (its effective values with those changes) is
//! checked too. If that fails, each wired change is tried on its own, in [`WIRED`] order, and
//! the ones that cannot run yet are held as pending with `blocked_by` naming the pending
//! properties they need; the others still apply.
//!
//! Reads never wait for the writer: they clone the `Arc` of the last committed state.

use super::api::{apply_fields, Snapshot};
use super::layers::{raw_value, Layers, Setting};
use super::{Prop, PROPS};
use crate::config::Config;
use crate::http::guards::HttpGuards;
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
];

fn is_wired(prop: &Prop) -> bool {
    WIRED.iter().any(|wired| wired.path == prop.path)
}

/// Copy every [`WIRED`] property's field from `next` into `effective`.
fn apply_wired(effective: &mut Config, next: &Config) {
    effective.max_sessions = next.max_sessions;
    effective.allowed_hosts = next.allowed_hosts.clone();
    effective.host_check = next.host_check;
    effective.media_cors_origins = next.media_cors_origins.clone();
    effective.experimental_ace_compat = next.experimental_ace_compat;
    effective.ace_ts_startup_timeout_ms = next.ace_ts_startup_timeout_ms;
    effective.acestream_services = next.acestream_services.clone();
    effective.managed_hls = next.managed_hls;
    effective.hls_as_ts = next.hls_as_ts;
    effective.enable_cast = next.enable_cast;
    effective.metrics = next.metrics;
}

/// What the store publishes wired changes to. A missing target is skipped (tests).
#[derive(Default)]
pub struct Targets {
    pub guards: Option<watch::Sender<Arc<HttpGuards>>>,
    pub manager: Option<Arc<crate::manager::StreamManager>>,
    pub origin_hls: Option<Arc<crate::origin_hls::OriginHls>>,
    pub hls_as_ts: Option<Arc<crate::hls_as_ts::HlsAsTs>>,
    pub ace_sessions: Option<Arc<crate::http::AceSessionStore>>,
}

impl Targets {
    /// Make the running engine use `config`'s wired values.
    fn publish(&self, config: &Config) {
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
    writer: tokio::sync::Mutex<()>,
    state: RwLock<Arc<State>>,
    env: Env,
    targets: Targets,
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
}

impl State {
    fn pending(&self, index: usize) -> bool {
        let prop = PROPS[index];
        // A secret set through the API is pending whatever its value, so the pending lists
        // never tell whether a guess matched the running secret.
        self.configured_raw[index] != self.effective_raw[index]
            || (prop.flags.secret() && !is_wired(prop) && self.layers.api.contains_key(prop.path))
    }

    /// Pending properties that are not wired: what a held wired change waits for. A wired
    /// property is pending only while it is held.
    fn blocking_paths(&self) -> Vec<&'static str> {
        (0..PROPS.len())
            .filter(|&index| !is_wired(PROPS[index]) && self.pending(index))
            .map(|index| PROPS[index].path)
            .collect()
    }

    /// The `pending` entry of property `index` for `GET /properties`, `None` when it is not.
    fn pending_entry(&self, index: usize, blocked_by: &[&'static str]) -> Option<JsonValue> {
        if !self.pending(index) {
            return None;
        }
        let prop = PROPS[index];
        let mut entry = pending_fields(prop, blocked_by);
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
                super::api::env_json(prop, self.effective_raw[index].clone()),
            );
        }
        Some(JsonValue::Object(entry))
    }

    fn build_snapshot(&mut self, env: &Env) {
        let blocked_by = self.blocking_paths();
        let pending: BTreeMap<&'static str, JsonValue> = (0..PROPS.len())
            .filter_map(|index| {
                let held = if is_wired(PROPS[index]) {
                    &blocked_by[..]
                } else {
                    &[]
                };
                self.pending_entry(index, held)
                    .map(|entry| (PROPS[index].path, entry))
            })
            .collect();
        self.snapshot = Arc::new(Snapshot::build_state(
            &self.layers,
            &self.configured,
            &|name| env(name),
            self.revision,
            pending,
        ));
    }
}

/// `needs`, the registry's apply class and, when held, `blocked_by`. Nothing applies a
/// pending change before the next start in this build: there is no reload yet.
fn pending_fields(prop: &Prop, blocked_by: &[&'static str]) -> Map<String, JsonValue> {
    let mut entry = Map::new();
    entry.insert("needs".into(), "restart".into());
    apply_fields(prop, &mut entry);
    if !blocked_by.is_empty() {
        entry.insert("blocked_by".into(), json!(blocked_by));
    }
    entry
}

impl PropertyStore {
    /// A store over `layers` (whose API layer should be empty), the running `config`, the
    /// environment `env` and the publish `targets`.
    pub fn new(layers: Layers, config: Config, env: Env, targets: Targets) -> Arc<Self> {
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
        };
        state.build_snapshot(&env);
        Arc::new(Self {
            writer: tokio::sync::Mutex::new(()),
            state: RwLock::new(Arc::new(state)),
            env,
            targets,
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
        let mut next =
            tokio::task::spawn_blocking(move || evaluate(layers, &base, &env, &supplied))
                .await
                .map_err(|_| PatchError::Internal)??;

        let blocked_by = next.blocking_paths();
        let mut applied = Vec::new();
        let mut pending = Vec::new();
        for prop in &changed {
            let index = index_of(prop);
            let mut entry = Map::new();
            entry.insert("path".into(), prop.path.into());
            if next.pending(index) {
                let held = if is_wired(prop) { &blocked_by[..] } else { &[] };
                entry.extend(pending_fields(prop, held));
                pending.push(JsonValue::Object(entry));
            } else {
                apply_fields(prop, &mut entry);
                applied.push(JsonValue::Object(entry));
            }
        }
        if request.dry_run {
            return Ok(PatchOutcome {
                revision: current.revision,
                applied,
                pending,
                unchanged,
                dry_run: true,
            });
        }

        next.revision = current.revision + 1;
        next.build_snapshot(&self.env);
        let publish = !Arc::ptr_eq(&next.effective, &current.effective);
        let effective = next.effective.clone();
        let revision = next.revision;
        let held: Vec<&'static str> = WIRED
            .iter()
            .filter(|prop| next.pending(index_of(prop)))
            .map(|prop| prop.path)
            .collect();
        *self
            .state
            .write()
            .unwrap_or_else(|poison| poison.into_inner()) = Arc::new(next);
        if publish {
            self.targets.publish(&effective);
        }
        log_commit(revision, &changed, &pending, &held, &blocked_by);
        Ok(PatchOutcome {
            revision,
            applied,
            pending,
            unchanged,
            dry_run: false,
        })
    }
}

fn log_commit(
    revision: u64,
    changed: &[&'static Prop],
    pending: &[JsonValue],
    held: &[&'static str],
    blocked_by: &[&'static str],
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
    if !held.is_empty() {
        crate::alog!(
            "[props] live changes to {} held until restart: they need {}",
            held.join(", "),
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
    // Secrets set by earlier writes are scrubbed from messages too.
    let mut scrub = supplied.to_vec();
    for (path, setting) in &layers.api {
        if super::by_path(path).is_some_and(|prop| prop.flags.secret()) {
            scrub.extend(setting.raw.clone());
        }
    }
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
        match check(&next_raw) {
            Ok(next) => Some((next_raw, next)),
            Err(_) => apply_each(&configured_raw, current),
        }
    };
    let (effective_raw, effective) = match applied {
        Some((raw, next)) => {
            let mut effective = (*current.effective).clone();
            apply_wired(&mut effective, &next);
            (raw, Arc::new(effective))
        }
        None => (current.effective_raw.clone(), current.effective.clone()),
    };
    Ok(State {
        revision: current.revision,
        layers: Arc::new(layers),
        configured_raw,
        effective_raw,
        configured: Arc::new(configured),
        effective,
        snapshot: current.snapshot.clone(),
    })
}

/// Add the wired changes to the effective values one at a time, in [`WIRED`] order, keeping
/// each one the configuration still accepts. `None` when none can run yet.
fn apply_each(
    configured_raw: &[Option<OsString>],
    current: &State,
) -> Option<(Vec<Option<OsString>>, Config)> {
    let mut raw = current.effective_raw.clone();
    let mut accepted = None;
    for prop in WIRED {
        let index = index_of(prop);
        if raw[index] == configured_raw[index] {
            continue;
        }
        let mut trial = raw.clone();
        trial[index] = configured_raw[index].clone();
        if let Ok(next) = check(&trial) {
            raw = trial;
            accepted = Some(next);
        }
    }
    accepted.map(|next| (raw, next))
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

#[cfg(test)]
mod tests;
