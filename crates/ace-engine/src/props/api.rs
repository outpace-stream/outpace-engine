//! The read-only properties API (design section 4.2): `GET /properties`,
//! `GET /properties/{path}` and `GET /properties/defaults`, and the `properties` object of
//! `GET /engine`.
//!
//! Properties change only at startup until the write path exists, so every entry is built once,
//! when the router is assembled, from the installed [`Layers`], the environment and the running
//! [`Config`]. A request only filters the prebuilt entries, clones the parts it asked for and
//! checks whether the config file changed on disk (one `stat`, compared with the stamp taken
//! when the file was read).
//!
//! Secrets follow `outpace config show` (design section 2.4): their value is `null` with
//! `"set": true|false`, a map-valued secret also lists its keys, and the same applies to every
//! layer and to the defaults. No error repeats a value; an unknown path is echoed only when it
//! looks like a property path.

use super::layers::{display_json, env_toml, Layers, Setting, Source};
use super::report::{default_json, matches_prefix, unit_name};
use super::{by_path, Apply, DefaultValue, Effect, Prop, Type, Value, PROPS};
use crate::config::Config;
use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Map, Value as JsonValue};
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;

/// The properties revision. Only writes bump it, and there are none yet.
pub const REVISION: u64 = 0;

/// Most prefixes one `GET /properties` or `GET /properties/defaults` accepts.
pub const MAX_PREFIXES: usize = 16;

/// Longest path or prefix an error repeats.
const MAX_ECHOED_PATH: usize = 128;

/// The `properties` object of `GET /engine`: the revision and the pending lists, which stay
/// empty until properties can change at runtime.
pub fn engine_json() -> JsonValue {
    json!({ "revision": REVISION, "pending": pending_json() })
}

fn pending_json() -> JsonValue {
    json!({ "reload": [], "restart": [] })
}

/// Everything the read routes report, built once.
#[derive(Debug)]
pub struct Snapshot {
    config_file: Option<ConfigFile>,
    entries: Vec<Entry>,
}

#[derive(Debug)]
struct ConfigFile {
    path: PathBuf,
    exists: bool,
    /// Length and modification time when the file was read; `None` when absent.
    stamp: Option<(u64, Option<SystemTime>)>,
}

#[derive(Debug)]
struct Entry {
    prop: &'static Prop,
    /// `value` (plus `set`/`keys` for a secret), `source` and `pending`.
    base: Map<String, JsonValue>,
    meta: JsonValue,
    layers: JsonValue,
    defaults: JsonValue,
}

impl Snapshot {
    /// The snapshot of `config` with the installed layers and the process environment.
    pub fn build(config: &Config) -> Self {
        let layers = super::layers::installed();
        let none = Layers::default();
        Self::build_with(layers.as_deref().unwrap_or(&none), config, &|name| {
            std::env::var_os(name)
        })
    }

    /// [`Self::build`] with explicit layers and environment, for tests.
    pub fn build_with(
        layers: &Layers,
        config: &Config,
        env: &dyn Fn(&str) -> Option<OsString>,
    ) -> Self {
        let defaults = Config::default();
        let config_file = layers.file.as_ref().map(|file| ConfigFile {
            path: file.path.clone(),
            exists: file.exists,
            stamp: file.stamp.map(|stamp| (stamp.len, stamp.modified)),
        });
        let entries = PROPS
            .iter()
            .map(|prop| Entry::build(prop, layers, config, &defaults, env))
            .collect();
        Snapshot {
            config_file,
            entries,
        }
    }

    fn entry(&self, path: &str) -> Option<&Entry> {
        self.entries.iter().find(|entry| entry.prop.path == path)
    }

    fn select<'a>(&'a self, prefixes: &'a [String]) -> impl Iterator<Item = &'a Entry> {
        self.entries.iter().filter(move |entry| {
            prefixes.is_empty()
                || prefixes
                    .iter()
                    .any(|prefix| matches_prefix(entry.prop.path, prefix))
        })
    }

    async fn config_file_json(&self) -> JsonValue {
        let Some(file) = &self.config_file else {
            return JsonValue::Null;
        };
        let now = match tokio::fs::metadata(&file.path).await {
            Ok(metadata) => Some((metadata.len(), metadata.modified().ok())),
            Err(_) => None,
        };
        json!({
            "path": file.path.to_string_lossy(),
            "exists": file.exists,
            "changed_on_disk": now != file.stamp,
        })
    }
}

impl Entry {
    fn build(
        prop: &'static Prop,
        layers: &Layers,
        config: &Config,
        defaults: &Config,
        env: &dyn Fn(&str) -> Option<OsString>,
    ) -> Self {
        let source = layers.source_with(prop, &|name| env(name).is_some());
        let secret = prop.flags.secret();
        let mut base = Map::new();
        let default = default_value(prop, defaults);
        if secret {
            let raw = match source {
                Source::Env(name) => env(name),
                _ => layers.value(prop, source).and_then(|s| s.raw.clone()),
            };
            redacted(
                &mut base,
                prop,
                matches!((prop.get)(config), Value::Set),
                raw,
            );
        } else {
            let value = match source {
                Source::Default => match (prop.get)(config) {
                    value @ (Value::Bool(_) | Value::Uint(_) | Value::Text(_)) => {
                        scalar_json(&value)
                    }
                    _ => default.0.clone(),
                },
                Source::Env(name) => env_json(prop, env(name)),
                _ => layers
                    .value(prop, source)
                    .map_or(JsonValue::Null, |setting| setting_json(prop, setting)),
            };
            base.insert("value".into(), value);
        }
        base.insert("source".into(), source.to_string().into());
        base.insert("pending".into(), JsonValue::Null);

        // A secret's `default` and `image` take the redacted read shape, so a client can tell
        // a value that is set but hidden from one that is not set.
        let mut defaults_entry = Map::new();
        if secret {
            let mut item = Map::new();
            redacted(&mut item, prop, false, None);
            defaults_entry.insert("default".into(), JsonValue::Object(item));
        } else {
            defaults_entry.insert("default".into(), default.0.clone());
        }
        if let Some(note) = default.1 {
            defaults_entry.insert("default_note".into(), note.into());
        }
        if let Some(setting) = layers.value(prop, Source::Image) {
            let image = if secret {
                let mut item = Map::new();
                redacted(
                    &mut item,
                    prop,
                    is_set(setting.raw.as_ref()),
                    setting.raw.clone(),
                );
                JsonValue::Object(item)
            } else {
                setting_json(prop, setting)
            };
            defaults_entry.insert("image".into(), image);
        }

        Entry {
            prop,
            base,
            meta: meta_json(prop, &default),
            layers: layers_json(prop, layers, &default, env),
            defaults: JsonValue::Object(defaults_entry),
        }
    }

    fn render(&self, meta: bool, layers: bool) -> Map<String, JsonValue> {
        let mut entry = self.base.clone();
        if meta {
            entry.insert("meta".into(), self.meta.clone());
        }
        if layers {
            entry.insert("layers".into(), self.layers.clone());
        }
        entry
    }
}

/// A secret's redacted form: `value` `null`, whether it is set, and a map's keys.
fn redacted(out: &mut Map<String, JsonValue>, prop: &Prop, set: bool, raw: Option<OsString>) {
    out.insert("value".into(), JsonValue::Null);
    out.insert("set".into(), set.into());
    if matches!(prop.ty, Type::Map) {
        out.insert("keys".into(), map_keys(raw.as_ref()).into());
    }
}

/// Whether a secret layer value counts as set: the engine reads an empty value as unset.
fn is_set(raw: Option<&OsString>) -> bool {
    raw.is_some_and(|raw| !raw.is_empty())
}

/// The names of a map value in its environment (JSON) form. The names are public through
/// `/broadcasts` and `/support`; the values are not.
fn map_keys(raw: Option<&OsString>) -> Vec<String> {
    raw.and_then(|raw| raw.to_str())
        .and_then(|raw| serde_json::from_str::<Map<String, JsonValue>>(raw).ok())
        .map(|map| map.into_iter().map(|(key, _)| key).collect())
        .unwrap_or_default()
}

/// The built-in default as JSON, with a note when it is worked out at startup.
fn default_value(prop: &Prop, defaults: &Config) -> (JsonValue, Option<&'static str>) {
    match &prop.default {
        DefaultValue::Fixed(_) => default_json(prop),
        DefaultValue::Derived(description) => match (prop.get)(defaults) {
            value @ (Value::Bool(_) | Value::Uint(_) | Value::Text(_)) if !prop.flags.secret() => {
                (scalar_json(&value), None)
            }
            _ => (JsonValue::Null, Some(description)),
        },
    }
}

fn scalar_json(value: &Value) -> JsonValue {
    match value {
        Value::Bool(value) => (*value).into(),
        Value::Uint(value) => (*value).into(),
        Value::Text(text) => text.as_ref().into(),
        _ => JsonValue::Null,
    }
}

fn setting_json(prop: &Prop, setting: &Setting) -> JsonValue {
    canonical(
        prop,
        display_json(&setting.display).unwrap_or(JsonValue::Null),
    )
}

/// An environment value, read the way the engine reads it (as `outpace config show` does).
fn env_json(prop: &Prop, raw: Option<OsString>) -> JsonValue {
    let raw = raw.unwrap_or_default();
    canonical(
        prop,
        display_json(&env_toml(prop, &raw.to_string_lossy())).unwrap_or(JsonValue::Null),
    )
}

/// An enum value in its declared spelling: the engine trims and ignores case (`STRICT` runs
/// as `strict`), so the API reports the value it runs. Anything else is unchanged.
fn canonical(prop: &Prop, value: JsonValue) -> JsonValue {
    let Type::Enum(values) = prop.ty else {
        return value;
    };
    match value.as_str().map(str::trim).and_then(|text| {
        values
            .iter()
            .find(|declared| declared.eq_ignore_ascii_case(text))
    }) {
        Some(declared) => (*declared).into(),
        None => value,
    }
}

/// Every layer that sets `prop`, lowest first.
fn layers_json(
    prop: &Prop,
    layers: &Layers,
    default: &(JsonValue, Option<&'static str>),
    env: &dyn Fn(&str) -> Option<OsString>,
) -> JsonValue {
    let secret = prop.flags.secret();
    let mut out = Vec::new();
    let entry = |source: String, value: JsonValue, raw: Option<OsString>| {
        let mut item = Map::new();
        item.insert("source".into(), source.into());
        if secret {
            redacted(&mut item, prop, is_set(raw.as_ref()), raw);
        } else {
            item.insert("value".into(), value);
        }
        item
    };

    let mut item = Map::new();
    item.insert("source".into(), "default".into());
    if secret {
        redacted(&mut item, prop, false, None);
    } else {
        item.insert("value".into(), default.0.clone());
    }
    out.push(JsonValue::Object(item));

    for source in [Source::Image, Source::File] {
        if let Some(setting) = layers.value(prop, source) {
            let mut item = entry(
                source.to_string(),
                setting_json(prop, setting),
                setting.raw.clone(),
            );
            if let Some(line) = setting.line {
                item.insert("line".into(), line.into());
            }
            if let Some(origin) = setting.origin {
                item.insert("origin".into(), origin.into());
            }
            out.push(JsonValue::Object(item));
        }
    }
    // Deprecated aliases first, in reverse precedence, then the property's own variable, so the
    // variable that wins (`layers::env_name`) is the last environment layer.
    for name in prop
        .aliases
        .iter()
        .rev()
        .copied()
        .chain(std::iter::once(prop.env))
    {
        if let Some(raw) = env(name) {
            let value = if secret {
                JsonValue::Null
            } else {
                env_json(prop, Some(raw.clone()))
            };
            out.push(JsonValue::Object(entry(
                format!("env:{name}"),
                value,
                Some(raw),
            )));
        }
    }
    if let Some(setting) = layers.value(prop, Source::Cli) {
        out.push(JsonValue::Object(entry(
            "cli".to_owned(),
            setting_json(prop, setting),
            setting.raw.clone(),
        )));
    }
    JsonValue::Array(out)
}

/// Registry metadata, from the same declarations `outpace config schema` prints.
fn meta_json(prop: &Prop, default: &(JsonValue, Option<&'static str>)) -> JsonValue {
    let mut meta = Map::new();
    let ty = match prop.ty {
        Type::Bool => "bool",
        Type::Uint => "uint",
        Type::Addr => "addr",
        Type::Path => "path",
        Type::Str => "string",
        Type::Enum(values) => {
            meta.insert("values".into(), json!(values));
            "enum"
        }
        Type::List(element) => {
            meta.insert("items".into(), element.into());
            "list"
        }
        Type::Map => "map",
    };
    meta.insert("type".into(), ty.into());
    if let Some(unit) = prop.unit {
        meta.insert("unit".into(), unit.into());
    }
    meta.insert(
        "default".into(),
        if prop.flags.secret() {
            JsonValue::Null
        } else {
            default.0.clone()
        },
    );
    if let Some(note) = default.1 {
        meta.insert("default_note".into(), note.into());
    }
    meta.insert("env".into(), prop.env.into());
    if !prop.aliases.is_empty() {
        meta.insert("aliases".into(), json!(prop.aliases));
    }
    let apply = match prop.apply {
        Apply::Live(effect) => {
            let effect = match effect {
                Effect::Now => "now".to_owned(),
                Effect::New(what) => format!("new_{}", what.to_lowercase().replace(' ', "_")),
            };
            meta.insert("effect".into(), effect.into());
            "live"
        }
        Apply::Reload(unit) => {
            meta.insert("reload_unit".into(), unit_name(unit).into());
            "reload"
        }
        Apply::Restart => "restart",
    };
    meta.insert("apply".into(), apply.into());
    meta.insert("secret".into(), prop.flags.secret().into());
    meta.insert("local_access".into(), prop.flags.local_access().into());
    // Every property is settable through the API (maintainer decision D2).
    meta.insert("api_writable".into(), true.into());
    meta.insert("doc".into(), prop.doc.into());
    JsonValue::Object(meta)
}

/// Add the read routes to `app`. Mount it before the host guard layer, like every route, and
/// outside the media CORS paths (which never match `/properties`).
pub fn mount(app: Router, snapshot: Snapshot) -> Router {
    let state = Arc::new(snapshot);
    app.route("/properties", get(list).with_state(state.clone()))
        .route(
            "/properties/defaults",
            get(defaults).with_state(state.clone()),
        )
        .route("/properties/{path}", get(one).with_state(state))
}

/// The query pairs, in order. A query that is not `application/x-www-form-urlencoded` is
/// `400 invalid_request`, never axum's plain-text rejection.
type Params = Result<Query<Vec<(String, String)>>, QueryRejection>;

/// Why a read route refused a request.
#[derive(Debug, PartialEq, Eq)]
enum ReadError {
    /// `400` with this code.
    BadRequest(&'static str),
    /// `404 unknown_property` naming these paths or prefixes, in request order.
    Unknown(Vec<String>),
}

impl IntoResponse for ReadError {
    fn into_response(self) -> Response {
        match self {
            ReadError::BadRequest(code) => (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": { "code": code } })),
            )
                .into_response(),
            ReadError::Unknown(paths) => unknown_property(&paths),
        }
    }
}

/// The parsed query of a read route.
#[derive(Default)]
struct Options {
    prefixes: Vec<String>,
    meta: bool,
    layers: bool,
}

/// Parse `params`, accepting only `allowed` names. A malformed query, an unknown name, a
/// malformed boolean or more than [`MAX_PREFIXES`] prefixes is `400`, checked before any
/// prefix lookup; prefixes no property has are then `404`.
fn options(params: Params, allowed: &[&str]) -> Result<Options, ReadError> {
    const INVALID: ReadError = ReadError::BadRequest("invalid_request");
    let Ok(Query(params)) = params else {
        return Err(INVALID);
    };
    let mut options = Options::default();
    for (name, value) in params {
        if !allowed.contains(&name.as_str()) {
            return Err(INVALID);
        }
        match name.as_str() {
            "prefix" => options.prefixes.extend(
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|prefix| !prefix.is_empty())
                    .map(str::to_owned),
            ),
            "meta" => options.meta = flag(&value).ok_or(INVALID)?,
            "layers" => options.layers = flag(&value).ok_or(INVALID)?,
            _ => unreachable!("checked against `allowed`"),
        }
    }
    if options.prefixes.len() > MAX_PREFIXES {
        return Err(ReadError::BadRequest("too_many_prefixes"));
    }
    let unknown: Vec<String> = options
        .prefixes
        .iter()
        .filter(|prefix| !PROPS.iter().any(|prop| matches_prefix(prop.path, prefix)))
        .cloned()
        .collect();
    if !unknown.is_empty() {
        return Err(ReadError::Unknown(unknown));
    }
    Ok(options)
}

fn flag(value: &str) -> Option<bool> {
    match value {
        "true" | "1" => Some(true),
        "false" | "0" => Some(false),
        _ => None,
    }
}

/// `404 unknown_property` with an `errors` entry per unknown path or prefix, in request order.
/// A path is repeated only when it looks like one, so a value pasted by mistake is never echoed.
fn unknown_property(paths: &[String]) -> Response {
    let mut seen: Vec<&str> = Vec::new();
    let mut errors = Vec::new();
    for path in paths {
        if seen.contains(&path.as_str()) {
            continue;
        }
        seen.push(path);
        errors.push(if looks_like_path(path) {
            json!({ "path": path, "code": "unknown_property" })
        } else {
            json!({ "code": "invalid_path" })
        });
    }
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": { "code": "unknown_property", "errors": errors } })),
    )
        .into_response()
}

fn looks_like_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= MAX_ECHOED_PATH
        && path
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.'))
}

/// `GET /properties?prefix=a,b&meta=true&layers=true`.
async fn list(
    State(snapshot): State<Arc<Snapshot>>,
    params: Params,
) -> Result<Json<JsonValue>, ReadError> {
    let options = options(params, &["prefix", "meta", "layers"])?;
    let properties: Map<String, JsonValue> = snapshot
        .select(&options.prefixes)
        .map(|entry| {
            (
                entry.prop.path.to_owned(),
                JsonValue::Object(entry.render(options.meta, options.layers)),
            )
        })
        .collect();
    Ok(Json(json!({
        "revision": REVISION,
        "config_file": snapshot.config_file_json().await,
        "pending": pending_json(),
        "properties": properties,
    })))
}

/// `GET /properties/{path}?meta=true&layers=true`: one entry plus the revision.
async fn one(
    State(snapshot): State<Arc<Snapshot>>,
    path: Result<UrlPath<String>, PathRejection>,
    params: Params,
) -> Result<Json<JsonValue>, ReadError> {
    let options = options(params, &["meta", "layers"])?;
    let path = path.map(|UrlPath(path)| path).unwrap_or_default();
    // A prefix is not a property: `GET /properties?prefix=` lists one.
    let Some(entry) = by_path(&path).and_then(|prop| snapshot.entry(prop.path)) else {
        return Err(ReadError::Unknown(vec![path]));
    };
    let mut body = entry.render(options.meta, options.layers);
    body.insert("revision".into(), REVISION.into());
    Ok(Json(JsonValue::Object(body)))
}

/// `GET /properties/defaults?prefix=a,b`: built-in and image defaults.
async fn defaults(
    State(snapshot): State<Arc<Snapshot>>,
    params: Params,
) -> Result<Json<JsonValue>, ReadError> {
    let options = options(params, &["prefix"])?;
    let properties: Map<String, JsonValue> = snapshot
        .select(&options.prefixes)
        .map(|entry| (entry.prop.path.to_owned(), entry.defaults.clone()))
        .collect();
    Ok(Json(json!({ "properties": properties })))
}

#[cfg(test)]
mod tests;
