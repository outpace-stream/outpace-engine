//! The startup layers a property's value can come from (design section 3).
//!
//! Lowest to highest: the built-in default, the image defaults file (`OUTPACE_DEFAULTS_FILE`),
//! the engine config file (`--config`, `OUTPACE_CONFIG` or the platform default), the
//! `OUTPACE_*` environment, and `--set path=value` on the command line. The API layer
//! (`PATCH /properties`, [`super::store`]) sits above them all; it is empty at startup and is
//! never installed into the process-wide overlay.
//!
//! Every layer is reduced to the text form the environment uses, so one set of parsers and
//! validators reads them all: [`Layers::install`] hands the file and CLI layers to
//! [`ace_swarm::config_env`], and [`crate::runtime::config_from_env`] then reads every
//! `OUTPACE_*` name through it. With no file, no defaults file and no `--set`, nothing is
//! installed and every read is the plain process environment, exactly as before.

use super::{by_path, Prop, Type, PROPS};
use ace_swarm::config_env::Overlay;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use toml_edit::{Item, TableLike};

/// Selects the engine config file. Not a property: it chooses where properties come from.
pub const CONFIG_ENV: &str = "OUTPACE_CONFIG";
/// Selects the image defaults file. Not a property, like [`CONFIG_ENV`].
pub const DEFAULTS_FILE_ENV: &str = "OUTPACE_DEFAULTS_FILE";
/// The variables that select property sources rather than set a property.
pub const SOURCE_SELECTORS: &[&str] = &[CONFIG_ENV, DEFAULTS_FILE_ENV];

/// Largest config or defaults file read. The map-valued properties are bounded well below
/// this (the largest, `broadcast.options`, at 256 KiB).
pub(crate) const MAX_FILE_BYTES: u64 = 4 * 1024 * 1024;

/// The layer a property's effective value comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Default,
    Image,
    File,
    /// The variable that set it (the property's own, or a deprecated alias).
    Env(&'static str),
    Cli,
    /// `PATCH /properties` since the last start.
    Api,
}

impl std::fmt::Display for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Source::Default => f.write_str("default"),
            Source::Image => f.write_str("image"),
            Source::File => f.write_str("file"),
            Source::Env(name) => write!(f, "env:{name}"),
            Source::Cli => f.write_str("cli"),
            Source::Api => f.write_str("api"),
        }
    }
}

/// One layer's value for one property.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Setting {
    /// The value in environment form; `None` turns an exact-`1` or presence switch off.
    pub raw: Option<OsString>,
    /// The value as the file would spell it; `(set)` for a secret.
    pub display: String,
    /// The line in the file that set it.
    pub line: Option<usize>,
    /// Where the value comes from when no file set it, such as "the service default".
    pub origin: Option<&'static str>,
}

/// A file layer: the image defaults or the engine config file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileLayer {
    pub path: PathBuf,
    /// False when the file does not exist (the layer is then empty).
    pub exists: bool,
    pub values: BTreeMap<&'static str, Setting>,
    /// The file as it was when it was read; `None` when absent or not read from a file.
    pub stamp: Option<FileStamp>,
}

/// A config file's length, modification time and content hash when it was read. The
/// modification time is taken from the open file before reading and the length and hash from
/// the bytes parsed, so an edit made while the file is read shows as a change rather than
/// being missed. `POST /properties/save` compares the hash with the file on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileStamp {
    pub len: u64,
    pub modified: Option<std::time::SystemTime>,
    pub sha256: [u8; 32],
}

impl FileStamp {
    /// The stamp of `bytes`, with no modification time.
    pub fn of(bytes: &[u8]) -> Self {
        use sha2::Digest as _;
        FileStamp {
            len: bytes.len() as u64,
            modified: None,
            sha256: sha2::Sha256::digest(bytes).into(),
        }
    }
}

/// Which config file to read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigChoice {
    /// `OUTPACE_CONFIG`, else the fallback path.
    Auto,
    /// `--config PATH`.
    Path(PathBuf),
    /// `--no-config`.
    Disabled,
}

/// How to find the layers.
#[derive(Debug, Clone)]
pub struct Options {
    pub config: ConfigChoice,
    /// The config file used when neither `--config` nor `OUTPACE_CONFIG` names one.
    pub fallback: Option<PathBuf>,
    /// `--set path=value` arguments, in order (a later one wins).
    pub set: Vec<String>,
}

impl Options {
    /// [`ConfigChoice::Auto`] with the platform default path and no `--set`.
    pub fn new(config: ConfigChoice, set: Vec<String>) -> Self {
        Options {
            config,
            fallback: default_config_path(),
            set,
        }
    }
}

/// `<config dir>/outpace/outpace.toml`: `$XDG_CONFIG_HOME` or `~/.config` on Linux,
/// `~/Library/Application Support` on macOS, `%APPDATA%` on Windows.
pub fn default_config_path() -> Option<PathBuf> {
    dirs::config_dir().map(|dir| dir.join("outpace").join("outpace.toml"))
}

/// The startup layers above the built-in defaults, except the environment, which is read
/// where it is used.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Layers {
    pub image: Option<FileLayer>,
    /// `None` with `--no-config`.
    pub file: Option<FileLayer>,
    pub cli: BTreeMap<&'static str, Setting>,
    /// Values set through `PATCH /properties`; empty at startup.
    pub api: BTreeMap<&'static str, Setting>,
}

/// A layer could not be read or is invalid. The message never contains a value.
#[derive(Clone, PartialEq, Eq)]
pub struct LoadError(pub String);

/// The message as a boxed `String` error debug-prints it, so `main`'s `Error: {:?}` shows a
/// load error like every other startup error, not as `LoadError("...")`.
impl std::fmt::Debug for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, f)
    }
}

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for LoadError {}

/// Read the defaults file, the config file and the `--set` arguments.
pub fn load(options: &Options) -> Result<Layers, LoadError> {
    let image = match non_empty_env(DEFAULTS_FILE_ENV) {
        Some(path) => Some(read_layer(&PathBuf::from(path), "defaults file", true)?),
        None => None,
    };
    let path = match &options.config {
        ConfigChoice::Disabled => None,
        ConfigChoice::Path(path) => Some(path.clone()),
        ConfigChoice::Auto => non_empty_env(CONFIG_ENV)
            .map(PathBuf::from)
            .or_else(|| options.fallback.clone()),
    };
    let file = match path {
        Some(path) => Some(read_layer(&path, "config file", false)?),
        None => None,
    };
    let mut cli = BTreeMap::new();
    for arg in &options.set {
        let (prop, setting) = parse_set(arg)?;
        cli.insert(prop.path, setting);
    }
    Ok(Layers {
        image,
        file,
        cli,
        api: BTreeMap::new(),
    })
}

fn non_empty_env(name: &str) -> Option<OsString> {
    std::env::var_os(name).filter(|value| !value.is_empty())
}

impl Layers {
    /// The layer the effective value of `prop` comes from.
    pub fn source(&self, prop: &Prop) -> Source {
        self.source_with(prop, &process_env)
    }

    /// [`Self::source`], with `env` saying whether a variable is set.
    pub fn source_with(&self, prop: &Prop, env: &dyn Fn(&str) -> bool) -> Source {
        if self.api.contains_key(prop.path) {
            Source::Api
        } else if self.cli.contains_key(prop.path) {
            Source::Cli
        } else if let Some(name) = env_name(prop, env) {
            Source::Env(name)
        } else if self.setting(&self.file, prop).is_some() {
            Source::File
        } else if self.setting(&self.image, prop).is_some() {
            Source::Image
        } else {
            Source::Default
        }
    }

    fn setting<'a>(&self, layer: &'a Option<FileLayer>, prop: &Prop) -> Option<&'a Setting> {
        layer.as_ref().and_then(|layer| layer.values.get(prop.path))
    }

    /// The layer value behind `source`, for the layers this module reads.
    pub fn value(&self, prop: &Prop, source: Source) -> Option<&Setting> {
        match source {
            Source::Api => self.api.get(prop.path),
            Source::Cli => self.cli.get(prop.path),
            Source::File => self.setting(&self.file, prop),
            Source::Image => self.setting(&self.image, prop),
            Source::Default | Source::Env(_) => None,
        }
    }

    /// Give `prop` an image-layer value unless the defaults file already sets it; `origin`
    /// names it in errors. The Windows service uses this for its own data directory.
    pub fn set_image_default(&mut self, prop: &'static Prop, raw: OsString, origin: &'static str) {
        let layer = self.image.get_or_insert_with(FileLayer::default);
        layer.values.entry(prop.path).or_insert_with(|| Setting {
            display: quoted(&raw.to_string_lossy()),
            raw: Some(raw),
            line: None,
            origin: Some(origin),
        });
    }

    /// The overlay [`ace_swarm::config_env`] reads through: the API layer and `--set` above
    /// the environment, the config file (else the image defaults) below it.
    pub fn overlay(&self) -> Overlay {
        self.overlay_with(&process_env)
    }

    /// [`Self::overlay`], with `env` saying whether a variable is set.
    pub fn overlay_with(&self, env: &dyn Fn(&str) -> bool) -> Overlay {
        let mut overlay = Overlay::default();
        for prop in PROPS {
            if let Some(setting) = self.api.get(prop.path).or_else(|| self.cli.get(prop.path)) {
                overlay
                    .above
                    .insert(prop.env.to_owned(), setting.raw.clone());
                continue;
            }
            // An environment variable outranks both files, including through a deprecated
            // alias, which is read only while the property's own variable is unset.
            if env_name(prop, env).is_some() {
                continue;
            }
            let setting = self
                .setting(&self.file, prop)
                .or_else(|| self.setting(&self.image, prop));
            if let Some(setting) = setting {
                overlay
                    .below
                    .insert(prop.env.to_owned(), setting.raw.clone());
            }
        }
        overlay
    }

    /// Make every later `OUTPACE_*` read in this process see these layers, and every later
    /// [`crate::runtime::config_from_env`] error say where a property was set.
    pub fn install(&self) {
        ace_swarm::config_env::install(self.overlay());
        *INSTALLED
            .write()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(Arc::new(self.clone()));
    }

    /// Whether any layer besides the environment is in use.
    pub fn is_empty(&self) -> bool {
        self.cli.is_empty()
            && self
                .image
                .as_ref()
                .is_none_or(|layer| layer.values.is_empty())
            && self
                .file
                .as_ref()
                .is_none_or(|layer| layer.values.is_empty())
    }

    /// Say where a property an error names was set, when that is not the environment: a
    /// startup error names the property and its variable, and the variable alone would send
    /// an operator to the wrong place. An error naming no such property is returned as is.
    pub fn explain(&self, error: Box<dyn std::error::Error>) -> Box<dyn std::error::Error> {
        let message = error.to_string();
        let mut notes = String::new();
        for prop in PROPS {
            if !message.contains(&format!("{} (", prop.path)) {
                continue;
            }
            let source = self.source(prop);
            let place = match source {
                Source::File | Source::Image => {
                    let layer = if source == Source::File {
                        &self.file
                    } else {
                        &self.image
                    };
                    let Some(layer) = layer else { continue };
                    let setting = self.value(prop, source);
                    if let Some(origin) = setting.and_then(|setting| setting.origin) {
                        let _ = write!(notes, "; {} comes from {origin}", prop.path);
                        continue;
                    }
                    let line = setting
                        .and_then(|setting| setting.line)
                        .map(|line| format!(", line {line}"))
                        .unwrap_or_default();
                    format!("{}{line}", layer.path.display())
                }
                Source::Cli => "--set".to_owned(),
                Source::Default | Source::Env(_) | Source::Api => continue,
            };
            let _ = write!(notes, "; {} is set in {place}", prop.path);
        }
        if notes.is_empty() {
            error
        } else {
            format!("{message}{notes}").into()
        }
    }

    /// A one-line summary of the layers in use, for logs.
    pub fn summary(&self) -> String {
        let mut parts = Vec::new();
        if let Some(layer) = &self.image {
            if !layer.path.as_os_str().is_empty() {
                parts.push(format!(
                    "defaults file {} ({} set)",
                    layer.path.display(),
                    layer.values.len()
                ));
            }
        }
        match &self.file {
            Some(layer) if layer.exists => parts.push(format!(
                "config file {} ({} set)",
                layer.path.display(),
                layer.values.len()
            )),
            Some(layer) => parts.push(format!("config file {} (absent)", layer.path.display())),
            None => parts.push("config file disabled".to_owned()),
        }
        if !self.cli.is_empty() {
            parts.push(format!("--set ({} set)", self.cli.len()));
        }
        parts.join(", ")
    }

    /// Warn once when the config file holds a secret and other users can read it. Startup
    /// still proceeds, so a deployment that mounts a world-readable file keeps running.
    pub fn warn_readable_secrets(&self) {
        let Some(layer) = &self.file else { return };
        let secrets: Vec<_> = layer
            .values
            .keys()
            .filter(|path| by_path(path).is_some_and(|prop| prop.flags.secret()))
            .copied()
            .collect();
        if secrets.is_empty() || !readable_by_others(&layer.path) {
            return;
        }
        crate::alog!(
            "[props] WARNING: config file {} sets secret properties ({}) and other users can read it; chmod 600 it",
            layer.path.display(),
            secrets.join(", ")
        );
    }
}

static INSTALLED: RwLock<Option<Arc<Layers>>> = RwLock::new(None);

/// The layers [`Layers::install`] installed last.
pub fn installed() -> Option<Arc<Layers>> {
    INSTALLED
        .read()
        .unwrap_or_else(|poison| poison.into_inner())
        .clone()
}

/// [`Layers::explain`] with the installed layers; unchanged when none are installed.
pub fn explain_installed(error: Box<dyn std::error::Error>) -> Box<dyn std::error::Error> {
    match installed() {
        Some(layers) => layers.explain(error),
        None => error,
    }
}

/// Log the layers a daemon starts with, once, when any besides the environment is in use,
/// and warn about a config file that exposes secrets.
pub fn log_installed() {
    let Some(layers) = installed() else { return };
    if layers.is_empty() {
        return;
    }
    crate::alog!("[props] startup layers: {}", layers.summary());
    layers.warn_readable_secrets();
}

#[cfg(unix)]
fn readable_by_others(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).is_ok_and(|metadata| metadata.permissions().mode() & 0o004 != 0)
}

#[cfg(not(unix))]
fn readable_by_others(_path: &Path) -> bool {
    false
}

/// The environment-form value `overlay` gives `prop`, reading the process environment through
/// `env`: its own variable, else (while no layer or variable sets that) a deprecated alias.
/// This is the text [`crate::runtime::config_from_env`] parses.
pub fn raw_value(
    overlay: &Overlay,
    prop: &Prop,
    env: &dyn Fn(&str) -> Option<OsString>,
) -> Option<OsString> {
    let own = overlay.lookup(prop.env, env);
    if own.is_some() || overlay.above.contains_key(prop.env) {
        return own;
    }
    prop.aliases
        .iter()
        .find_map(|alias| overlay.lookup(alias, env))
}

/// A JSON value from `PATCH /properties` as an API-layer [`Setting`], by the config file's
/// rules: typed values only (a string is never read as a number), no empty list, and a map is
/// an object. `Err` says what the property expects and never repeats the value.
pub fn api_setting(prop: &Prop, value: &serde_json::Value) -> Result<Setting, &'static str> {
    let (raw, display) = match (prop.ty, value) {
        // A TOML integer is signed, so a JSON one above `i64::MAX` would not survive the trip:
        // a non-negative JSON integer goes to the environment form directly, and the
        // property's own parser decides whether it is in range, as for `--set`.
        (Type::Uint, serde_json::Value::Number(number)) if number.is_u64() => {
            let text = number.to_string();
            (Some(OsString::from(&text)), text)
        }
        _ => {
            let mut text = String::new();
            if !json_to_toml(value, &mut text) {
                return Err(expected(prop));
            }
            let document =
                toml_edit::Document::parse(format!("v = {text}")).map_err(|_| expected(prop))?;
            let item = document.as_table().get("v").ok_or_else(|| expected(prop))?;
            convert(prop, item).map_err(|expected| {
                if expected == EMPTY_LIST {
                    "a non-empty array (empty list; unset the property to use the next layer)"
                } else {
                    expected
                }
            })?
        }
    };
    Ok(Setting {
        raw,
        display: if prop.flags.secret() {
            "(set)".to_owned()
        } else {
            display
        },
        line: None,
        origin: None,
    })
}

/// What [`convert`] expects of `prop`, for values it cannot even read.
fn expected(prop: &Prop) -> &'static str {
    match prop.ty {
        Type::Bool => "true or false",
        Type::Uint => "a non-negative integer",
        Type::Addr | Type::Path | Type::Str | Type::Enum(_) => "a string",
        Type::List(_) => "an array of strings",
        Type::Map => "a table",
    }
}

/// The variable that sets `prop` in the process environment, if any: its own, else a set
/// deprecated alias.
fn env_name(prop: &Prop, env: &dyn Fn(&str) -> bool) -> Option<&'static str> {
    std::iter::once(prop.env)
        .chain(prop.aliases.iter().copied())
        .find(|name| env(name))
}

fn process_env(name: &str) -> bool {
    std::env::var_os(name).is_some()
}

/// Properties whose variable is an exact-`1` switch (or, for `diagnostics.seed_debug`, a
/// presence switch): `true` writes `1`, and `false` removes the variable.
fn presence_switch(prop: &Prop) -> bool {
    [
        &super::DISCOVERY_TRACKER_ALLOW_NON_GLOBAL,
        &super::DISCOVERY_TRANSPORT_ALLOW_NON_GLOBAL,
        &super::BROADCAST_SOURCES_ALLOW_NON_GLOBAL,
        &super::DIAGNOSTICS_SEED_DEBUG,
    ]
    .iter()
    .any(|switch| std::ptr::eq(*switch, prop))
}

/// The one property whose variable is a presence switch: any value, even `0`, turns it on.
fn presence_only(prop: &Prop) -> bool {
    std::ptr::eq(prop, &super::DIAGNOSTICS_SEED_DEBUG)
}

/// An environment-form value as the config file spells it, read the way the engine reads the
/// variable: a list splits on `,` (every list parser does), a map is its JSON as an inline
/// table, an exact-`1` switch is `true` only for `1`, a presence switch is always `true`.
/// Pasting `path = <this>` into the config file gives the same effective value. A value the
/// engine would reject at startup (a malformed bool, integer or JSON map) is shown as a
/// string, which the file rejects too.
pub fn env_toml(prop: &Prop, raw: &str) -> String {
    match prop.ty {
        Type::Bool if presence_only(prop) => "true".to_owned(),
        Type::Bool if presence_switch(prop) => (raw == "1").to_string(),
        Type::Bool => match raw {
            "1" | "true" => "true".to_owned(),
            "0" | "false" => "false".to_owned(),
            _ => quoted(raw),
        },
        // Unsigned like the engine's parsers: a value above `i64::MAX` stays a number here, and
        // `display_json` reads it back as one.
        Type::Uint => match raw.parse::<u64>() {
            Ok(value) => value.to_string(),
            _ => quoted(raw),
        },
        Type::List(_) => format!(
            "[{}]",
            raw.split(',').map(quoted).collect::<Vec<_>>().join(", ")
        ),
        Type::Map => match serde_json::from_str::<serde_json::Value>(raw) {
            Ok(json @ serde_json::Value::Object(_)) => {
                let mut out = String::new();
                if json_to_toml(&json, &mut out) {
                    out
                } else {
                    quoted(raw)
                }
            }
            _ => quoted(raw),
        },
        Type::Addr | Type::Path | Type::Str | Type::Enum(_) => quoted(raw),
    }
}

/// Write `json` as a TOML inline value; false when TOML cannot hold it (`null`, or an integer
/// above `i64::MAX`).
fn json_to_toml(json: &serde_json::Value, out: &mut String) -> bool {
    use serde_json::Value as Json;
    match json {
        Json::Null => return false,
        Json::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
        Json::Number(number) => {
            if !(number.is_i64() || number.is_f64()) {
                return false;
            }
            out.push_str(&number.to_string());
        }
        Json::String(text) => out.push_str(&quoted(text)),
        Json::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                if !json_to_toml(item, out) {
                    return false;
                }
            }
            out.push(']');
        }
        Json::Object(object) => {
            if object.is_empty() {
                out.push_str("{}");
                return true;
            }
            out.push_str("{ ");
            for (index, (key, item)) in object.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                let bare = !key.is_empty()
                    && key
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-');
                if bare {
                    out.push_str(key);
                } else {
                    out.push_str(&quoted(key));
                }
                out.push_str(" = ");
                if !json_to_toml(item, out) {
                    return false;
                }
            }
            out.push_str(" }");
        }
    }
    true
}

fn bool_raw(prop: &Prop, value: bool) -> Option<OsString> {
    match (presence_switch(prop), value) {
        (true, true) => Some("1".into()),
        (true, false) => None,
        (false, value) => Some(value.to_string().into()),
    }
}

/// A TOML/JSON basic string; `serde_json`'s escaping is valid TOML.
fn quoted(text: &str) -> String {
    serde_json::Value::from(text).to_string()
}

pub(crate) fn read_layer(path: &Path, what: &str, required: bool) -> Result<FileLayer, LoadError> {
    match std::fs::File::open(path) {
        Ok(file) => layer_from_file(path, what, file),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && !required => {
            Ok(absent_layer(path))
        }
        Err(error) => Err(LoadError(format!(
            "cannot read {what} {}: {error}",
            path.display()
        ))),
    }
}

/// The empty layer of a config file that does not exist.
pub fn absent_layer(path: &Path) -> FileLayer {
    FileLayer {
        path: path.to_owned(),
        exists: false,
        values: BTreeMap::new(),
        stamp: None,
    }
}

/// [`layer_from_reader`] for an open file, stamped with its modification time before reading
/// and the length of the bytes read. The Windows service opens and checks the file itself.
pub fn layer_from_file(
    path: &Path,
    what: &str,
    file: std::fs::File,
) -> Result<FileLayer, LoadError> {
    let modified = file
        .metadata()
        .ok()
        .and_then(|metadata| metadata.modified().ok());
    let mut layer = layer_from_reader(path, what, file)?;
    if let Some(stamp) = &mut layer.stamp {
        stamp.modified = modified;
    }
    Ok(layer)
}

/// Read and parse a config or defaults file already opened (`what` names it in errors). The
/// stamp has the length read and no modification time; [`layer_from_file`] adds it.
pub fn layer_from_reader(
    path: &Path,
    what: &str,
    reader: impl std::io::Read,
) -> Result<FileLayer, LoadError> {
    use std::io::Read;
    let mut bytes = Vec::new();
    reader
        .take(MAX_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| LoadError(format!("cannot read {what} {}: {error}", path.display())))?;
    if bytes.len() as u64 > MAX_FILE_BYTES {
        return Err(LoadError(format!(
            "{what} {} is larger than {MAX_FILE_BYTES} bytes",
            path.display()
        )));
    }
    let stamp = FileStamp::of(&bytes);
    let text = String::from_utf8(bytes)
        .map_err(|_| LoadError(format!("{what} {} is not valid UTF-8", path.display())))?;
    let values = parse_toml(&text)
        .map_err(|error| LoadError(format!("{what} {}: {error}", path.display())))?;
    Ok(FileLayer {
        path: path.to_owned(),
        exists: true,
        values,
        stamp: Some(stamp),
    })
}

/// Parse a config or defaults file into per-property settings. Unknown keys and wrong types
/// are errors naming the key and its line; no error repeats a value.
pub fn parse_toml(text: &str) -> Result<BTreeMap<&'static str, Setting>, String> {
    let document = toml_edit::Document::parse(text).map_err(|error| {
        let at = error
            .span()
            .map(|span| {
                let (line, column) = position(text, span.start);
                format!(" at line {line}, column {column}")
            })
            .unwrap_or_default();
        format!("invalid TOML{at}: {}", error.message().trim_end())
    })?;
    let mut values = BTreeMap::new();
    walk(text, document.as_table(), "", &mut values)?;
    Ok(values)
}

/// 1-based line and column of a byte offset.
fn position(text: &str, offset: usize) -> (usize, usize) {
    let before = &text[..offset.min(text.len())];
    let line = before.matches('\n').count() + 1;
    let column = before.len() - before.rfind('\n').map_or(0, |at| at + 1) + 1;
    (line, column)
}

fn walk(
    text: &str,
    table: &dyn TableLike,
    prefix: &str,
    values: &mut BTreeMap<&'static str, Setting>,
) -> Result<(), String> {
    for (key, item) in table.iter() {
        let path = if prefix.is_empty() {
            key.to_owned()
        } else {
            format!("{prefix}.{key}")
        };
        let line = table
            .get_key_value(key)
            .and_then(|(key, _)| key.span())
            .or_else(|| item.span())
            .map(|span| position(text, span.start).0);
        let at = line
            .map(|line| format!("line {line}: "))
            .unwrap_or_default();
        if let Some(prop) = by_path(&path) {
            let (raw, display) =
                convert(prop, item).map_err(|expected| format!("{at}{path} must be {expected}"))?;
            values.insert(
                prop.path,
                Setting {
                    raw,
                    display: if prop.flags.secret() {
                        "(set)".to_owned()
                    } else {
                        display
                    },
                    line,
                    origin: None,
                },
            );
        } else if is_group(&path) {
            let inner = item
                .as_table_like()
                .ok_or_else(|| format!("{at}{path} is a group of properties, not a value"))?;
            walk(text, inner, &path, values)?;
        } else {
            return Err(format!("{at}unknown property {path}"));
        }
    }
    Ok(())
}

/// Whether some property path continues `path` by at least one segment.
fn is_group(path: &str) -> bool {
    PROPS.iter().any(|prop| {
        prop.path
            .strip_prefix(path)
            .is_some_and(|rest| rest.starts_with('.'))
    })
}

/// The [`convert`] complaint for `[]`. An empty list has no single meaning across the list
/// properties (some read an empty variable as "none", others as "the default"), so the file
/// refuses it and the operator removes the key instead.
const EMPTY_LIST: &str = "a non-empty array (empty list; remove the key to use the default)";

/// A TOML item as `(environment form, display form)`, or what the property expects.
fn convert(prop: &Prop, item: &Item) -> Result<(Option<OsString>, String), &'static str> {
    if let Type::Map = prop.ty {
        let json = to_json(item).ok_or("a table")?;
        if !json.is_object() {
            return Err("a table");
        }
        let text = json.to_string();
        let display = env_toml(prop, &text);
        return Ok((Some(text.into()), display));
    }
    let value = item.as_value();
    match prop.ty {
        Type::Bool => {
            let value = value
                .and_then(|value| value.as_bool())
                .ok_or("true or false")?;
            Ok((bool_raw(prop, value), value.to_string()))
        }
        Type::Uint => {
            let value = value
                .and_then(|value| value.as_integer())
                .filter(|value| *value >= 0)
                .ok_or("a non-negative integer")?;
            Ok((Some(value.to_string().into()), value.to_string()))
        }
        Type::Addr | Type::Path | Type::Str | Type::Enum(_) => {
            let value = value.and_then(|value| value.as_str()).ok_or("a string")?;
            Ok((Some(value.into()), quoted(value)))
        }
        Type::List(_) => {
            let array = value
                .and_then(|value| value.as_array())
                .ok_or("an array of strings")?;
            if array.is_empty() {
                return Err(EMPTY_LIST);
            }
            let mut entries = Vec::with_capacity(array.len());
            for entry in array.iter() {
                let entry = entry.as_str().ok_or("an array of strings")?;
                // The environment form separates entries with commas.
                if entry.contains(',') {
                    return Err("an array of strings without commas");
                }
                entries.push(entry);
            }
            let display = format!(
                "[{}]",
                entries
                    .iter()
                    .map(|entry| quoted(entry))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            Ok((Some(entries.join(",").into()), display))
        }
        Type::Map => unreachable!("handled above"),
    }
}

/// A [`Setting::display`] (or [`env_toml`]) value as JSON, for the HTTP API. `None` for the
/// `(set)` placeholder of a secret and for text that is not one TOML value.
pub fn display_json(display: &str) -> Option<serde_json::Value> {
    // A TOML integer is signed, so an unsigned one above `i64::MAX` (an `engine.max_sessions`
    // set through the API or `--set`) would not parse below. Bare digits are only ever an
    // integer: strings are quoted and a secret reads `(set)`.
    if !display.is_empty() && display.bytes().all(|byte| byte.is_ascii_digit()) {
        if let Ok(number) = display.parse::<u64>() {
            return Some(number.into());
        }
    }
    let document = toml_edit::Document::parse(format!("v = {display}")).ok()?;
    to_json(document.as_table().get("v")?)
}

/// Give `prop` a command-line value after startup, when a command-line flag other than
/// `--set` changed it (`outpace broadcast --public-host` adds to `http.allowed_hosts`). Only
/// the installed record changes, for reports such as `GET /properties`; the environment
/// overlay is left alone because the configuration is already read.
pub fn record_cli(prop: &'static Prop, setting: Setting) {
    let mut installed = INSTALLED
        .write()
        .unwrap_or_else(|poison| poison.into_inner());
    let mut layers = installed.as_deref().cloned().unwrap_or_default();
    layers.cli.insert(prop.path, setting);
    *installed = Some(Arc::new(layers));
}

/// A list value as a command-line [`Setting`], with a secret's display hidden.
pub fn list_setting(prop: &Prop, entries: &[String]) -> Setting {
    let display = if prop.flags.secret() {
        "(set)".to_owned()
    } else {
        format!(
            "[{}]",
            entries
                .iter()
                .map(|entry| quoted(entry))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    Setting {
        raw: Some(entries.join(",").into()),
        display,
        line: None,
        origin: None,
    }
}

/// A TOML item as JSON, for the map-valued properties, whose environment form is JSON.
/// Date-times have no JSON form and are refused.
fn to_json(item: &Item) -> Option<serde_json::Value> {
    use serde_json::Value as Json;
    match item {
        Item::None => None,
        Item::Value(value) => value_to_json(value),
        Item::Table(table) => table_to_json(table),
        Item::ArrayOfTables(tables) => tables
            .iter()
            .map(|table| table_to_json(table))
            .collect::<Option<Vec<_>>>()
            .map(Json::Array),
    }
}

fn table_to_json(table: &dyn TableLike) -> Option<serde_json::Value> {
    let mut object = serde_json::Map::new();
    for (key, item) in table.iter() {
        object.insert(key.to_owned(), to_json(item)?);
    }
    Some(serde_json::Value::Object(object))
}

fn value_to_json(value: &toml_edit::Value) -> Option<serde_json::Value> {
    use serde_json::Value as Json;
    use toml_edit::Value;
    Some(match value {
        Value::String(text) => Json::from(text.value().as_str()),
        Value::Integer(number) => Json::from(*number.value()),
        Value::Float(number) => serde_json::Number::from_f64(*number.value()).map(Json::Number)?,
        Value::Boolean(flag) => Json::Bool(*flag.value()),
        Value::Datetime(_) => return None,
        Value::Array(array) => Json::Array(
            array
                .iter()
                .map(value_to_json)
                .collect::<Option<Vec<_>>>()?,
        ),
        Value::InlineTable(table) => table_to_json(table)?,
    })
}

/// `--set path=value`. Booleans take `true`, `false`, `1` or `0`; every other value is
/// written as the environment variable would be (comma-separated lists, JSON maps).
pub fn parse_set(arg: &str) -> Result<(&'static Prop, Setting), LoadError> {
    // A malformed argument may hold a secret, so the error names at most a known path.
    let (path, value) = arg.split_once('=').ok_or_else(|| {
        let head = arg
            .split(['=', ':', ' '])
            .next()
            .map(str::trim)
            .and_then(by_path)
            .map(|prop| format!(" (for {})", prop.path))
            .unwrap_or_default();
        LoadError(format!("--set: expected PATH=VALUE{head}"))
    })?;
    let path = path.trim();
    let prop = by_path(path).ok_or_else(|| {
        // Echo the path only when it looks like one, never text that may be a value.
        let looks_like_path = path.contains('.')
            && path
                .bytes()
                .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.'));
        if looks_like_path {
            LoadError(format!("--set: unknown property {path}"))
        } else {
            LoadError("--set: unknown property (expected a dotted property path)".to_owned())
        }
    })?;
    let invalid = |expected: &str| LoadError(format!("--set {path}: expected {expected}"));
    let (raw, display) = match prop.ty {
        Type::Bool => {
            let value = match value {
                "true" | "1" => true,
                "false" | "0" => false,
                _ => return Err(invalid("true, false, 1 or 0")),
            };
            (bool_raw(prop, value), value.to_string())
        }
        Type::Uint => {
            value
                .parse::<u64>()
                .map_err(|_| invalid("a non-negative integer"))?;
            (Some(value.into()), env_toml(prop, value))
        }
        _ => (Some(value.into()), env_toml(prop, value)),
    };
    let display = if prop.flags.secret() {
        "(set)".to_owned()
    } else {
        display
    };
    Ok((
        prop,
        Setting {
            raw,
            display,
            line: None,
            origin: None,
        },
    ))
}

#[cfg(test)]
mod tests;
