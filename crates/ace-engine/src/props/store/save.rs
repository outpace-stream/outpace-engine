//! `POST /properties/save` (design section 3.4): write the API layer, and in `effective` mode
//! the other non-default values, to the engine config file.
//!
//! A save runs under the store's writer lock, so it never interleaves with a write. It:
//!
//! 1. re-reads the file and refuses with `config_file_changed` when its content is not what
//!    the engine read (unless `force`, which edits what is on disk now);
//! 2. decides what to write ([`plan`]): API values not saved yet, plus in `effective` mode the
//!    values from the environment, `--set` and the image defaults. A secret is written only
//!    when its source is the API (design section 2.4); any other secret is skipped;
//! 3. edits the file with `toml_edit` ([`edit`]), keeping comments, key order and layout;
//! 4. parses the result as startup would and checks both the configuration this process now
//!    holds and the one the next start would run (file, environment and `--set`, without the
//!    API layer), so a save never writes a file the next start refuses;
//! 5. writes it atomically ([`write_atomic`]): a private temporary file in the same
//!    directory, `sync_all`, `rename`, then a directory sync.
//!
//! Saving applies nothing and changes no effective value: only the store's file layer,
//! configured values and `saved` markers change, and nothing is installed into the process
//! overlay.

use super::{blockers, check, error_json, raws, scrub_values, Env, PropertyStore, State};
use crate::props::layers::{env_toml, parse_toml, FileLayer, FileStamp, Layers, Source};
use crate::props::report::matches_prefix;
use crate::props::{Prop, Type, PROPS};
use serde_json::{json, Map, Value as JsonValue};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use toml_edit::{DocumentMut, InlineTable, Item, Table, TableLike, Value};

/// What a save writes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Mode {
    /// Every property whose source is the API and that the file does not hold yet.
    #[default]
    Overrides,
    /// [`Mode::Overrides`], plus every value from the environment, `--set` or the image
    /// defaults, except secrets.
    Effective,
}

/// One validated `POST /properties/save` request.
#[derive(Debug, Default)]
pub struct SaveRequest {
    pub mode: Mode,
    /// Paths or prefixes the save is restricted to; empty for all.
    pub paths: Vec<String>,
    /// Keys to delete from the file. A removed path is never also written.
    pub remove: Vec<&'static Prop>,
    /// Save even when the file changed on disk since the engine read it.
    pub force: bool,
}

/// What a save did.
#[derive(Debug, Default)]
pub struct SaveOutcome {
    /// The config file, as configured.
    pub path: PathBuf,
    pub revision: u64,
    pub written: Vec<&'static str>,
    pub removed: Vec<&'static str>,
    /// Properties not written, with the reason.
    pub skipped: Vec<(&'static str, &'static str)>,
    /// Written properties that a higher layer still outranks after a restart, and that layer.
    pub shadowed: Vec<(&'static str, String)>,
}

impl SaveOutcome {
    fn fields(&self) -> Map<String, JsonValue> {
        let mut body = Map::new();
        body.insert("path".into(), self.path.to_string_lossy().into());
        body.insert("revision".into(), self.revision.into());
        body.insert("written".into(), json!(self.written));
        body.insert("removed".into(), json!(self.removed));
        body.insert(
            "skipped".into(),
            self.skipped
                .iter()
                .map(|(path, reason)| json!({ "path": path, "reason": reason }))
                .collect(),
        );
        body.insert(
            "shadowed".into(),
            self.shadowed
                .iter()
                .map(|(path, by)| json!({ "path": path, "by": by }))
                .collect(),
        );
        body
    }

    pub fn to_json(&self) -> JsonValue {
        JsonValue::Object(self.fields())
    }

    /// The `500 config_sync_failed` body: the error plus the usual lists, since the file
    /// already holds the new content.
    pub fn sync_failed_json(&self) -> JsonValue {
        let mut body = self.fields();
        body.insert("error".into(), json!({ "code": "config_sync_failed" }));
        JsonValue::Object(body)
    }
}

/// Why a save was refused.
#[derive(Debug)]
pub enum SaveError {
    /// The engine runs without a config file (`--no-config`, or no path could be chosen).
    Disabled,
    /// The file changed on disk since the engine read it, and `force` was not set.
    Changed,
    /// The file on disk cannot be used as a config file (only with `force`, or unreadable
    /// text); the message names no value.
    FileInvalid(String),
    /// The saved file would give an invalid configuration: `{"path", "code", "message"}`.
    Validation(Vec<JsonValue>),
    /// Writing failed before the rename: the file is unchanged.
    WriteFailed,
    /// The rename succeeded but the directory sync failed. The save is done (the file holds
    /// the new content and the store says so); saving again is the recovery.
    SyncFailed(Box<SaveOutcome>),
    /// The save could not run (its task panicked, or the edit did not round-trip).
    Internal,
}

/// The filesystem steps tests replace to inject failures.
#[derive(Clone, Copy)]
pub(crate) struct FileIo {
    pub rename: fn(&Path, &Path) -> io::Result<()>,
    pub sync_dir: fn(&Path) -> io::Result<()>,
}

impl Default for FileIo {
    fn default() -> Self {
        FileIo {
            rename: |from, to| std::fs::rename(from, to),
            sync_dir: crate::dir_sync::sync_directory,
        }
    }
}

/// A finished save, ready to commit.
struct Saved {
    outcome: SaveOutcome,
    /// `None` when nothing was written.
    next: Option<Next>,
    sync_failed: bool,
}

struct Next {
    layers: Layers,
    configured_raw: Vec<Option<OsString>>,
    configured: crate::config::Config,
    /// The raw value each written property was saved with.
    saved: Vec<(&'static str, Option<OsString>)>,
}

impl PropertyStore {
    /// Write `request` to the config file (design section 3.4).
    pub async fn save(&self, request: SaveRequest) -> Result<SaveOutcome, SaveError> {
        let _writer = self.writer.lock().await;
        let current = self.state();
        let Some(file) = current.layers.file.clone() else {
            return Err(SaveError::Disabled);
        };
        let env = self.env.clone();
        let io = self.file_io;
        let base = current.clone();
        let path = file.path.clone();
        let result = tokio::task::spawn_blocking(move || run(&base, &file, &env, request, io))
            .await
            .map_err(|_| SaveError::Internal)?;
        let mut saved = match result {
            Ok(saved) => saved,
            Err(error) => {
                if matches!(error, SaveError::WriteFailed) {
                    crate::alog!("[props] save to {} failed; file unchanged", path.display());
                }
                return Err(error);
            }
        };
        let Some(next) = saved.next else {
            saved.outcome.revision = current.revision;
            return Ok(saved.outcome);
        };

        let mut markers = current.saved.clone();
        for prop in &saved.outcome.removed {
            markers.remove(prop);
        }
        markers.extend(next.saved);
        let blocked = blockers(&next.configured_raw, &current.effective_raw);
        let mut state = State {
            revision: current.revision + 1,
            layers: Arc::new(next.layers),
            configured_raw: next.configured_raw,
            effective_raw: current.effective_raw.clone(),
            configured: Arc::new(next.configured),
            effective: current.effective.clone(),
            snapshot: current.snapshot.clone(),
            blocked,
            saved: markers,
        };
        state.build_snapshot(&self.env);
        saved.outcome.revision = state.revision;
        *self
            .state
            .write()
            .unwrap_or_else(|poison| poison.into_inner()) = Arc::new(state);

        let outcome = saved.outcome;
        crate::alog!(
            "[props] revision {}: saved {} (wrote {}; removed {}; {} shadowed by env or --set)",
            outcome.revision,
            path.display(),
            list_or_none(&outcome.written),
            list_or_none(&outcome.removed),
            outcome.shadowed.len()
        );
        if saved.sync_failed {
            crate::alog!(
                "[props] {} was replaced but its directory could not be synced; save again",
                path.display()
            );
            return Err(SaveError::SyncFailed(Box::new(outcome)));
        }
        Ok(outcome)
    }
}

fn list_or_none(paths: &[&str]) -> String {
    if paths.is_empty() {
        "none".to_owned()
    } else {
        paths.join(", ")
    }
}

/// The blocking part of a save: read, plan, edit, validate and write.
fn run(
    current: &State,
    file: &FileLayer,
    env: &Env,
    request: SaveRequest,
    io: FileIo,
) -> Result<Saved, SaveError> {
    let target = resolve_target(&file.path).map_err(|_| SaveError::WriteFailed)?;
    let disk = read_disk(&target)?;
    let changed = match (&file.stamp, &disk) {
        (None, None) => false,
        (Some(stamp), Some(bytes)) => {
            let now = FileStamp::of(bytes);
            now.len != stamp.len || now.sha256 != stamp.sha256
        }
        _ => true,
    };
    if changed && !request.force {
        return Err(SaveError::Changed);
    }
    let text = match disk {
        Some(bytes) => String::from_utf8(bytes)
            .map_err(|_| SaveError::FileInvalid("the config file is not valid UTF-8".into()))?,
        None => String::new(),
    };
    // What the file holds now: the engine's copy unless `force` saves over an edit.
    let disk_values = if changed {
        parse_toml(&text).map_err(SaveError::FileInvalid)?
    } else {
        file.values.clone()
    };
    let mut layers = (*current.layers).clone();
    if let Some(layer) = &mut layers.file {
        layer.values = disk_values;
    }

    let plan = plan(&layers, &current.saved, env, &request);
    let present: Vec<&'static Prop> = request
        .remove
        .iter()
        .copied()
        .filter(|prop| layers.value(prop, Source::File).is_some())
        .collect();
    let mut outcome = SaveOutcome {
        path: file.path.clone(),
        skipped: plan.skipped,
        ..SaveOutcome::default()
    };
    if plan.writes.is_empty() && present.is_empty() {
        return Ok(Saved {
            outcome,
            next: None,
            sync_failed: false,
        });
    }

    let writes: Vec<(&'static str, &str)> = plan
        .writes
        .iter()
        .map(|write| (write.prop.path, write.text.as_str()))
        .collect();
    let removes: Vec<&'static str> = present.iter().map(|prop| prop.path).collect();
    let new_text = edit(&text, &writes, &removes).map_err(|_| SaveError::Internal)?;
    let values = parse_toml(&new_text).map_err(|error| {
        crate::alog!("[props] save: the edited config file does not parse: {error}");
        SaveError::Internal
    })?;
    let bytes = new_text.into_bytes();
    if let Some(layer) = &mut layers.file {
        layer.values = values;
        layer.exists = true;
        layer.stamp = Some(FileStamp::of(&bytes));
    }

    let configured_raw = raws(&layers, env);
    let scrub = scrub_values(&layers, env, current, &configured_raw, &[]);
    let configured = check(&configured_raw)
        .map_err(|error| SaveError::Validation(vec![error_json(&*error, &scrub)]))?;
    let mut restart = layers.clone();
    restart.api.clear();
    check(&raws(&restart, env))
        .map_err(|error| SaveError::Validation(vec![error_json(&*error, &scrub)]))?;

    let sync_failed = match write_atomic(&target, &bytes, io) {
        Ok(()) => false,
        Err(WriteError::Before(error)) => {
            crate::alog!(
                "[props] save: cannot write {}: {error}",
                file.path.display()
            );
            return Err(SaveError::WriteFailed);
        }
        Err(WriteError::After(error)) => {
            crate::alog!(
                "[props] save: cannot sync the directory of {}: {error}",
                file.path.display()
            );
            true
        }
    };
    let modified = std::fs::metadata(&target)
        .ok()
        .and_then(|metadata| metadata.modified().ok());
    if let Some(stamp) = layers.file.as_mut().and_then(|layer| layer.stamp.as_mut()) {
        stamp.modified = modified;
    }

    outcome.written = writes.iter().map(|(path, _)| *path).collect();
    outcome.removed = removes;
    outcome.shadowed = plan.shadowed;
    let saved = plan
        .writes
        .into_iter()
        .map(|write| (write.prop.path, write.raw))
        .collect();
    Ok(Saved {
        outcome,
        next: Some(Next {
            layers,
            configured_raw,
            configured,
            saved,
        }),
        sync_failed,
    })
}

/// The file a save replaces: the configured path, or what it links to, so a symbolic link
/// (a dotfile manager's, say) stays a link to the updated file. The Windows service never
/// follows one: it refused links when it read the file.
fn resolve_target(path: &Path) -> io::Result<PathBuf> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            #[cfg(windows)]
            if crate::win_service::is_running() {
                return Err(io::Error::other("the config file is a link"));
            }
            std::fs::canonicalize(path)
        }
        _ => Ok(path.to_owned()),
    }
}

/// The file's bytes, `None` when it does not exist. Too large or unreadable is refused.
fn read_disk(path: &Path) -> Result<Option<Vec<u8>>, SaveError> {
    use std::io::Read as _;
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            crate::alog!("[props] save: cannot read {}: {error}", path.display());
            return Err(SaveError::WriteFailed);
        }
    };
    let limit = crate::props::layers::MAX_FILE_BYTES;
    let mut bytes = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| SaveError::WriteFailed)?;
    if bytes.len() as u64 > limit {
        return Err(SaveError::FileInvalid(format!(
            "the config file is larger than {limit} bytes"
        )));
    }
    Ok(Some(bytes))
}

/// One property a save writes.
struct Write {
    prop: &'static Prop,
    /// The TOML value.
    text: String,
    /// The value in environment form, as the saved file gives it.
    raw: Option<OsString>,
}

#[derive(Default)]
struct Plan {
    writes: Vec<Write>,
    skipped: Vec<(&'static str, &'static str)>,
    shadowed: Vec<(&'static str, String)>,
}

/// What `request` writes, from `layers` (whose file layer is what the file holds now) and
/// the `saved` markers. Properties are taken in registry order.
fn plan(
    layers: &Layers,
    saved: &BTreeMap<&'static str, Option<OsString>>,
    env: &Env,
    request: &SaveRequest,
) -> Plan {
    let mut plan = Plan::default();
    let is_set = |name: &str| env(name).is_some();
    for prop in PROPS {
        let selected = request.paths.is_empty()
            || request
                .paths
                .iter()
                .any(|prefix| matches_prefix(prop.path, prefix));
        if !selected || request.remove.iter().any(|remove| remove.path == prop.path) {
            continue;
        }
        let source = layers.source_with(prop, &is_set);
        let raw = match source {
            Source::Default | Source::File => continue,
            Source::Api => layers.api.get(prop.path).and_then(|s| s.raw.clone()),
            _ if request.mode == Mode::Overrides => continue,
            Source::Env(_) | Source::Cli | Source::Image if prop.flags.secret() => {
                plan.skipped.push((
                    prop.path,
                    match source {
                        Source::Env(_) => "secret_from_env",
                        Source::Cli => "secret_from_cli",
                        _ => "secret_from_image",
                    },
                ));
                continue;
            }
            Source::Env(name) => env(name),
            Source::Cli | Source::Image => layers.value(prop, source).and_then(|s| s.raw.clone()),
        };
        let Some((text, raw)) = toml_value(prop, raw.as_ref()) else {
            plan.skipped.push((prop.path, "not_representable"));
            continue;
        };
        // Already saved: a non-secret when the file holds the value, a secret only when this
        // process saved it and the API has not changed it since. Comparing a secret with the
        // file would tell a caller whether a value they set matches the operator's.
        let file_raw = layers.value(prop, Source::File).map(|s| &s.raw);
        let already = if prop.flags.secret() {
            source == Source::Api && saved.get(prop.path) == Some(&raw)
        } else {
            file_raw == Some(&raw)
        };
        if already {
            continue;
        }
        if let Some(by) = shadowing(layers, prop, env) {
            plan.shadowed.push((prop.path, by));
        }
        plan.writes.push(Write { prop, text, raw });
    }
    plan
}

/// The layer below the API that outranks the file for `prop` at the next start: `--set`,
/// else its environment variable (or a deprecated alias).
fn shadowing(layers: &Layers, prop: &Prop, env: &Env) -> Option<String> {
    if layers.cli.contains_key(prop.path) {
        return Some("cli".to_owned());
    }
    std::iter::once(prop.env)
        .chain(prop.aliases.iter().copied())
        .find(|name| env(name).is_some())
        .map(|name| format!("env:{name}"))
}

/// `prop`'s environment-form `raw` as a TOML value, and the environment form the file then
/// gives it (the file's canonical spelling: `true` for a switch set with `1`). `None` when the
/// file cannot hold it: an integer above `i64::MAX`, text that is not UTF-8, or a value the
/// file would refuse.
fn toml_value(prop: &Prop, raw: Option<&OsString>) -> Option<(String, Option<OsString>)> {
    let text = match raw {
        // A switch turned off has no environment value.
        None => matches!(prop.ty, Type::Bool).then(|| "false".to_owned())?,
        Some(raw) => env_toml(prop, raw.to_str()?),
    };
    let values = parse_toml(&format!("{} = {text}", prop.path)).ok()?;
    let raw = values.get(prop.path)?.raw.clone();
    Some((text, raw))
}

/// `text` with each `(path, TOML value)` of `writes` set and each path of `removes` deleted.
/// An existing key keeps its place and comments; a new key goes at the end of the table of its
/// parent path, which is created at the end of the file when missing. A removed key takes its
/// comments with it.
pub(crate) fn edit(
    text: &str,
    writes: &[(&str, &str)],
    removes: &[&str],
) -> Result<String, toml_edit::TomlError> {
    let mut document: DocumentMut = text.parse()?;
    let mut next_position = last_position(document.as_table()) + 1;
    for path in removes {
        remove_path(document.as_table_mut(), path);
    }
    for (path, value) in writes {
        let mut value: Value = value.parse()?;
        value.decor_mut().clear();
        set_path(document.as_table_mut(), path, value, &mut next_position);
    }
    Ok(document.to_string())
}

/// The highest table position in `table` and below.
fn last_position(table: &Table) -> isize {
    let mut last = table.position().unwrap_or(0);
    for (_, item) in table.iter() {
        if let Item::Table(inner) = item {
            last = last.max(last_position(inner));
        }
    }
    last
}

/// How a table is written, which decides how a table created inside it is written.
#[derive(Clone, Copy)]
enum Style {
    /// `[header]`.
    Standard,
    /// `a.b = 1`.
    Dotted,
    /// `{ ... }`.
    Inline,
}

fn style(item: &Item) -> Option<Style> {
    match item {
        Item::Table(table) if table.is_dotted() => Some(Style::Dotted),
        Item::Table(_) => Some(Style::Standard),
        Item::Value(Value::InlineTable(_)) => Some(Style::Inline),
        _ => None,
    }
}

fn set_path(root: &mut Table, path: &str, value: Value, next_position: &mut isize) {
    let segments: Vec<&str> = path.split('.').collect();
    let (key, parents) = segments.split_last().expect("a property path has a key");
    let mut current: &mut dyn TableLike = root;
    let mut current_style = Style::Standard;
    for segment in parents {
        if current.get(segment).and_then(style).is_none() {
            // Missing (or, impossible in a file that parsed, not a table): create it in the
            // style of its parent. A standard table goes at the end of the file; while it
            // only holds other tables, no header is written for it.
            let item = match current_style {
                Style::Standard => {
                    let mut table = Table::new();
                    table.set_implicit(true);
                    table.set_position(Some(*next_position));
                    *next_position += 1;
                    Item::Table(table)
                }
                Style::Dotted => {
                    let mut table = Table::new();
                    table.set_dotted(true);
                    Item::Table(table)
                }
                Style::Inline => Item::Value(Value::InlineTable(InlineTable::new())),
            };
            current.insert(segment, item);
        }
        let item = current.get_mut(segment).expect("present or just inserted");
        current_style = style(item).expect("a table");
        current = item.as_table_like_mut().expect("a table");
    }
    match current.get_mut(key) {
        Some(Item::Value(old)) => {
            let mut value = value;
            *value.decor_mut() = old.decor().clone();
            *old = value;
        }
        // A map property written as its own table (`[broadcast.sources]`) stays one.
        Some(item @ Item::Table(_)) => {
            let Item::Table(old) = &*item else {
                unreachable!()
            };
            *item = match value {
                Value::InlineTable(inline) => {
                    let mut table = inline.into_table();
                    table.set_position(old.position());
                    table.set_dotted(old.is_dotted());
                    *table.decor_mut() = old.decor().clone();
                    Item::Table(table)
                }
                other => Item::Value(other),
            };
        }
        Some(item) => *item = Item::Value(value),
        None => {
            current.insert(key, Item::Value(value));
        }
    }
}

/// Delete `path` from the document; false when it is not there.
fn remove_path(root: &mut Table, path: &str) -> bool {
    let segments: Vec<&str> = path.split('.').collect();
    let (key, parents) = segments.split_last().expect("a property path has a key");
    let mut current: &mut dyn TableLike = root;
    for segment in parents {
        match current.get_mut(segment).and_then(Item::as_table_like_mut) {
            Some(inner) => current = inner,
            None => return false,
        }
    }
    current.remove(key).is_some()
}

enum WriteError {
    /// Before the rename: the target is unchanged and the temporary file removed.
    Before(io::Error),
    /// The rename succeeded; the directory sync failed.
    After(io::Error),
}

/// Replace `target` with `bytes` atomically: a private temporary file `.<name>.<pid>.tmp` in
/// the same directory, `sync_all`, `rename`, then a directory sync (as
/// `write_acestream_device_id` does). Missing parent directories are created private.
fn write_atomic(target: &Path, bytes: &[u8], io: FileIo) -> Result<(), WriteError> {
    let dir = match target.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir.to_owned(),
        _ => PathBuf::from("."),
    };
    let name = target
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "outpace.toml".to_owned());
    let tmp = dir.join(format!(".{name}.{}.tmp", std::process::id()));
    let result = (|| {
        create_private_dirs(&dir)?;
        // A leftover from a crashed save of a process with the same id.
        let _ = std::fs::remove_file(&tmp);
        let mut file = create_private(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        verify_private(&tmp)?;
        (io.rename)(&tmp, target)
    })();
    if let Err(error) = result {
        let _ = std::fs::remove_file(&tmp);
        return Err(WriteError::Before(error));
    }
    (io.sync_dir)(&dir).map_err(WriteError::After)
}

#[cfg(unix)]
fn create_private_dirs(dir: &Path) -> io::Result<()> {
    use std::os::unix::fs::DirBuilderExt as _;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
}

#[cfg(not(unix))]
fn create_private_dirs(dir: &Path) -> io::Result<()> {
    std::fs::create_dir_all(dir)
}

/// A new file only its owner can read (`0600`).
#[cfg(unix)]
fn create_private(path: &Path) -> io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt as _;
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}

/// A new file. Under the Windows service it gets the data directory's private access list
/// (SYSTEM and Administrators full control, the service modify, nothing inherited), so the
/// service's next start accepts it wherever `OUTPACE_CONFIG` points. Otherwise it inherits
/// its directory's permissions, like every file the engine writes on Windows.
#[cfg(windows)]
fn create_private(path: &Path) -> io::Result<std::fs::File> {
    if crate::win_service::is_running() {
        return crate::win_acl::create_private_file(path, crate::win_service::SERVICE_ACCOUNT)
            .map_err(io::Error::other);
    }
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
}

#[cfg(not(any(unix, windows)))]
fn create_private(path: &Path) -> io::Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
}

/// Under the Windows service, check the temporary file as the next start will check the
/// config file, so a save never leaves a file the service refuses.
#[cfg(windows)]
fn verify_private(path: &Path) -> io::Result<()> {
    if crate::win_service::is_running() {
        crate::win_acl::open_trusted_file(
            path,
            crate::win_service::SERVICE_ACCOUNT,
            crate::win_acl::OwnerRule::Trusted,
        )
        .map_err(io::Error::other)?;
    }
    Ok(())
}

#[cfg(not(windows))]
fn verify_private(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests;
