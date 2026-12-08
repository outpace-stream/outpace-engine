//! The `OUTPACE_*` settings as the engine resolved them at startup.
//!
//! Settings can come from more places than the process environment: an image defaults file,
//! the engine config file, and `--set` on the command line. The engine resolves those layers
//! once at startup and installs the result here as an overlay, in the same text form the
//! environment uses, so every reader keeps its existing parser. [`var_os`] answers in
//! precedence order: the layers above the environment (`--set`), the process environment,
//! then the layers below it (config file, image defaults).
//!
//! Without an installed overlay, or for a name no layer sets, it is exactly
//! [`std::env::var_os`]. [`with_scoped`] answers from another overlay for the duration of one
//! call on the calling thread only: the properties API uses it to validate a candidate
//! configuration without changing what the running engine reads. Only `OUTPACE_*` settings are read through it; anything else (for
//! example a `token-env=` variable a resolver names) is read from the process environment.

use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::OsString;
use std::sync::{Arc, RwLock};

/// The resolved layers for the names they set. A `None` value removes the variable: a layer
/// that sets an exact-`1` switch to `false` must hide a lower layer's `1`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Overlay {
    /// Outranks the process environment (`--set`).
    pub above: HashMap<String, Option<OsString>>,
    /// Outranked by the process environment (config file, image defaults).
    pub below: HashMap<String, Option<OsString>>,
}

impl Overlay {
    pub fn is_empty(&self) -> bool {
        self.above.is_empty() && self.below.is_empty()
    }

    /// The value of `name` under this overlay, reading the environment through `env`.
    pub fn lookup(
        &self,
        name: &str,
        env: impl FnOnce(&str) -> Option<OsString>,
    ) -> Option<OsString> {
        if let Some(value) = self.above.get(name) {
            return value.clone();
        }
        if let Some(value) = env(name) {
            return Some(value);
        }
        self.below.get(name).cloned().flatten()
    }
}

static INSTALLED: RwLock<Option<Arc<Overlay>>> = RwLock::new(None);

/// Install the overlay for the rest of the process (a later install replaces it). An empty
/// overlay uninstalls, so reads go straight to the environment.
pub fn install(overlay: Overlay) {
    let value = (!overlay.is_empty()).then(|| Arc::new(overlay));
    *INSTALLED
        .write()
        .unwrap_or_else(|poison| poison.into_inner()) = value;
}

/// The installed overlay, if any.
pub fn installed() -> Option<Arc<Overlay>> {
    INSTALLED
        .read()
        .unwrap_or_else(|poison| poison.into_inner())
        .clone()
}

thread_local! {
    static SCOPED: RefCell<Option<Arc<Overlay>>> = const { RefCell::new(None) };
}

/// Run `f` with every [`var_os`] on this thread answering from `overlay` instead of the
/// installed one. Other threads, and this thread after `f` returns (or panics), are unaffected.
pub fn with_scoped<R>(overlay: Arc<Overlay>, f: impl FnOnce() -> R) -> R {
    struct Restore(Option<Arc<Overlay>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            let previous = self.0.take();
            SCOPED.with(|scoped| *scoped.borrow_mut() = previous);
        }
    }
    let _restore = Restore(SCOPED.with(|scoped| scoped.borrow_mut().replace(overlay)));
    f()
}

/// [`std::env::var_os`] through the scoped overlay, else the installed one.
pub fn var_os(name: &str) -> Option<OsString> {
    if let Some(overlay) = SCOPED.with(|scoped| scoped.borrow().clone()) {
        return overlay.lookup(name, |name| std::env::var_os(name));
    }
    match installed() {
        Some(overlay) => overlay.lookup(name, |name| std::env::var_os(name)),
        None => std::env::var_os(name),
    }
}

/// [`std::env::var`] through [`var_os`]: the scoped overlay, else the installed one.
pub fn var(name: &str) -> Result<String, std::env::VarError> {
    match var_os(name) {
        Some(value) => value.into_string().map_err(std::env::VarError::NotUnicode),
        None => Err(std::env::VarError::NotPresent),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn overlay() -> Overlay {
        let mut overlay = Overlay::default();
        overlay.above.insert("A".into(), Some("cli".into()));
        overlay.above.insert("OFF".into(), None);
        overlay.below.insert("A".into(), Some("file".into()));
        overlay.below.insert("B".into(), Some("file".into()));
        overlay.below.insert("C".into(), None);
        overlay
    }

    #[test]
    fn layers_rank_around_the_environment() {
        let overlay = overlay();
        fn env(value: Option<&'static str>) -> impl FnOnce(&str) -> Option<OsString> {
            move |_| value.map(OsString::from)
        }
        assert_eq!(overlay.lookup("A", env(Some("env"))), Some("cli".into()));
        assert_eq!(overlay.lookup("B", env(Some("env"))), Some("env".into()));
        assert_eq!(overlay.lookup("B", env(None)), Some("file".into()));
        assert_eq!(overlay.lookup("C", env(None)), None);
        assert_eq!(overlay.lookup("OFF", env(Some("1"))), None);
        assert_eq!(overlay.lookup("D", env(None)), None);
        assert_eq!(overlay.lookup("D", env(Some("env"))), Some("env".into()));
    }

    #[test]
    fn a_scoped_overlay_answers_only_inside_the_call() {
        let name = "OUTPACE_CONFIG_ENV_SCOPED_TEST";
        let mut overlay = Overlay::default();
        overlay.above.insert(name.into(), Some("scoped".into()));
        assert_eq!(var_os(name), None);
        let inside = with_scoped(Arc::new(overlay), || {
            let here = var_os(name);
            let other = std::thread::spawn(move || var_os(name)).join().unwrap();
            (here, other)
        });
        assert_eq!(inside, (Some("scoped".into()), None));
        assert_eq!(var_os(name), None);
    }
}
