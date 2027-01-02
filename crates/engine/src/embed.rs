//! Run the engine inside another program's process (the `engine-ffi` shared library).
//!
//! The daemon owns its process: it handles signals, reads its arguments and exits. An embedded
//! engine does none of that. It starts on a thread of its own, reports errors to its caller, and
//! stops through [`Engine::stop`] with the same draining and cleanup as the daemon.

use crate::props::layers::{ConfigChoice, Options};
use std::path::PathBuf;
use std::sync::mpsc;
use std::sync::Mutex;
use std::time::Duration;

/// How long a stop waits for open HTTP requests. The host waits in [`Engine::stop`], often while it
/// exits itself, so a client must not decide how long that takes.
const HTTP_DRAIN: Duration = Duration::from_secs(3);

/// How long a stop waits for blocking work that is still running after serving has ended.
const RUNTIME_SHUTDOWN: Duration = Duration::from_secs(5);

/// What the first start gave the settings that last as long as the process.
static PROCESS_SETTINGS: Mutex<Option<ProcessSettings>> = Mutex::new(None);

/// A running engine. Dropping it asks the engine to stop without waiting.
pub struct Engine {
    stop: tokio::sync::oneshot::Sender<()>,
    thread: std::thread::JoinHandle<Result<(), String>>,
}

impl Engine {
    /// Start the engine and wait until its listeners are bound. `config` names a config file;
    /// without one, none is read. `settings` are `path=value` pairs as for `--set`, and outrank
    /// the file and the `OUTPACE_*` environment.
    pub fn start(config: Option<PathBuf>, settings: Vec<String>) -> Result<Self, String> {
        let options = Options::new(
            config.map_or(ConfigChoice::Disabled, ConfigChoice::Path),
            settings,
        );
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let (ready, started) = mpsc::channel();
        let thread = std::thread::Builder::new()
            .name("outpace".into())
            .spawn(move || {
                let result = run(&options, stopped, ready).map_err(|error| error.to_string());
                match &result {
                    Ok(()) => crate::alog!("[embed] stopped"),
                    Err(error) => crate::alog!("[embed] stopped: {error}"),
                }
                result
            })
            .map_err(|error| format!("cannot start the engine thread: {error}"))?;
        match started.recv() {
            Ok(()) => Ok(Self { stop, thread }),
            // The thread ended before it was ready, and dropped the sender.
            Err(_) => Err(join(thread)
                .err()
                .unwrap_or_else(|| "the engine stopped during startup".into())),
        }
    }

    /// False once the engine has ended by itself; [`Self::stop`] then says why.
    pub fn is_running(&self) -> bool {
        !self.thread.is_finished()
    }

    /// Stop the engine and wait for its cleanup.
    pub fn stop(self) -> Result<(), String> {
        let _ = self.stop.send(());
        join(self.thread)
    }
}

fn join(thread: std::thread::JoinHandle<Result<(), String>>) -> Result<(), String> {
    thread
        .join()
        .unwrap_or_else(|_| Err("the engine panicked; see its log".into()))
}

fn run(
    options: &Options,
    stopped: tokio::sync::oneshot::Receiver<()>,
    ready: mpsc::Sender<()>,
) -> Result<(), Box<dyn std::error::Error>> {
    block_sigpipe();
    crate::props::layers::load(options)?.install();
    let config = crate::runtime::config_from_env()?;
    ProcessSettings::of(&config).check()?;
    crate::runtime::reset_process_policy(&config);
    crate::props::layers::log_installed();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(async move {
        let peers = crate::runtime::bootstrap_peers_from_env();
        let mut engine = crate::runtime::build_runtime(config, peers).await?;
        engine.http_drain_limit = Some(HTTP_DRAIN);
        crate::runtime::serve_http_with_shutdown(
            engine,
            async move {
                // A dropped sender is a stop too.
                let _ = stopped.await;
                crate::alog!("[embed] stop requested; draining HTTP connections");
            },
            move || {
                crate::alog!("[embed] outpace {} started", env!("CARGO_PKG_VERSION"));
                let _ = ready.send(());
            },
        )
        .await
    });
    runtime.shutdown_timeout(RUNTIME_SHUTDOWN);
    result
}

/// Keep a write to a closed connection from ending the host process. A Rust program ignores
/// `SIGPIPE`, but a library must not change that for its host, so only this thread blocks it, and
/// the runtime's threads, which it starts, inherit that.
fn block_sigpipe() {
    #[cfg(unix)]
    // SAFETY: `set` is initialised by sigemptyset before use, and only this thread's mask changes.
    unsafe {
        let mut set = std::mem::MaybeUninit::<libc::sigset_t>::uninit();
        libc::sigemptyset(set.as_mut_ptr());
        libc::sigaddset(set.as_mut_ptr(), libc::SIGPIPE);
        libc::pthread_sigmask(libc::SIG_BLOCK, set.as_ptr(), std::ptr::null_mut());
    }
}

/// The settings the engine installs once per process. A later start with other values would
/// silently keep the first ones, and with them connect without the proxy that was asked for, so
/// it is refused.
#[derive(Clone, PartialEq, Eq)]
struct ProcessSettings {
    proxy: net::proxy::ProxySettings,
    identity: crate::config::AcestreamIdentitySettings,
}

impl ProcessSettings {
    fn of(config: &crate::config::Config) -> Self {
        Self {
            proxy: config.proxy.clone(),
            identity: config.acestream_identity.clone(),
        }
    }

    fn check(self) -> Result<(), &'static str> {
        let mut first = PROCESS_SETTINGS
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if *first.get_or_insert_with(|| self.clone()) == self {
            Ok(())
        } else {
            Err("proxy.* and identity.acestream.* cannot change until the host process restarts")
        }
    }
}
