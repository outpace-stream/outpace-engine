//! Finite executable checks, capability probes and smoke validation.

use super::smoke::smoke_input;
#[cfg(test)]
use super::test_support;
use super::validator::OutputValidator;
use super::{build_command, cancelled, PreparedNormalizer, STDERR_TAIL, STDOUT_READ, TS};
use futures::FutureExt;
use media::audio::TransportLayout;
use media::mpegts::ts_pid;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Instant;

#[cfg(test)]
static PROBE_TEST_COUNTS: (
    std::sync::atomic::AtomicUsize,
    std::sync::atomic::AtomicUsize,
    std::sync::atomic::AtomicUsize,
    std::sync::atomic::AtomicUsize,
) = (
    std::sync::atomic::AtomicUsize::new(0),
    std::sync::atomic::AtomicUsize::new(0),
    std::sync::atomic::AtomicUsize::new(0),
    std::sync::atomic::AtomicUsize::new(0),
);

/// Public failures contain only fixed categories, never executable paths or output.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HlsPreflightError {
    Configuration,
    Executable,
    Capability(&'static str),
    Timeout,
    Capture,
    Process,
    Smoke,
    Cancelled,
}
impl std::fmt::Display for HlsPreflightError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "audio normalization preflight: {self:?}")
    }
}
impl std::error::Error for HlsPreflightError {}

/// A dropped startup caller signals the runtime-owned preflight supervisor; it
/// never drops a live Child future. Normal success/error awaits its full cleanup.
pub async fn preflight(
    config: &crate::config::HlsAudioConfig,
) -> Result<Option<PreparedNormalizer>, HlsPreflightError> {
    if !config.normalize {
        return Ok(None);
    }
    config
        .validate()
        .map_err(|_| HlsPreflightError::Configuration)?;
    let deadline = Instant::now() + Duration::from_secs(10);
    let path = config.ffmpeg_path.clone();
    let (cancel, rx) = watch::channel(false);
    struct CancelOnDrop(watch::Sender<bool>);
    impl Drop for CancelOnDrop {
        fn drop(&mut self) {
            self.0.send_replace(true);
        }
    }
    let guard = CancelOnDrop(cancel);
    let task = tokio::spawn(async move {
        let prepared = PreparedNormalizer {
            executable: resolve_executable(&path)?,
        };
        preflight_prepared(&prepared, rx, deadline).await?;
        Ok(Some(prepared))
    });
    let result = task.await.map_err(|_| HlsPreflightError::Process)?;
    drop(guard);
    result
}
pub(super) fn resolve_executable(path: &std::path::Path) -> Result<PathBuf, HlsPreflightError> {
    resolve_executable_with(path, std::env::var_os("PATH").as_deref(), cfg!(windows))
        .and_then(|p| p.canonicalize().ok())
        .ok_or(HlsPreflightError::Executable)
}

// Keep filename resolution separate from PATH acquisition so platform naming
// rules do not introduce implicit application, system, or current-dir searches.
pub(super) fn resolve_executable_with(
    path: &std::path::Path,
    search_path: Option<&std::ffi::OsStr>,
    windows: bool,
) -> Option<PathBuf> {
    fn executable(path: &std::path::Path) -> bool {
        let Ok(metadata) = path.metadata() else {
            return false;
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
        }
        #[cfg(not(unix))]
        {
            metadata.is_file()
        }
    }
    let bare = path.components().count() == 1 && !path.is_absolute();
    if bare {
        let mut name = path.as_os_str().to_os_string();
        // Like Command on Windows, bare names containing a dot are exact;
        // otherwise only the native .exe suffix is searched (never PATHEXT).
        if windows && !name.as_encoded_bytes().contains(&b'.') {
            name.push(".exe");
        }
        search_path.and_then(|paths| {
            std::env::split_paths(paths)
                .filter(|p| !windows || !p.as_os_str().is_empty())
                .map(|p| p.join(&name))
                .find(|p| executable(p))
        })
    } else {
        let has_exe_suffix = path
            .as_os_str()
            .as_encoded_bytes()
            .get(path.as_os_str().len().saturating_sub(4)..)
            .is_some_and(|suffix| suffix.eq_ignore_ascii_case(b".exe"));
        if windows && !has_exe_suffix {
            // Explicit paths try an appended .exe first, even when another
            // extension is present, then fall back to the supplied path.
            let mut suffixed = path.as_os_str().to_os_string();
            suffixed.push(".exe");
            let candidate = PathBuf::from(suffixed);
            if executable(&candidate) {
                return Some(candidate);
            }
        }
        executable(path).then(|| path.to_path_buf())
    }
}

pub(super) async fn preflight_prepared(
    prepared: &PreparedNormalizer,
    mut cancel: watch::Receiver<bool>,
    deadline: Instant,
) -> Result<(), HlsPreflightError> {
    let probes: &[(&str, &[&str])] = &[
        ("-demuxers", &["mpegts"]),
        ("-muxers", &["mpegts"]),
        ("-encoders", &["aac"]),
        ("-decoders", &["mp2", "mp3", "ac3"]),
        ("-protocols", &["pipe"]),
    ];
    for (argument, required) in probes {
        let mut command = Command::new(&prepared.executable);
        command.args(["-hide_banner", argument]);
        #[cfg(test)]
        if let Some(fake) = test_support::probe_command_for(prepared, &["-hide_banner", argument]) {
            command = fake;
        }
        let capture = probe(command, Vec::new(), &mut cancel, deadline).await?;
        let output =
            std::str::from_utf8(&capture).map_err(|_| HlsPreflightError::Capability("listing"))?;
        for capability in *required {
            let present = if *argument == "-protocols" {
                output.lines().any(|l| l.trim() == *capability)
            } else {
                output.lines().any(|l| {
                    l.split_whitespace()
                        .nth(1)
                        .is_some_and(|names| names.split(',').any(|n| n == *capability))
                })
            };
            if !present {
                return Err(HlsPreflightError::Capability(capability));
            }
        }
    }
    let (input, layout) = smoke_input();
    #[cfg(test)]
    let smoke_command = test_support::probe_command_for(prepared, &[])
        .unwrap_or_else(|| build_command(prepared, &layout));
    #[cfg(not(test))]
    let smoke_command = build_command(prepared, &layout);
    let output = probe(smoke_command, input, &mut cancel, deadline).await?;
    validate_smoke(&output, layout)
}
fn validate_smoke(output: &[u8], layout: TransportLayout) -> Result<(), HlsPreflightError> {
    if output.is_empty() || !output.len().is_multiple_of(TS) {
        return Err(HlsPreflightError::Smoke);
    }
    let mut validator = OutputValidator::new(layout);
    let mut audio = false;
    for packet in output.as_chunks::<TS>().0 {
        validator
            .packet_batch(packet)
            .map_err(|_| HlsPreflightError::Smoke)?;
        if ts_pid(packet) == 257 && packet[3] & 0x10 != 0 {
            let start = if packet[3] & 0x20 != 0 {
                5 + packet[4] as usize
            } else {
                4
            };
            let payload = &packet[start..];
            // The smoke must carry an actual AAC ADTS frame, not just output PSI.
            audio |= payload
                .windows(2)
                .any(|w| w[0] == 0xff && w[1] & 0xf6 == 0xf0);
        }
    }
    if !validator.opened || !audio {
        return Err(HlsPreflightError::Smoke);
    }
    Ok(())
}

const PROBE_CAPTURE: usize = 256 * 1024;
/// Exactly three owned pumps, fixed reads and bounded capture. Finite preflight
/// exit is expected; streaming run_child deliberately treats the same exit as fatal.
pub(super) async fn probe(
    mut command: Command,
    input: Vec<u8>,
    cancel: &mut watch::Receiver<bool>,
    aggregate: Instant,
) -> Result<Vec<u8>, HlsPreflightError> {
    if *cancel.borrow() {
        return Err(HlsPreflightError::Cancelled);
    }
    let deadline = aggregate.min(Instant::now() + Duration::from_secs(5));
    if Instant::now() >= deadline {
        return Err(HlsPreflightError::Timeout);
    }
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = command.spawn().map_err(|_| HlsPreflightError::Executable)?;
    #[cfg(test)]
    PROBE_TEST_COUNTS
        .0
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let handles = (child.stdin.take(), child.stdout.take(), child.stderr.take());
    let mut pumps = JoinSet::new();
    let result = AssertUnwindSafe(async {
        let (Some(mut stdin),Some(mut stdout),Some(mut stderr)) = handles else { return Err(HlsPreflightError::Process); };
        let mut stdin_cancel = cancel.clone();
        let mut stdout_cancel = cancel.clone();
        let mut stderr_cancel = cancel.clone();
        pumps.spawn(async move {
            tokio::select! { biased;
                _ = cancelled(&mut stdin_cancel) => return Err(HlsPreflightError::Cancelled),
                result = stdin.write_all(&input) => result.map_err(|_|HlsPreflightError::Process)?,
            }
            drop(stdin);
            Ok(None)
        });
        pumps.spawn(async move {
            let mut output = Vec::with_capacity(PROBE_CAPTURE); let mut read = [0;STDOUT_READ];
            loop { let n = tokio::select! { biased;
                _ = cancelled(&mut stdout_cancel) => return Err(HlsPreflightError::Cancelled),
                result = stdout.read(&mut read) => result.map_err(|_|HlsPreflightError::Process)?,
            };
                if n == 0 { return Ok(Some(output)); }
                if n > PROBE_CAPTURE-output.len() { return Err(HlsPreflightError::Capture); }
                output.extend_from_slice(&read[..n]);
            }
        });
        #[cfg(test)]
        PROBE_TEST_COUNTS.2.fetch_add(3, std::sync::atomic::Ordering::SeqCst);
        pumps.spawn(async move {
            let mut read = [0;4096]; let mut tail = [0;STDERR_TAIL]; let mut len = 0;
            loop { let n = tokio::select! { biased;
                _ = cancelled(&mut stderr_cancel) => return Err(HlsPreflightError::Cancelled),
                result = stderr.read(&mut read) => result.map_err(|_|HlsPreflightError::Process)?,
            };
                if n == 0 { return Ok(None); }
                let keep = len.min(STDERR_TAIL-n); tail.copy_within(len-keep..len,0);
                tail[keep..keep+n].copy_from_slice(&read[..n]); len=keep+n;
            }
        });
        let mut status = None; let mut output = None;
        while status.is_none() || !pumps.is_empty() {
            tokio::select! { biased;
                _ = cancelled(cancel) => return Err(HlsPreflightError::Cancelled),
                _ = tokio::time::sleep_until(deadline) => return Err(HlsPreflightError::Timeout),
                exit = child.wait(), if status.is_none() => {
                    let exit = exit.map_err(|_|HlsPreflightError::Process)?;
                    if !exit.success() { return Err(HlsPreflightError::Process); }
                    status = Some(exit);
                }
                pump = pumps.join_next(), if !pumps.is_empty() => {
                    if let Some(bytes) = pump.ok_or(HlsPreflightError::Process)?.map_err(|_|HlsPreflightError::Process)?? { output=Some(bytes); }
                }
            }
        }
        output.ok_or(HlsPreflightError::Process)
    }).catch_unwind().await.unwrap_or(Err(HlsPreflightError::Process));
    pumps.abort_all();
    if !matches!(
        tokio::time::timeout(Duration::from_secs(1), child.wait()).await,
        Ok(Ok(_))
    ) {
        let _ = child.start_kill();
        while child.wait().await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    while pumps.join_next().await.is_some() {}
    #[cfg(test)]
    {
        PROBE_TEST_COUNTS
            .1
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        PROBE_TEST_COUNTS
            .3
            .fetch_add(3, std::sync::atomic::Ordering::SeqCst);
    }
    result
}

#[cfg(test)]
pub(super) fn probe_test_counts() -> (usize, usize, usize, usize) {
    use std::sync::atomic::Ordering::SeqCst;
    (
        PROBE_TEST_COUNTS.0.load(SeqCst),
        PROBE_TEST_COUNTS.1.load(SeqCst),
        PROBE_TEST_COUNTS.2.load(SeqCst),
        PROBE_TEST_COUNTS.3.load(SeqCst),
    )
}

#[cfg(test)]
pub(super) fn reset_probe_test_counts() {
    use std::sync::atomic::Ordering::SeqCst;
    for count in [
        &PROBE_TEST_COUNTS.0,
        &PROBE_TEST_COUNTS.1,
        &PROBE_TEST_COUNTS.2,
        &PROBE_TEST_COUNTS.3,
    ] {
        count.store(0, SeqCst);
    }
}
