//! Direct-binary process boundary. Callers must keep this supervisor in the manager's
//! cleanup tracker: dropping a caller future is not an asynchronous reap operation.
use crate::hls::{GenerationId, HlsFailure, HlsPackager, HlsStatus};
use futures::FutureExt;
use media::audio::{AudioCodec, TransportLayout};
use std::panic::AssertUnwindSafe;
use std::process::Stdio;
use std::sync::Arc;
#[cfg(test)]
use std::sync::Mutex;
use std::time::Duration;
use tokio::process::Command;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

#[cfg(test)]
#[allow(dead_code)]
#[path = "../../tests/support/hls_audio.rs"]
pub(crate) mod test_fixtures;

const STDOUT_READ: usize = 32_768;
const STDERR_TAIL: usize = 8_192;
const TS: usize = 188;
const STALL: Duration = Duration::from_secs(45);

pub(super) async fn cancelled(cancel: &mut watch::Receiver<bool>) {
    loop {
        if *cancel.borrow_and_update() {
            return;
        }
        if cancel.changed().await.is_err() {
            return;
        }
    }
}

// These hooks are compiled only when this source is included by the integration
// harness. The shipped library exposes no executable override or fault options.
#[derive(Clone, Default)]
struct Observer {
    #[cfg(test)]
    counters: Arc<Mutex<TestCounters>>,
    #[cfg(test)]
    fault: TestFault,
    #[cfg(test)]
    harness_prefix: bool,
}
#[cfg(test)]
#[derive(Default, Debug, Clone)]
struct TestCounters {
    children_started: usize,
    children_reaped: usize,
    pumps_started: usize,
    pumps_joined: usize,
    active_tasks: usize,
    max_task_count: usize,
    max_stdout_read: usize,
    max_framing: usize,
    max_stderr_tail: usize,
    stderr_bytes_read: usize,
    stdout_bytes_read: usize,
    harness_prefix_seen: usize,
    max_input_bytes: usize,
    writes_started: usize,
    writes_completed: usize,
    stdin_write_waits: usize,
    input_recv_waits: usize,
    stdout_read_waits: usize,
    stderr_read_waits: usize,
    valid_packets: usize,
    accounting_window_output_events: usize,
    output_packets_received: usize,
    capacity_waits: usize,
    cancel_observed: usize,
    kill_requested: usize,
}
#[cfg(test)]
#[derive(Clone, Copy, Default, PartialEq)]
enum TestFault {
    #[default]
    None,
    StdinError,
    StdoutError,
    StderrError,
    StdinPanic,
    StdoutPanic,
    StderrPanic,
    OutputFeedPanic,
    OutputBetweenWriteAndAccounting,
}
macro_rules! observe {
    ($observer:expr, $c:ident, $body:block) => {{
        #[cfg(test)]
        {
            let mut $c = $observer.counters.lock().unwrap();
            $body
        }
        #[cfg(not(test))]
        {
            let _ = &$observer;
        }
    }};
}

// The fault harness also loads this file with #[path], which otherwise
// resolves child modules relative to hls_audio/ instead of hls_audio/process/.
#[path = "process/budget.rs"]
mod budget;
#[path = "process/command.rs"]
mod command;
#[path = "process/preflight.rs"]
mod preflight;
#[path = "process/progress.rs"]
mod progress;
#[path = "process/pumps.rs"]
mod pumps;
#[path = "process/smoke.rs"]
mod smoke;
#[path = "process/validator.rs"]
mod validator;

pub use budget::{BudgetedInput, ChildAdmission, InputBudget, INPUT_BYTES};
pub use command::{build_command, PreparedNormalizer};
pub use preflight::{preflight, HlsPreflightError};
use progress::Progress;
use pumps::{stderr_pump, stdin_pump, stdout_pump};

/// On any live termination (even exit 0), fence media before closing pipes and
/// await child reap before releasing admission. Must run under CleanupTracker.
#[allow(clippy::too_many_arguments)]
pub async fn run_child(
    prepared: PreparedNormalizer,
    layout: TransportLayout,
    generation: GenerationId,
    media: Arc<HlsPackager>,
    input: mpsc::Receiver<BudgetedInput>,
    cancel: watch::Receiver<bool>,
    deadline: Instant,
) -> Result<(), HlsFailure> {
    run_target_child(
        prepared,
        layout,
        HlsOutput { generation, media },
        input,
        cancel,
        deadline,
    )
    .await
}

pub(super) async fn run_target_child<O: ProcessOutput>(
    prepared: PreparedNormalizer,
    layout: TransportLayout,
    output: O,
    input: mpsc::Receiver<BudgetedInput>,
    cancel: watch::Receiver<bool>,
    deadline: Instant,
) -> Result<(), HlsFailure> {
    if !valid_source(&layout) {
        output.fail(HlsFailure::Unsupported);
        return Err(HlsFailure::Unsupported);
    }
    #[cfg(test)]
    let (command, observer) = test_support::command_for(&prepared)
        .unwrap_or_else(|| (build_command(&prepared, &layout), Observer::default()));
    #[cfg(not(test))]
    let command = build_command(&prepared, &layout);
    #[cfg(not(test))]
    let observer = Observer::default();
    run_output_command(command, layout, output, input, cancel, deadline, observer).await
}

pub(super) fn needs_transcode(codec: AudioCodec) -> bool {
    matches!(
        codec,
        AudioCodec::Ac3 | AudioCodec::Eac3 | AudioCodec::MpegAudio | AudioCodec::LatmAac
    )
}

fn valid_source(layout: &TransportLayout) -> bool {
    let elementary = |pid| (32..8191).contains(&pid);
    layout.program_id != 0
        && elementary(layout.video_pid)
        && elementary(layout.pmt_pid)
        && elementary(layout.pcr_pid)
        && layout.video_pid != layout.pmt_pid
        && matches!(layout.video_type, 0x02 | 0x1b | 0x24)
        && layout.audio.as_ref().is_some_and(|a| {
            elementary(a.pid)
                && a.pid != layout.video_pid
                && a.pid != layout.pmt_pid
                && needs_transcode(a.codec)
        })
}

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
async fn run_command(
    command: Command,
    layout: TransportLayout,
    generation: GenerationId,
    media: Arc<HlsPackager>,
    input: mpsc::Receiver<BudgetedInput>,
    cancel: watch::Receiver<bool>,
    deadline: Instant,
    observer: Observer,
) -> Result<(), HlsFailure> {
    run_output_command(
        command,
        layout,
        HlsOutput { generation, media },
        input,
        cancel,
        deadline,
        observer,
    )
    .await
}

async fn run_output_command<O: ProcessOutput>(
    mut command: Command,
    layout: TransportLayout,
    output: O,
    input: mpsc::Receiver<BudgetedInput>,
    mut cancel: watch::Receiver<bool>,
    deadline: Instant,
    observer: Observer,
) -> Result<(), HlsFailure> {
    if *cancel.borrow() {
        return Ok(());
    }
    let permit = match ChildAdmission::global().try_acquire() {
        Ok(p) => p,
        Err(e) => {
            output.fail(e);
            return Err(e);
        }
    };
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(_) => {
            output.fail(HlsFailure::Pipe);
            return Err(HlsFailure::Pipe);
        }
    };
    observe!(observer, c, {
        c.children_started += 1;
        c.active_tasks += 1;
        c.max_task_count = c.max_task_count.max(c.active_tasks);
    });
    let progress = Arc::new(Progress::default());
    *progress.publishing.lock().unwrap() = true;
    let (pump_cancel, pump_rx) = watch::channel(false);
    let mut pumps = JoinSet::new();
    // Piped handles are guaranteed by our command setup. Still route any missing
    // handle through the same cleanup path, never an early post-spawn return.
    let handles = (child.stdin.take(), child.stdout.take(), child.stderr.take());
    // A pump panic is a JoinError; a supervisor panic must reach the same reap
    // path as well. In particular, publication can be poisoned by a failed feed.
    let outcome = AssertUnwindSafe(async {
    let mut result = Err(HlsFailure::Pipe);
    if let (Some(stdin), Some(stdout), Some(stderr)) = handles {
        pumps.spawn(stdin_pump(
            stdin,
            input,
            pump_rx.clone(),
            progress.clone(),
            observer.clone(),
        ));
        pumps.spawn(stdout_pump(
            stdout,
            layout,
            output.clone(),
            pump_rx.clone(),
            progress.clone(),
            observer.clone(),
        ));
        pumps.spawn(stderr_pump(stderr, pump_rx, observer.clone()));
        observe!(observer, c, {
            c.pumps_started += 3;
            c.active_tasks += 3;
            c.max_task_count = c.max_task_count.max(c.active_tasks);
        });
        loop {
            // Register first so activity between computing the deadline and select
            // cannot leave the supervisor asleep on an obsolete timer.
            let changed = progress.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            // Sample before state() so a deadline crossed during that call
            // gets another readiness check on the next timer wake.
            let now = Instant::now();
            let status = output.state();
            let ready = status == HlsStatus::Ready;
            if let HlsStatus::Failed(e) = status {
                result = Err(e);
                break;
            }
            if status == HlsStatus::Stopped {
                result = Ok(());
                break;
            }
            let next = if ready {
                progress.clock.lock().unwrap().deadline()
            } else {
                Some(deadline)
            };
            if next.is_some_and(|d| now >= d) {
                result = Err(if ready {
                    HlsFailure::OutputStall
                } else {
                    HlsFailure::Deadline
                });
                break;
            }
            let timer = async {
                match next {
                    Some(d) => tokio::time::sleep_until(d).await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                biased;
                _ = cancelled(&mut cancel) => {
                    observe!(observer, c, { c.cancel_observed += 1; });
                    result = Ok(()); break;
                }
                _ = timer => {},
                _ = &mut changed => {},
                status = child.wait() => { let _ = status; result = Err(HlsFailure::ChildExit); break; }
                pump = pumps.join_next() => {
                    observe!(observer, c, { c.pumps_joined += 1; c.active_tasks -= 1; });
                    result = match pump { Some(Ok(Err(e))) => Err(e), _ => Err(HlsFailure::Pump) };
                    break;
                }
            }
        }
    }
    result
    }).catch_unwind().await;
    let mut result = outcome.unwrap_or(Err(HlsFailure::Pump));
    // Fence even if a pump panicked with this guard held. Poison must not abort
    // teardown or release admission before the child has been reaped.
    *progress
        .publishing
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = false;
    if let Err(e) = result {
        if std::panic::catch_unwind(AssertUnwindSafe(|| output.fail(e))).is_err() {
            result = Err(HlsFailure::Pump);
        }
    }
    pump_cancel.send_replace(true);
    // Abort writer immediately to close stdin even if a write is blocked. The
    // JoinSet remains owned; all aborted pumps are joined below after child wait.
    pumps.abort_all();
    let waited = tokio::time::timeout(Duration::from_secs(1), child.wait()).await;
    if !matches!(waited, Ok(Ok(_))) {
        observe!(observer, c, {
            c.kill_requested += 1;
        });
        let _ = child.start_kill();
        // Only a successful wait confirms reap. Neither a failed kill request nor
        // a wait error permits releasing admission. OS cleanup has no portable
        // completion bound; retry transient errors without spinning.
        while child.wait().await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    observe!(observer, c, {
        c.children_reaped += 1;
    });
    while pumps.join_next().await.is_some() {
        observe!(observer, c, {
            c.pumps_joined += 1;
            c.active_tasks -= 1;
        });
    }
    observe!(observer, c, {
        c.active_tasks -= 1;
    });
    drop(permit);
    result
}

/// At most cached PAT, PMT and one opening packet. Own these bytes so an
/// output adapter can await capacity after validation without borrowing state.
pub(crate) struct AcceptedBatch {
    pub(crate) packets: [[u8; TS]; 3],
    pub(crate) len: usize,
}
impl AcceptedBatch {
    pub(crate) fn iter(&self) -> impl Iterator<Item = &[u8; TS]> {
        self.packets[..self.len].iter()
    }
}

/// Reserve outside publication fencing; publishing with the owned reservation
/// is synchronous. Implementations cannot hold a publication mutex while waiting.
pub(crate) trait ProcessOutput: Clone + Send + Sync + 'static {
    type Reservation: Send;
    fn state(&self) -> crate::audio_normalize::State;
    fn fail(&self, reason: crate::audio_normalize::Failure);
    fn reserve(
        &self,
    ) -> impl std::future::Future<Output = Result<Self::Reservation, HlsFailure>> + Send;
    fn reserve_batch(
        &self,
        _batch: &AcceptedBatch,
    ) -> impl std::future::Future<Output = Result<Self::Reservation, HlsFailure>> + Send {
        self.reserve()
    }
    fn publish(&self, reservation: Self::Reservation, batch: AcceptedBatch);
    /// Buffered sinks publish reserved bytes before an input wait or EOF. This
    /// remains synchronous under the publication fence; stateless sinks do nothing.
    fn flush_pending(&self) {}
}

#[derive(Clone)]
pub(crate) struct HlsOutput {
    pub(super) generation: GenerationId,
    pub(super) media: Arc<HlsPackager>,
}
impl ProcessOutput for HlsOutput {
    type Reservation = ();
    fn state(&self) -> crate::audio_normalize::State {
        self.media.status()
    }
    fn fail(&self, reason: crate::audio_normalize::Failure) {
        self.media.fail_generation(self.generation, reason);
    }
    fn reserve(&self) -> impl std::future::Future<Output = Result<(), HlsFailure>> + Send {
        std::future::ready(Ok(()))
    }
    fn publish(&self, (): (), batch: AcceptedBatch) {
        for bytes in batch.iter() {
            self.media.feed_generation(self.generation, bytes);
        }
    }
}

#[cfg(test)]
pub(crate) async fn test_output_pump<R: tokio::io::AsyncRead + Unpin, O: ProcessOutput>(
    bytes: R,
    layout: TransportLayout,
    output: O,
) -> Result<(), HlsFailure> {
    let progress = Arc::new(Progress::default());
    *progress.publishing.lock().unwrap() = true;
    let (_cancel, cancel) = watch::channel(false);
    stdout_pump(bytes, layout, output, cancel, progress, Observer::default()).await
}

/// Integration-only adapter. It calls the same supervisor and pumps used by production;
/// only the executable, counters, fault injection, and fixture prefix are supplied by tests.
#[cfg(test)]
#[allow(dead_code)]
#[path = "process/test_support.rs"]
pub(crate) mod test_support;

#[cfg(test)]
pub(super) fn test_smoke_input() -> (Vec<u8>, TransportLayout) {
    smoke::smoke_input()
}

#[cfg(test)]
#[path = "process/accepted_batch_tests.rs"]
mod accepted_batch_tests;
#[cfg(test)]
#[path = "process/capacity_wait_tests.rs"]
mod capacity_wait_tests;
#[cfg(test)]
#[path = "process/executable_resolution_tests.rs"]
mod executable_resolution_tests;
#[cfg(test)]
#[path = "process/output_boundary_tests.rs"]
mod output_boundary_tests;
#[cfg(test)]
#[path = "process/task4_preflight_tests.rs"]
mod task4_preflight_tests;
