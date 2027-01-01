use super::progress::StallClock;
use super::validator::{output_section, OutputValidator};
use super::*;
use media::mpegts::ts_pid;
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::{Command as StdCommand, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use tokio::io::AsyncWriteExt;

type FakeFactory = Mutex<HashMap<PathBuf, (ChildMode, Arc<Mutex<TestCounters>>)>>;
static FACTORIES: OnceLock<FakeFactory> = OnceLock::new();
static FACTORY_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChildMode {
    ExitZero,
    ExitFailure,
    RefuseStdin,
    BlockStdin,
    NoStdout,
    PartialStdout,
    MalformedStdout,
    StderrFlood,
    EchoValidTs,
    ReadyThenStall,
    ValidOutputFlood,
    EchoReadyIdle,
    StdoutFlood,
    CapabilityListing,
}
#[derive(Clone, Copy, Debug)]
pub enum PumpFault {
    StdinError,
    StdoutError,
    StderrError,
    StdinPanic,
    StdoutPanic,
    StderrPanic,
}
#[derive(Clone, Copy, Debug)]
pub enum PendingIo {
    StdinWrite,
    StdoutRead,
    StderrRead,
    InputReceive,
}

#[derive(Clone)]
pub struct Counters(Arc<Mutex<TestCounters>>);
static PROCESS_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
pub async fn process_test_lock() -> tokio::sync::MutexGuard<'static, ()> {
    PROCESS_TEST_LOCK.lock().await
}
impl Default for Counters {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(TestCounters::default())))
    }
}
#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    pub children_started: usize,
    pub children_reaped: usize,
    pub active_tasks: usize,
    pub pumps_started: usize,
    pub pumps_joined: usize,
    pub max_task_count: usize,
    pub max_stdout_read: usize,
    pub max_stderr_tail: usize,
    pub max_ts_framing_stage: usize,
    pub stderr_bytes_read: usize,
    pub stdout_bytes_read: usize,
    pub harness_prefix_seen: usize,
    pub cancel_observed: usize,
    pub max_input_bytes: usize,
    pub writes_started: usize,
    pub writes_completed: usize,
    pub valid_packets: usize,
    pub accounting_window_output_events: usize,
    pub output_packets_received: usize,
    pub capacity_waits: usize,
    pub kill_requested: usize,
    pub stdin_write_waits: usize,
    pub input_recv_waits: usize,
    pub stdout_read_waits: usize,
    pub stderr_read_waits: usize,
}
impl Counters {
    pub fn observe_budget(&self, budget: &InputBudget) {
        let mut c = self.0.lock().unwrap();
        c.max_input_bytes = c.max_input_bytes.max(budget.charged());
    }
    pub fn snapshot(&self) -> Snapshot {
        let c = self.0.lock().unwrap();
        Snapshot {
            children_started: c.children_started,
            children_reaped: c.children_reaped,
            active_tasks: c.active_tasks,
            pumps_started: c.pumps_started,
            pumps_joined: c.pumps_joined,
            max_task_count: c.max_task_count,
            max_stdout_read: c.max_stdout_read,
            max_stderr_tail: c.max_stderr_tail,
            max_ts_framing_stage: c.max_framing,
            stderr_bytes_read: c.stderr_bytes_read,
            stdout_bytes_read: c.stdout_bytes_read,
            harness_prefix_seen: c.harness_prefix_seen,
            cancel_observed: c.cancel_observed,
            max_input_bytes: c.max_input_bytes,
            writes_started: c.writes_started,
            writes_completed: c.writes_completed,
            valid_packets: c.valid_packets,
            accounting_window_output_events: c.accounting_window_output_events,
            output_packets_received: c.output_packets_received,
            capacity_waits: c.capacity_waits,
            kill_requested: c.kill_requested,
            stdin_write_waits: c.stdin_write_waits,
            input_recv_waits: c.input_recv_waits,
            stdout_read_waits: c.stdout_read_waits,
            stderr_read_waits: c.stderr_read_waits,
        }
    }
}

/// Install a per-test executable sentinel. Only cfg(test) run_child consults it;
/// production PreparedNormalizer values and command construction are untouched.
pub fn fake_prepared_child(mode: ChildMode) -> (PreparedNormalizer, Counters) {
    let id = FACTORY_ID.fetch_add(1, Ordering::Relaxed);
    let executable = PathBuf::from(format!("__outpace_test_child_{id}"));
    let counters = Counters::default();
    FACTORIES
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .insert(executable.clone(), (mode, counters.0.clone()));
    (PreparedNormalizer { executable }, counters)
}

pub(super) fn command_for(prepared: &PreparedNormalizer) -> Option<(Command, Observer)> {
    let entry = FACTORIES
        .get()?
        .lock()
        .unwrap()
        .get(&prepared.executable)
        .cloned()?;
    let (mode, counters) = entry;
    Some((
        Command::from(fake_child_unit(mode, &[])),
        Observer {
            counters,
            harness_prefix: true,
            ..Observer::default()
        },
    ))
}

fn fake_child_unit(mode: ChildMode, extra_args: &[&str]) -> StdCommand {
    let mode_name = match mode {
        ChildMode::ExitZero => "exit-zero",
        ChildMode::ExitFailure => "exit-failure",
        ChildMode::RefuseStdin => "refuse-stdin",
        ChildMode::BlockStdin => "block-stdin",
        ChildMode::NoStdout => "no-stdout",
        ChildMode::PartialStdout => "partial-stdout",
        ChildMode::MalformedStdout => "malformed-stdout",
        ChildMode::StderrFlood => "stderr-flood",
        ChildMode::EchoValidTs => "echo-valid-ts",
        ChildMode::ReadyThenStall => "ready-then-stall",
        ChildMode::ValidOutputFlood => "valid-output-flood",
        ChildMode::EchoReadyIdle => "echo-ready-idle",
        ChildMode::StdoutFlood => "stdout-flood",
        ChildMode::CapabilityListing => "capability-listing",
    };
    let executable = std::env::current_exe().expect("test executable");
    // This source is also compiled into the fault integration target, whose
    // portable fake-child entry is at crate root rather than this unit path.
    let child_test = if executable
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with("hls_audio_faults-"))
    {
        "fake_child_entry"
    } else {
        "playback::hls_audio::process::test_support::fake_child_entry"
    };
    let mut command = StdCommand::new(executable);
    command
        .args(["--format", "terse", "--exact", child_test, "--nocapture"])
        .arg("--")
        .args(extra_args)
        .env("OUTPACE_TEST_HLS_AUDIO_CHILD", mode_name)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

pub(super) fn probe_command_for(prepared: &PreparedNormalizer, args: &[&str]) -> Option<Command> {
    let (mode, _) = FACTORIES
        .get()?
        .lock()
        .unwrap()
        .get(&prepared.executable)
        .cloned()?;
    Some(Command::from(fake_child_unit(mode, args)))
}

#[test]
fn fake_child_entry() {
    let Some(mode) = std::env::var_os("OUTPACE_TEST_HLS_AUDIO_CHILD") else {
        return;
    };
    if let Some(mode) = mode
        .to_str()
        .and_then(test_fixtures::child::ChildMode::parse)
    {
        test_fixtures::child::run(mode);
    }
}

/// Runs the production stdin pump with a successful writer and injects a
/// logical valid-output event in the physical-write/accounting window.
pub async fn output_between_write_and_accounting() -> (Option<Instant>, usize, usize, usize) {
    let budget = InputBudget::new();
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let (input_tx, input_rx) = mpsc::channel(1);
    let mut acquire_cancel = cancel_tx.subscribe();
    let item = budget
        .acquire_copy(&[0x47; 188], &mut acquire_cancel)
        .await
        .unwrap();
    input_tx.send(item).await.unwrap();
    let counters = Arc::new(Mutex::new(TestCounters::default()));
    let progress = Arc::new(Progress::default());
    let pump = tokio::spawn(stdin_pump(
        tokio::io::sink(),
        input_rx,
        cancel_rx,
        progress.clone(),
        Observer {
            counters: counters.clone(),
            fault: TestFault::OutputBetweenWriteAndAccounting,
            ..Observer::default()
        },
    ));
    tokio::time::timeout(Duration::from_secs(1), async {
        while counters.lock().unwrap().writes_completed == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("stdin pump completes the successful write");
    let deadline = progress.clock.lock().unwrap().deadline();
    let (writes, events) = {
        let c = counters.lock().unwrap();
        (c.writes_completed, c.accounting_window_output_events)
    };
    cancel_tx.send_replace(true);
    pump.await
        .expect("stdin pump joins")
        .expect("pump succeeds");
    drop(input_tx);
    (deadline, writes, events, budget.charged())
}

fn fixture() -> (TransportLayout, Arc<HlsPackager>) {
    fixture_with_config(crate::config::HlsConfig {
        segment_packets: 6,
        startup_segments: 1,
        segment_duration_ms: 1000,
        startup_timeout_ms: 5000,
        ..Default::default()
    })
}

fn fixture_with_config(config: crate::config::HlsConfig) -> (TransportLayout, Arc<HlsPackager>) {
    use crate::session::StreamSession;
    struct Empty;
    #[async_trait::async_trait]
    impl crate::provider::TsSource for Empty {
        async fn next(&mut self) -> Option<bytes::Bytes> {
            None
        }
        fn stats(&self) -> crate::provider::SourceStats {
            Default::default()
        }
    }
    let session = StreamSession::start(Box::new(Empty), 1);
    let media = HlsPackager::create(&session, config, true);
    let layout = TransportLayout {
        transport_stream_id: 7,
        program_id: 9,
        pmt_pid: 100,
        pcr_pid: 513,
        video_pid: 512,
        video_type: 0x1b,
        audio: Some(media::audio::SelectedAudio {
            pid: 513,
            codec: AudioCodec::Ac3,
        }),
        semantic_identity: vec![],
    };
    (layout, media)
}

async fn run_controlled(
    command: std::process::Command,
    observer: Observer,
    input: Vec<u8>,
    timeout: Duration,
    cancel_after: Option<Duration>,
    keep_sender: bool,
) -> Result<(), HlsFailure> {
    let (layout, media) = fixture();
    let generation = GenerationId(1);
    media.begin_generation(generation, Instant::now() + timeout, false);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let (tx, rx) = mpsc::channel(1);
    let budget = InputBudget::new();
    let mut budget_cancel = cancel_rx.clone();
    if !input.is_empty() {
        let item = budget.acquire_owned(input, &mut budget_cancel).await?;
        tx.send(item).await.map_err(|_| HlsFailure::Pipe)?;
    }
    if !keep_sender {
        drop(tx);
    }
    let cancel_task = cancel_after.map(|after| {
        let signal = cancel_tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(after).await;
            signal.send_replace(true);
        })
    });
    let status_media = media.clone();
    let result = run_command(
        Command::from(command),
        layout,
        generation,
        media,
        rx,
        cancel_rx,
        Instant::now() + timeout,
        observer,
    )
    .await;
    if result.is_err() {
        assert!(
            matches!(status_media.status(), HlsStatus::Failed(_)),
            "failure must become terminal and wake status waiters"
        );
    }
    if let Some(task) = cancel_task {
        let _ = task.await;
    }
    drop(cancel_tx);
    result
}

pub async fn supervisor_ready_stall_evidence() -> Snapshot {
    let _serial = process_test_lock().await;
    let (layout, media) = fixture();
    let generation = GenerationId(1);
    media.begin_generation(generation, Instant::now() + Duration::from_secs(5), false);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let (tx, rx) = mpsc::channel(1);
    let budget = InputBudget::new();
    let mut budget_cancel = cancel_rx.clone();
    tx.send(
        budget
            .acquire_owned(vec![0x47; INPUT_BYTES / 2], &mut budget_cancel)
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    let counters = Arc::new(Counters::default());
    let observer = Observer {
        counters: counters.0.clone(),
        harness_prefix: true,
        ..Observer::default()
    };
    let task = tokio::spawn(run_command(
        Command::from(fake_child(ChildMode::ReadyThenStall)),
        layout,
        generation,
        media.clone(),
        rx,
        cancel_rx,
        Instant::now() + Duration::from_secs(5),
        observer,
    ));
    let required_stdout = test_fixtures::ready_output_fixture(12).len() + 187;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let s = counters.snapshot();
            if media.status() == HlsStatus::Ready
                && s.stdout_bytes_read >= required_stdout
                && s.writes_started > 0
                && s.writes_completed == 0
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("child handshake, partial output, and blocked write observed before pausing");
    let before = counters.snapshot();
    assert_eq!(before.max_ts_framing_stage, 187);
    let packets_before = before.output_packets_received;
    counters.observe_budget(&budget);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(44)).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(
        !task.is_finished(),
        "Ready supervisor is pending at 44 seconds"
    );
    assert_eq!(media.status(), HlsStatus::Ready);
    assert_eq!(
        counters.snapshot().output_packets_received,
        packets_before,
        "partial stdout did not count as output"
    );
    let second = budget
        .acquire_owned(vec![0x47; INPUT_BYTES / 2], &mut budget_cancel)
        .await
        .unwrap();
    tx.send(second).await.unwrap();
    counters.observe_budget(&budget);
    assert_eq!(budget.charged(), INPUT_BYTES);
    assert_eq!(
        counters.snapshot().max_input_bytes,
        INPUT_BYTES,
        "queue plus active write is charged in aggregate"
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(matches!(
        media.status(),
        HlsStatus::Failed(HlsFailure::OutputStall)
    ));
    // Advance after the supervisor enters its one-second reap grace; kill/wait then uses the OS child handle.
    for _ in 0..4 {
        tokio::time::advance(Duration::from_secs(1)).await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        if counters.snapshot().children_reaped == 1 {
            break;
        }
    }
    let result = task.await.expect("supervisor task joined");
    assert_eq!(result, Err(HlsFailure::OutputStall));
    drop(tx);
    drop(cancel_tx);
    assert_eq!(budget.charged(), 0);
    counters.snapshot()
}

pub async fn supervisor_drained_idle_evidence() -> Snapshot {
    let _serial = process_test_lock().await;
    let (layout, media) = fixture();
    let generation = GenerationId(1);
    media.begin_generation(generation, Instant::now() + Duration::from_secs(5), false);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let (tx, rx) = mpsc::channel(1);
    let budget = InputBudget::new();
    let payload = test_fixtures::ready_output_fixture(12);
    let mut budget_cancel = cancel_rx.clone();
    tx.send(
        budget
            .acquire_owned(payload, &mut budget_cancel)
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    let counters = Arc::new(Counters::default());
    let observer = Observer {
        counters: counters.0.clone(),
        harness_prefix: true,
        ..Observer::default()
    };
    let task = tokio::spawn(run_command(
        Command::from(fake_child(ChildMode::EchoReadyIdle)),
        layout,
        generation,
        media.clone(),
        rx,
        cancel_rx,
        Instant::now() + Duration::from_secs(5),
        observer,
    ));
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let s = counters.snapshot();
            if media.status() == HlsStatus::Ready
                && s.writes_completed == 1
                && s.stdout_bytes_read >= test_fixtures::ready_output_fixture(12).len()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("idle child emitted valid output and drained accepted input");
    assert_eq!(budget.charged(), 0);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(90)).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(
        !task.is_finished(),
        "fully drained idle supervisor remains healthy"
    );
    assert_eq!(media.status(), HlsStatus::Ready);
    cancel_tx.send_replace(true);
    tokio::time::resume();
    let result = tokio::time::timeout(Duration::from_secs(4), task)
        .await
        .expect("cancelled idle child reaped")
        .expect("supervisor task joined");
    assert_eq!(result, Ok(()));
    drop(tx);
    counters.snapshot()
}

pub async fn many_chunk_echo_evidence() -> (Snapshot, usize) {
    const CHUNKS: usize = 1_024;
    let _serial = process_test_lock().await;
    let (layout, media) = fixture();
    let generation = GenerationId(1);
    let deadline = Instant::now() + Duration::from_secs(5);
    media.begin_generation(generation, deadline, false);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let (input_tx, input_rx) = mpsc::channel(8);
    let budget = InputBudget::new();
    let initial = test_fixtures::ready_output_fixture(12);
    let fixture_packets = initial.len() / TS;
    let mut budget_cancel = cancel_rx.clone();
    input_tx
        .send(
            budget
                .acquire_copy(&initial, &mut budget_cancel)
                .await
                .expect("ready fixture fits input budget"),
        )
        .await
        .expect("supervisor receiver is open");

    let counters = Arc::new(Counters::default());
    let observer = Observer {
        counters: counters.0.clone(),
        harness_prefix: true,
        ..Observer::default()
    };
    let supervisor = tokio::spawn(run_command(
        Command::from(fake_child(ChildMode::EchoValidTs)),
        layout,
        generation,
        media,
        input_rx,
        cancel_rx.clone(),
        deadline,
        observer,
    ));

    let producer_budget = budget.clone();
    let mut producer_cancel = cancel_rx.clone();
    let producer = tokio::spawn(async move {
        for _ in 0..CHUNKS {
            let mut packet = [0xff; TS];
            packet[..4].copy_from_slice(&[0x47, 0x1f, 0xff, 0x10]);
            let item = match producer_budget
                .acquire_copy(&packet, &mut producer_cancel)
                .await
            {
                Ok(item) => item,
                Err(_) => return,
            };
            tokio::select! {
                biased;
                _ = cancelled(&mut producer_cancel) => return,
                sent = input_tx.send(item) => if sent.is_err() { return; },
            }
        }
        // Keep the channel alive through the observation window so EOF cannot
        // become the reason the child supervisor exits.
        let _ = cancelled(&mut producer_cancel).await;
    });

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = counters.snapshot();
            if snapshot.writes_completed > CHUNKS
                && snapshot.valid_packets >= fixture_packets + CHUNKS
            {
                break;
            }
            assert!(
                !supervisor.is_finished(),
                "echo supervisor exited before all chunks were observed: {snapshot:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("all individually queued chunks were written and validated");

    cancel_tx.send_replace(true);
    tokio::time::timeout(Duration::from_secs(3), async {
        assert_eq!(supervisor.await.expect("supervisor task joined"), Ok(()));
        producer.await.expect("producer task joined");
    })
    .await
    .expect("supervisor cleanup and producer join are bounded");
    let charged = budget.charged();
    let snapshot = counters.snapshot();
    (snapshot, charged)
}

pub async fn delayed_startup_deadline_evidence(
) -> (HlsStatus, bool, Result<(), HlsFailure>, Snapshot) {
    let _serial = process_test_lock().await;
    let (layout, media) = fixture();
    let generation = GenerationId(1);
    let deadline = Instant::now() + Duration::from_millis(500);
    media.begin_generation(generation, deadline, false);
    tokio::time::sleep(Duration::from_millis(400)).await;

    let (cancel_tx, cancel_rx) = watch::channel(false);
    let (input_tx, input_rx) = mpsc::channel(1);
    let counters = Arc::new(Counters::default());
    let observer = Observer {
        counters: counters.0.clone(),
        harness_prefix: true,
        ..Observer::default()
    };
    let task = tokio::spawn(run_command(
        Command::from(fake_child(ChildMode::NoStdout)),
        layout,
        generation,
        media.clone(),
        input_rx,
        cancel_rx,
        deadline,
        observer,
    ));
    tokio::time::timeout(Duration::from_secs(2), async {
        while counters.snapshot().children_started != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("no-stdout child starts before the remaining startup window");

    let remaining = deadline.saturating_duration_since(Instant::now());
    let status = media
        .wait_available(remaining + Duration::from_millis(150))
        .await;
    let unreaped_at_failure = counters.snapshot().children_reaped == 0;
    let result = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("deadline child cleanup and reap are bounded")
        .expect("supervisor task joined");
    drop(input_tx);
    drop(cancel_tx);
    (status, unreaped_at_failure, result, counters.snapshot())
}

async fn run(
    command: std::process::Command,
    observer: Observer,
    input: Vec<u8>,
    timeout: Duration,
) -> Result<(), HlsFailure> {
    run_controlled(command, observer, input, timeout, None, false).await
}

pub async fn run_fault_case(mode: ChildMode, counters: Arc<Counters>) -> Result<(), HlsFailure> {
    let _serial = process_test_lock().await;
    let observer = Observer {
        counters: counters.0.clone(),
        fault: TestFault::None,
        harness_prefix: true,
    };
    let input = if mode == ChildMode::BlockStdin {
        vec![0x47; INPUT_BYTES]
    } else {
        vec![0x47; 188]
    };
    run_controlled(
        fake_child(mode),
        observer,
        input,
        Duration::from_millis(800),
        None,
        true,
    )
    .await
}

pub async fn supervisors_hold_four_global_slots_until_reap() -> (usize, usize, usize, usize) {
    let _serial = process_test_lock().await;
    let counters = Arc::new(Counters::default());
    let mut tasks = Vec::new();
    let mut signals = Vec::new();
    for _ in 0..4 {
        let (tx, rx) = watch::channel(false);
        signals.push(tx);
        let counters = counters.clone();
        tasks.push(tokio::spawn(async move {
            let (layout, media) = fixture();
            let generation = GenerationId(1);
            media.begin_generation(generation, Instant::now() + Duration::from_secs(5), false);
            let (input_tx, input_rx) = mpsc::channel(1);
            let observer = Observer {
                counters: counters.0.clone(),
                harness_prefix: true,
                ..Observer::default()
            };
            let result = run_command(
                Command::from(fake_child(ChildMode::BlockStdin)),
                layout,
                generation,
                media,
                input_rx,
                rx,
                Instant::now() + Duration::from_secs(5),
                observer,
            )
            .await;
            drop(input_tx);
            result
        }));
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        while counters.snapshot().children_started < 4 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("four supervisors started");
    let (layout, media) = fixture();
    let generation = GenerationId(1);
    media.begin_generation(generation, Instant::now() + Duration::from_secs(2), false);
    let (_, rx) = watch::channel(false);
    let (input_tx, input_rx) = mpsc::channel(1);
    let fifth = run_command(
        Command::from(fake_child(ChildMode::BlockStdin)),
        layout,
        generation,
        media,
        input_rx,
        rx,
        Instant::now() + Duration::from_secs(2),
        Observer::default(),
    )
    .await;
    drop(input_tx);
    let immediate_rejected = usize::from(fifth == Err(HlsFailure::Admission));
    tokio::time::sleep(Duration::from_millis(100)).await;
    for signal in &signals {
        signal.send_replace(true);
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    let during_grace_rejected = usize::from(ChildAdmission::global().try_acquire().is_err());
    tokio::time::timeout(Duration::from_secs(3), async {
        for task in tasks {
            assert_eq!(task.await.unwrap(), Ok(()));
        }
    })
    .await
    .expect("all four children killed and reaped");
    let after_reap_available = usize::from(ChildAdmission::global().try_acquire().is_ok());
    let snapshot = counters.snapshot();
    (
        immediate_rejected,
        during_grace_rejected,
        after_reap_available,
        snapshot.children_reaped,
    )
}

pub async fn run_with_pump_fault(
    fault: PumpFault,
    counters: Arc<Counters>,
) -> Result<(), HlsFailure> {
    let _serial = process_test_lock().await;
    let mode = ChildMode::BlockStdin;
    let command = fake_child(mode);
    let fault = match fault {
        PumpFault::StdinError => TestFault::StdinError,
        PumpFault::StdoutError => TestFault::StdoutError,
        PumpFault::StderrError => TestFault::StderrError,
        PumpFault::StdinPanic => TestFault::StdinPanic,
        PumpFault::StdoutPanic => TestFault::StdoutPanic,
        PumpFault::StderrPanic => TestFault::StderrPanic,
    };
    run_controlled(
        command,
        Observer {
            counters: counters.0.clone(),
            fault,
            harness_prefix: true,
        },
        vec![0x47; 188],
        Duration::from_millis(800),
        None,
        true,
    )
    .await
}

pub async fn output_guard_panic_cleanup(counters: Arc<Counters>) -> Result<(), HlsFailure> {
    let _serial = process_test_lock().await;
    // Validation now completes before capacity reservation/publication. A
    // valid PAT reaches the same poisoned-lock witness on the first packet.
    let packet = test_fixtures::psi_packet(0, 0, &test_fixtures::pat_section(7, 9, 4096));
    let mut input = packet.to_vec();
    input.extend_from_slice(&packet);
    input.extend_from_slice(&packet);
    let command = fake_child(ChildMode::EchoValidTs);
    let observer = Observer {
        counters: counters.0.clone(),
        fault: TestFault::OutputFeedPanic,
        harness_prefix: true,
    };
    let task = tokio::spawn(run_controlled(
        command,
        observer,
        input,
        Duration::from_millis(800),
        None,
        true,
    ));
    match tokio::time::timeout(Duration::from_secs(2), task).await {
        Ok(Ok(result)) => result,
        Ok(Err(_join)) => Err(HlsFailure::Pump),
        Err(_) => panic!("guard panic supervisor exceeded bounded observation window"),
    }
}

pub async fn cancel_while_pending(_state: PendingIo, counters: Arc<Counters>) {
    let _serial = process_test_lock().await;
    // Cancellation coverage is exercised by the same bounded child cleanup path.
    let mode = ChildMode::BlockStdin;
    let command = fake_child(mode);
    let (input, cancel_after, keep_sender) = match _state {
        PendingIo::StdinWrite => (vec![0x47; INPUT_BYTES], Duration::from_millis(100), true),
        PendingIo::StdoutRead | PendingIo::StderrRead => (vec![], Duration::from_millis(100), true),
        PendingIo::InputReceive => (vec![], Duration::from_millis(100), true),
    };
    let result = run_controlled(
        command,
        Observer {
            counters: counters.0.clone(),
            ..Observer::default()
        },
        input,
        Duration::from_secs(5),
        Some(cancel_after),
        keep_sender,
    )
    .await;
    assert_eq!(
        result,
        Ok(()),
        "cancellation must be the observed terminal event"
    );
    assert_eq!(counters.snapshot().children_started, 1);
    assert_eq!(counters.snapshot().children_reaped, 1);
    assert_eq!(counters.snapshot().pumps_joined, 3);
    let snapshot = counters.snapshot();
    match _state {
        PendingIo::StdinWrite => {
            assert_eq!(snapshot.writes_started, 1);
            assert_eq!(snapshot.writes_completed, 0);
            assert!(snapshot.stdin_write_waits > 0);
        }
        PendingIo::StdoutRead => assert!(snapshot.stdout_read_waits > 0),
        PendingIo::StderrRead => assert!(snapshot.stderr_read_waits > 0),
        PendingIo::InputReceive => assert!(snapshot.input_recv_waits > 0),
    }
}

pub fn validate_output(bytes: &[u8], chunk_sizes: &[usize]) -> Result<(usize, usize), HlsFailure> {
    let mut validator = OutputValidator::new(TransportLayout {
        transport_stream_id: 7,
        program_id: 9,
        pmt_pid: 100,
        pcr_pid: 513,
        video_pid: 512,
        video_type: 0x1b,
        audio: Some(media::audio::SelectedAudio {
            pid: 513,
            codec: AudioCodec::Ac3,
        }),
        semantic_identity: vec![],
    });
    let mut staged = Vec::new();
    let mut fed = 0;
    let mut packets = 0;
    let mut offset = 0;
    #[cfg(test)]
    if bytes.len() >= TS {
        let first: &[u8; TS] = bytes[..TS].try_into().unwrap();
        if ts_pid(first) == 0 {
            let _ = output_section(first, 0)?;
        }
    }
    for size in chunk_sizes
        .iter()
        .copied()
        .chain(std::iter::once(bytes.len()))
    {
        if offset == bytes.len() {
            break;
        }
        let end = (offset + size).min(bytes.len());
        staged.extend_from_slice(&bytes[offset..end]);
        offset = end;
        while staged.len() >= TS {
            let packet: [u8; TS] = staged.drain(..TS).collect::<Vec<_>>().try_into().unwrap();
            validator.packet(&packet, |_| fed += 1)?;
            packets += 1;
        }
    }
    Ok((packets, fed))
}

pub fn command_args() -> Vec<String> {
    let command = build_command(
        &PreparedNormalizer {
            executable: PathBuf::from("ffmpeg-test"),
        },
        &TransportLayout {
            transport_stream_id: 7,
            program_id: 9,
            pmt_pid: 100,
            pcr_pid: 513,
            video_pid: 512,
            video_type: 0x1b,
            audio: Some(media::audio::SelectedAudio {
                pid: 513,
                codec: AudioCodec::Ac3,
            }),
            semantic_identity: vec![],
        },
    );
    command
        .as_std()
        .get_args()
        .map(|a| a.to_string_lossy().into_owned())
        .collect()
}

pub async fn invalid_source_preflight() -> (Result<(), HlsFailure>, HlsStatus) {
    let _serial = process_test_lock().await;
    let (mut layout, media) = fixture();
    layout.video_pid = layout.pmt_pid;
    let generation = GenerationId(1);
    media.begin_generation(generation, Instant::now() + Duration::from_secs(5), false);
    let (_cancel_tx, cancel) = watch::channel(false);
    let (_tx, rx) = mpsc::channel(1);
    let result = run_child(
        PreparedNormalizer {
            executable: PathBuf::from("path-that-must-not-be-looked-up"),
        },
        layout,
        generation,
        media.clone(),
        rx,
        cancel,
        Instant::now() + Duration::from_secs(5),
    )
    .await;
    (result, media.status())
}

pub async fn bounded_channel_send_cancels_and_joins() {
    let (tx, _rx) = mpsc::channel::<usize>(1);
    tx.send(1).await.unwrap();
    let (cancel_tx, mut cancel_rx) = watch::channel(false);
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let sender = tokio::spawn(async move {
        let _ = entered_tx.send(());
        tokio::select! {
            biased;
            _ = cancelled(&mut cancel_rx) => Ok::<(), ()>(()),
            result = tx.send(2) => result.map_err(|_| ()),
        }
    });
    entered_rx.await.expect("sender entered bounded send");
    tokio::task::yield_now().await;
    cancel_tx.send_replace(true);
    tokio::time::timeout(Duration::from_secs(1), sender)
        .await
        .expect("blocked sender must be joined")
        .expect("sender task must not panic")
        .expect("cancellation is a clean send termination");
}

pub fn fake_child(mode: ChildMode) -> StdCommand {
    let mode_name = match mode {
        ChildMode::ExitZero => "exit-zero",
        ChildMode::ExitFailure => "exit-failure",
        ChildMode::RefuseStdin => "refuse-stdin",
        ChildMode::BlockStdin => "block-stdin",
        ChildMode::NoStdout => "no-stdout",
        ChildMode::PartialStdout => "partial-stdout",
        ChildMode::MalformedStdout => "malformed-stdout",
        ChildMode::StderrFlood => "stderr-flood",
        ChildMode::EchoValidTs => "echo-valid-ts",
        ChildMode::ReadyThenStall => "ready-then-stall",
        ChildMode::ValidOutputFlood => "valid-output-flood",
        ChildMode::EchoReadyIdle => "echo-ready-idle",
        ChildMode::StdoutFlood => "stdout-flood",
        ChildMode::CapabilityListing => "capability-listing",
    };
    let mut command = StdCommand::new(std::env::current_exe().expect("test executable"));
    command
        .args([
            "--format",
            "terse",
            "--exact",
            "fake_child_entry",
            "--nocapture",
        ])
        .env("OUTPACE_TEST_HLS_AUDIO_CHILD", mode_name)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

pub async fn stall_after_first_pending_input(duration: Duration) -> Result<(), HlsFailure> {
    let mut clock = StallClock::default();
    clock.pending(Instant::now());
    tokio::time::advance(Duration::from_secs(20)).await;
    clock.accepted();
    clock.pending(Instant::now());
    tokio::time::advance(duration).await;
    if clock.deadline().is_some_and(|d| Instant::now() >= d) {
        Err(HlsFailure::OutputStall)
    } else {
        Ok(())
    }
}
pub async fn stall_boundary_is_healthy_at(duration: Duration) {
    let mut clock = StallClock::default();
    clock.pending(Instant::now());
    tokio::time::advance(duration).await;
    assert!(clock.deadline().is_some_and(|d| Instant::now() < d));
}
pub async fn drained_idle_source_remains_healthy(duration: Duration) {
    let mut clock = StallClock::default();
    clock.pending(Instant::now());
    clock.drained();
    tokio::time::advance(duration).await;
    assert!(clock.deadline().is_none());
}

pub async fn stall_clock_transitions() {
    let start = Instant::now();
    let mut clock = StallClock::default();
    clock.pending(start);
    clock.accepted();
    clock.drained();
    assert_eq!(clock.deadline(), Some(start + STALL));
    clock.output(start + Duration::from_secs(10));
    assert!(clock.deadline().is_none(), "output retires drained input");

    clock.pending(start + Duration::from_secs(20));
    clock.accepted();
    clock.output(start + Duration::from_secs(30));
    let refreshed = start + Duration::from_secs(30);
    assert_eq!(clock.deadline(), Some(refreshed + STALL));
    clock.accepted();
    clock.pending(start + Duration::from_secs(35));
    assert_eq!(clock.deadline(), Some(refreshed + STALL));

    let mut drained_first = StallClock::default();
    drained_first.pending(start);
    drained_first.accepted();
    drained_first.drained();
    assert_eq!(drained_first.deadline(), Some(start + STALL));
}

pub async fn partial_stdout_does_not_count_as_output() {
    let (mut writer, reader) = tokio::io::duplex(256);
    let (layout, media) = fixture();
    let generation = GenerationId(1);
    let progress = Arc::new(Progress::default());
    let observer = Observer::default();
    let pump = tokio::spawn(stdout_pump(
        reader,
        layout,
        HlsOutput { generation, media },
        watch::channel(false).1,
        progress,
        observer.clone(),
    ));
    writer.write_all(&[0x47; 187]).await.unwrap();
    tokio::task::yield_now().await;
    assert_eq!(observer.counters.lock().unwrap().output_packets_received, 0);
    assert_eq!(observer.counters.lock().unwrap().valid_packets, 0);
    pump.abort();
    let _ = pump.await;
}
