use super::preflight::{
    preflight_prepared, probe, probe_test_counts, reset_probe_test_counts, resolve_executable,
};
use super::smoke::smoke_input;
use super::*;
use test_support::{fake_prepared_child, process_test_lock, ChildMode};

/// Restores one environment variable on drop, so a failing assertion cannot leak the
/// mutated value into later tests in the same process. Kept local because this file is
/// also compiled directly by the `hls_audio_faults` integration test.
struct EnvRestore {
    name: &'static str,
    old: Option<std::ffi::OsString>,
}

impl EnvRestore {
    fn capture(name: &'static str) -> Self {
        Self {
            name,
            old: std::env::var_os(name),
        }
    }
}

impl Drop for EnvRestore {
    fn drop(&mut self) {
        match self.old.take() {
            Some(value) => std::env::set_var(self.name, value),
            None => std::env::remove_var(self.name),
        }
    }
}

#[tokio::test]
async fn preflight_path_resolution_is_canonical_and_survives_path_mutation() {
    let _serial = process_test_lock().await;
    let _path = EnvRestore::capture("PATH");
    let unique = format!(
        "outpace-hls-path-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let root = std::env::temp_dir().join(unique);
    let first = root.join("first");
    let second = root.join("second");
    std::fs::create_dir_all(&first).unwrap();
    std::fs::create_dir_all(&second).unwrap();
    let executable = first.join("ffmpeg-test");
    std::fs::write(&executable, b"synthetic executable placeholder").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    std::env::set_var("PATH", &first);
    let prepared = PreparedNormalizer {
        executable: resolve_executable(std::path::Path::new("ffmpeg-test")).unwrap(),
    };
    assert_eq!(prepared.executable, executable.canonicalize().unwrap());

    std::env::set_var("PATH", &second);
    let command = build_command(&prepared, &smoke_input().1);
    assert_eq!(
        command.as_std().get_program(),
        prepared.executable.as_os_str(),
        "subsequent child construction must retain the canonical preflight result"
    );
    assert!(
        resolve_executable(std::path::Path::new("ffmpeg-test")).is_err(),
        "the mutated PATH no longer contains the binary name"
    );

    std::fs::remove_dir_all(root).unwrap();
}

async fn run_fake_probe(prepared: &PreparedNormalizer) -> Result<Vec<u8>, HlsPreflightError> {
    let command = test_support::probe_command_for(prepared, &[]).expect("fake child factory");
    let (_cancel_tx, mut cancel) = watch::channel(false);
    probe(
        command,
        Vec::new(),
        &mut cancel,
        Instant::now() + Duration::from_secs(15),
    )
    .await
}

#[tokio::test]
async fn preflight_probe_rejects_nonzero_exit_and_capture_overflow_and_reaps() {
    let _serial = process_test_lock().await;
    reset_probe_test_counts();
    let (nonzero, _) = fake_prepared_child(ChildMode::ExitFailure);
    assert_eq!(
        run_fake_probe(&nonzero).await,
        Err(HlsPreflightError::Process)
    );
    let (flood, _) = fake_prepared_child(ChildMode::StdoutFlood);
    assert_eq!(
        run_fake_probe(&flood).await,
        Err(HlsPreflightError::Capture)
    );
    let (started, reaped, pumps, joined) = probe_test_counts();
    assert_eq!((started, reaped, pumps, joined), (2, 2, 6, 6));
}

#[tokio::test]
async fn preflight_requires_each_mpeg_audio_decoder_capability() {
    let _serial = process_test_lock().await;
    let _missing = EnvRestore::capture("OUTPACE_TEST_HLS_AUDIO_MISSING_CAPABILITY");
    for missing in ["mp2", "mp3", "ac3"] {
        std::env::set_var("OUTPACE_TEST_HLS_AUDIO_MISSING_CAPABILITY", missing);
        let (prepared, _) = fake_prepared_child(ChildMode::CapabilityListing);
        let (_cancel_tx, cancel) = watch::channel(false);
        let result =
            preflight_prepared(&prepared, cancel, Instant::now() + Duration::from_secs(10)).await;
        assert!(
            matches!(result, Err(HlsPreflightError::Capability(cap)) if cap == missing),
            "missing required decoder {missing} should be reported exactly"
        );
    }
}

#[tokio::test]
async fn preflight_accepts_missing_layer_one_decoder_when_required_codecs_exist() {
    let _serial = process_test_lock().await;
    let _missing = EnvRestore::capture("OUTPACE_TEST_HLS_AUDIO_MISSING_CAPABILITY");
    std::env::set_var("OUTPACE_TEST_HLS_AUDIO_MISSING_CAPABILITY", "mp1");
    let (prepared, _) = fake_prepared_child(ChildMode::CapabilityListing);
    let (_cancel_tx, cancel) = watch::channel(false);
    let result =
        preflight_prepared(&prepared, cancel, Instant::now() + Duration::from_secs(10)).await;
    assert_eq!(
        result,
        Err(HlsPreflightError::Smoke),
        "Layer I absence is not a capability failure; the fake smoke output still fails later"
    );
}

#[tokio::test]
async fn preflight_runs_all_capability_probes_sequentially_before_smoke() {
    let _serial = process_test_lock().await;
    reset_probe_test_counts();
    let _missing = EnvRestore::capture("OUTPACE_TEST_HLS_AUDIO_MISSING_CAPABILITY");
    std::env::remove_var("OUTPACE_TEST_HLS_AUDIO_MISSING_CAPABILITY");
    let (prepared, _) = fake_prepared_child(ChildMode::CapabilityListing);
    let (_cancel_tx, cancel) = watch::channel(false);
    assert_eq!(
        preflight_prepared(&prepared, cancel, Instant::now() + Duration::from_secs(10)).await,
        Err(HlsPreflightError::Smoke),
        "all five capability listings pass before the fake empty smoke output is rejected",
    );
    let (started, reaped, pumps, joined) = probe_test_counts();
    assert_eq!((started, reaped, pumps, joined), (6, 6, 18, 18));
}

#[tokio::test]
async fn preflight_capability_sequence_obeys_one_ten_second_aggregate_deadline() {
    let _serial = process_test_lock().await;
    reset_probe_test_counts();
    let _delay = EnvRestore::capture("OUTPACE_TEST_HLS_AUDIO_PROBE_DELAY_MS");
    std::env::set_var("OUTPACE_TEST_HLS_AUDIO_PROBE_DELAY_MS", "2000");
    let (prepared, _) = fake_prepared_child(ChildMode::CapabilityListing);
    let (_cancel_tx, cancel) = watch::channel(false);
    let start = Instant::now();
    let result = preflight_prepared(&prepared, cancel, start + Duration::from_secs(10)).await;
    assert_eq!(result, Err(HlsPreflightError::Timeout));
    let elapsed = Instant::now().duration_since(start);
    assert!(
        elapsed >= Duration::from_secs(9),
        "aggregate deadline should outlast four sequential probes: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(12),
        "aggregate timeout should bound the full sequence: {elapsed:?}"
    );
    let (started, reaped, pumps, joined) = probe_test_counts();
    assert_eq!((started, reaped, pumps, joined), (5, 5, 15, 15));
}

#[tokio::test]
async fn preflight_probe_cancellation_kills_reaps_child_and_joins_pumps() {
    let _serial = process_test_lock().await;
    reset_probe_test_counts();
    let (prepared, _) = fake_prepared_child(ChildMode::BlockStdin);
    let command = test_support::probe_command_for(&prepared, &[]).unwrap();
    let (cancel_tx, mut cancel_rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        probe(
            command,
            Vec::new(),
            &mut cancel_rx,
            Instant::now() + Duration::from_secs(10),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    cancel_tx.send_replace(true);
    assert_eq!(task.await.unwrap(), Err(HlsPreflightError::Cancelled));
    let (started, reaped, pumps, joined) = probe_test_counts();
    assert_eq!((started, reaped, pumps, joined), (1, 1, 3, 3));
}

#[tokio::test(start_paused = true)]
async fn preflight_probe_enforces_five_second_per_probe_deadline() {
    let _serial = process_test_lock().await;
    reset_probe_test_counts();
    let (prepared, _) = fake_prepared_child(ChildMode::BlockStdin);
    let command = test_support::probe_command_for(&prepared, &[]).unwrap();
    let (_cancel_tx, mut cancel_rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        probe(
            command,
            Vec::new(),
            &mut cancel_rx,
            Instant::now() + Duration::from_secs(30),
        )
        .await
    });
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(task.await.unwrap(), Err(HlsPreflightError::Timeout));
    let (started, reaped, pumps, joined) = probe_test_counts();
    assert_eq!((started, reaped, pumps, joined), (1, 1, 3, 3));
}

#[tokio::test]
async fn missing_executable_fails_only_when_normalization_is_enabled() {
    // An explicit child path under a regular file can never resolve via PATH.
    let mut config = crate::config::HlsAudioConfig {
        normalize: false,
        ffmpeg_path: std::env::current_exe().unwrap().join("missing-ffmpeg"),
    };
    assert!(preflight(&config).await.unwrap().is_none());
    config.normalize = true;
    assert_eq!(
        preflight(&config).await.unwrap_err(),
        HlsPreflightError::Executable
    );
}
