use super::*;
use crate::audio_normalize::{Failure, State};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Notify;

#[derive(Clone)]
struct QueuedOutput {
    tx: mpsc::Sender<AcceptedBatch>,
    entered: Arc<AtomicUsize>,
    changed: Arc<Notify>,
}
impl ProcessOutput for QueuedOutput {
    type Reservation = mpsc::OwnedPermit<AcceptedBatch>;
    fn state(&self) -> State {
        State::Starting
    }
    fn fail(&self, _: Failure) {}
    fn reserve(
        &self,
    ) -> impl std::future::Future<Output = Result<Self::Reservation, Failure>> + Send {
        let tx = self.tx.clone();
        let entered = self.entered.clone();
        let changed = self.changed.clone();
        async move {
            entered.fetch_add(1, Ordering::SeqCst);
            changed.notify_one();
            tx.reserve_owned().await.map_err(|_| Failure::Pipe)
        }
    }
    fn publish(&self, permit: Self::Reservation, batch: AcceptedBatch) {
        permit.send(batch);
    }
}
fn layout() -> TransportLayout {
    TransportLayout {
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
    }
}
fn input() -> (Vec<u8>, Vec<[u8; TS]>) {
    let mut bytes = test_fixtures::ready_output_fixture(0);
    let video = test_fixtures::video_access_packet(256);
    bytes.extend_from_slice(&video);
    bytes.extend_from_slice(&video);
    let expected = bytes.as_slice().as_chunks::<TS>().0.to_vec();
    (bytes, expected)
}
#[tokio::test]
async fn output_boundary_preserves_opening_and_continuation_batches() {
    let (bytes, expected) = input();
    let (tx, mut rx) = mpsc::channel(4);
    let output = QueuedOutput {
        tx,
        entered: Arc::new(AtomicUsize::new(0)),
        changed: Arc::new(Notify::new()),
    };
    let progress = Arc::new(Progress::default());
    *progress.publishing.lock().unwrap() = true;
    let (_cancel, cancel) = watch::channel(false);
    let result = stdout_pump(
        bytes.as_slice(),
        layout(),
        output,
        cancel,
        progress,
        Observer::default(),
    )
    .await;
    assert_eq!(
        result,
        Err(Failure::Pipe),
        "live stdout EOF remains terminal"
    );
    assert_eq!(
        rx.recv().await.unwrap().iter().copied().collect::<Vec<_>>(),
        expected[..3]
    );
    assert_eq!(
        rx.recv().await.unwrap().iter().copied().collect::<Vec<_>>(),
        expected[3..]
    );
    assert!(rx.try_recv().is_err());
}
#[tokio::test]
async fn output_capacity_wait_releases_publication_lock_and_observes_cancel() {
    let (bytes, expected) = input();
    let (tx, mut rx) = mpsc::channel(1);
    let entered = Arc::new(AtomicUsize::new(0));
    let changed = Arc::new(Notify::new());
    let output = QueuedOutput {
        tx,
        entered: entered.clone(),
        changed: changed.clone(),
    };
    let progress = Arc::new(Progress::default());
    *progress.publishing.lock().unwrap() = true;
    let (cancel, cancel_rx) = watch::channel(false);
    let state = progress.clone();
    let pump = tokio::spawn(async move {
        stdout_pump(
            bytes.as_slice(),
            layout(),
            output,
            cancel_rx,
            state,
            Observer::default(),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let waiting = changed.notified();
            tokio::pin!(waiting);
            waiting.as_mut().enable();
            if entered.load(Ordering::SeqCst) >= 2 {
                break;
            }
            waiting.await;
        }
    })
    .await
    .expect("second output reservation not reached");
    let lock_free = progress.publishing.try_lock().is_ok();
    cancel.send_replace(true);
    let result = tokio::time::timeout(Duration::from_secs(1), pump)
        .await
        .expect("capacity-wait cancellation wedged")
        .unwrap();
    assert_eq!(result, Ok(()));
    assert!(
        lock_free,
        "publication lock held during output capacity wait"
    );
    assert_eq!(
        rx.recv().await.unwrap().iter().copied().collect::<Vec<_>>(),
        expected[..3]
    );
    assert!(
        rx.try_recv().is_err(),
        "canceled continuation was published"
    );
}
#[tokio::test]
async fn output_reservation_rechecks_fence_after_capacity_is_released() {
    let (bytes, expected) = input();
    let (tx, mut rx) = mpsc::channel(1);
    let entered = Arc::new(AtomicUsize::new(0));
    let changed = Arc::new(Notify::new());
    let output = QueuedOutput {
        tx,
        entered: entered.clone(),
        changed: changed.clone(),
    };
    let progress = Arc::new(Progress::default());
    *progress.publishing.lock().unwrap() = true;
    let (_cancel, cancel_rx) = watch::channel(false);
    let state = progress.clone();
    let pump = tokio::spawn(async move {
        stdout_pump(
            bytes.as_slice(),
            layout(),
            output,
            cancel_rx,
            state,
            Observer::default(),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let waiting = changed.notified();
            tokio::pin!(waiting);
            waiting.as_mut().enable();
            if entered.load(Ordering::SeqCst) >= 2 {
                break;
            }
            waiting.await;
        }
    })
    .await
    .expect("second reservation not reached");
    *progress.publishing.lock().unwrap() = false;
    let first = rx.recv().await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(1), pump)
        .await
        .expect("fenced reservation wedged")
        .unwrap();
    assert_eq!(first.iter().copied().collect::<Vec<_>>(), expected[..3]);
    assert_eq!(result, Ok(()));
    assert!(
        rx.try_recv().is_err(),
        "retired output published after capacity returned"
    );
}
