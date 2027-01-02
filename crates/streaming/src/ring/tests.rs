use super::*;
use crate::{session::Session, worker::CleanupTracker};
use std::time::Duration;
use stream_core::{LivePositionStats, SourceStats, StreamMetadata, TsSource};
use tokio::sync::mpsc;

struct Feed {
    rx: mpsc::Receiver<(Bytes, bool, Option<u64>)>,
    gap: bool,
    generation: Option<u64>,
}
#[async_trait::async_trait]
impl TsSource for Feed {
    async fn next(&mut self) -> Option<Bytes> {
        let (bytes, gap, generation) = self.rx.recv().await?;
        self.gap = gap;
        self.generation = generation;
        Some(bytes)
    }
    fn take_discontinuity(&mut self) -> bool {
        std::mem::take(&mut self.gap)
    }
    fn chunk_generation(&self) -> Option<u64> {
        self.generation
    }
    fn stats(&self) -> SourceStats {
        SourceStats {
            livepos: self.generation.map(|_| LivePositionStats {
                delivered: Some(1),
                last: Some(1),
                ..Default::default()
            }),
            ..Default::default()
        }
    }
    fn metadata(&self) -> StreamMetadata {
        StreamMetadata {
            bitrate: Some(188),
            ..Default::default()
        }
    }
}

type Input = mpsc::Sender<(Bytes, bool, Option<u64>)>;

fn start(target_ms: u64, cap: usize) -> (Input, Arc<Session>, CleanupTracker) {
    let (tx, rx) = mpsc::channel(64);
    let tracker = CleanupTracker::default();
    let source = Feed {
        rx,
        gap: false,
        generation: None,
    };
    let session = Session::start_ring(
        Box::new(source),
        RingConfig {
            startup: StartupBufferConfig {
                target_ms,
                timeout_ms: 5000,
                ..Default::default()
            },
            depth: 64,
            max_bytes: cap,
        },
        &tracker,
        Some(std::time::Instant::now()),
    );
    (tx, session, tracker)
}

fn payload(n: u8) -> Bytes {
    Bytes::from(vec![n; 188])
}
async fn send(tx: &Input, n: u8) {
    tx.send((payload(n), false, None)).await.unwrap();
    tokio::task::yield_now().await;
}
async fn data(rx: &mut Receiver, n: u8) {
    assert_eq!(rx.recv().await.unwrap(), StreamEvent::Data(payload(n)));
}

#[tokio::test(start_paused = true)]
async fn cold_window_opens_atomically_and_hls_boundary_does_not_move() {
    let (tx, session, _tracker) = start(3000, 188 * 10);
    let mut cold = session.raw_receiver();
    let mut viewer = session.subscribe();
    send(&tx, 1).await;
    assert!(!session.output_started());
    assert_eq!(session.output_idle(), None);
    assert_eq!(session.stats().await.buffer_ms, 1000);
    assert_eq!(session.ring_stats().retained_bytes, 188);
    assert_eq!(cold.try_recv(), Err(TryRecvError::Empty));
    for _ in 0..5 {
        assert!(futures::poll!(Box::pin(cold.recv())).is_pending());
    }
    send(&tx, 2).await;
    send(&tx, 3).await;
    assert!(session.output_started());
    send(&tx, 4).await;
    let mut late = session.raw_receiver();
    send(&tx, 5).await;
    for n in 1..=4 {
        data(&mut cold, n).await;
        data(&mut late, n).await;
        assert_eq!(cold.replay_complete(), n >= 3);
        assert_eq!(late.replay_complete(), n >= 4);
    }
    assert_eq!(session.ring_stats().max_viewer_lag_ms, 5000);
    data(&mut viewer.rx, 1).await;
    assert_eq!(session.ring_stats().max_viewer_lag_ms, 4000);
    let mut second = session.subscribe();
    data(&mut second.rx, 3).await;
    assert!(session.stop().await);
}

#[tokio::test]
async fn paused_viewers_and_packager_do_not_block_or_pin_the_history() {
    let (tx, session, _tracker) = start(3000, 188 * 4);
    let mut paused: Vec<_> = (0..64).map(|_| session.subscribe()).collect();
    let mut packager = session.raw_receiver();
    let mut fast = session.subscribe();
    for n in 1..=20 {
        send(&tx, n).await;
        if n == 3 {
            data(&mut fast.rx, 1).await;
            data(&mut fast.rx, 2).await;
        }
        if n >= 3 {
            data(&mut fast.rx, n).await;
        }
        assert!(session.ring_stats().retained_bytes <= 188 * 4);
    }
    for rx in paused.iter_mut().map(|s| &mut s.rx) {
        assert_eq!(rx.recv().await, Err(RecvError::Lagged(17)));
        data(rx, 18).await;
        data(rx, 19).await;
        data(rx, 20).await;
    }
    assert_eq!(packager.recv().await, Err(RecvError::Lagged(18)));
    data(&mut packager, 19).await;
    data(&mut packager, 20).await;
    assert!(packager.replay_complete());
    drop(tx);
    assert_eq!(fast.rx.recv().await, Err(RecvError::Closed));
    assert_eq!(session.raw_receiver().recv().await, Err(RecvError::Closed));
    assert!(session.stop().await);
}

#[tokio::test]
async fn zero_target_starts_at_head_and_limits_media_time() {
    let (tx, session, _tracker) = start(0, 188 * 100);
    for n in 1..=8 {
        send(&tx, n).await;
    }
    assert_eq!(session.ring_stats().retained_ms, 5000);
    let mut reader = session.raw_receiver();
    assert_eq!(reader.try_recv(), Err(TryRecvError::Empty));
    send(&tx, 9).await;
    data(&mut reader, 9).await;
    assert!(session.stop().await);
}

#[tokio::test]
async fn oversize_input_is_split_and_detached_and_idle_grace_keeps_history() {
    let (tx, session, _tracker) = start(20_000, 188 * 2);
    let mut sub = session.subscribe();
    let bytes = Bytes::from(vec![7; 188 * 5]);
    let owner = bytes.as_ptr();
    tx.send((bytes, false, None)).await.unwrap();
    for size in [376, 376, 188] {
        let StreamEvent::Data(bytes) = sub.rx.recv().await.unwrap() else {
            panic!()
        };
        assert_ne!(bytes.as_ptr(), owner);
        assert_eq!(bytes.len(), size);
        assert!(session.ring_stats().retained_bytes <= 376);
    }
    drop(sub);
    send(&tx, 8).await;
    assert_eq!(session.ring_stats().retained_bytes, 376);
    let _support = session.support_pin();
    send(&tx, 9).await;
    assert_eq!(session.ring_stats().retained_bytes, 188);
    assert!(session.stop().await);
}

#[tokio::test(start_paused = true)]
async fn converter_input_at_head_cannot_release_output_and_recovery_discards_old_startup() {
    let (tx, session, _tracker) = start(20_000, 188 * 32);
    let mut cold = session.subscribe();
    tx.send((payload(1), false, Some(1))).await.unwrap();
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(3)).await;
    assert!(!session.output_started());
    tx.send((payload(2), true, Some(2))).await.unwrap();
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(cold.rx.recv().await.unwrap(), StreamEvent::Discontinuity);
    assert_eq!(
        cold.rx.recv().await.unwrap(),
        StreamEvent::NormalizedData {
            bytes: payload(2),
            generation: 2
        }
    );
    tx.send((payload(3), true, Some(3))).await.unwrap();
    tokio::task::yield_now().await;
    let mut late = session.raw_receiver();
    assert_eq!(late.recv().await.unwrap(), StreamEvent::Discontinuity);
    assert_eq!(
        late.recv().await.unwrap(),
        StreamEvent::NormalizedData {
            bytes: payload(3),
            generation: 3
        }
    );
    assert!(session.stop().await);
}

#[tokio::test]
async fn byte_limited_cold_start_leaves_room_for_new_input() {
    let (tx, session, _tracker) = start(20_000, 10 * 188);
    let mut cold = session.subscribe();
    for n in 1..=8 {
        send(&tx, n).await;
    }
    assert!(session.output_started());
    let mut hls = session.raw_receiver();
    for n in 9..=10 {
        send(&tx, n).await;
    }
    data(&mut cold.rx, 1).await;
    data(&mut hls, 1).await;
    assert!(session.stop().await);
}

#[tokio::test]
async fn long_audio_piece_does_not_evict_the_first_at_release() {
    let (tx, session, _tracker) = start(20_000, 100 * 188);
    let mut cold = session.subscribe();
    for n in 1..=2 {
        tx.send((Bytes::from(vec![n; 16 * 188]), false, None))
            .await
            .unwrap();
    }
    for (n, packets) in [(1, 16), (2, 4), (2, 5), (2, 5), (2, 2)] {
        let expected = Bytes::from(vec![n; packets * 188]);
        assert_eq!(cold.rx.recv().await.unwrap(), StreamEvent::Data(expected));
        assert!(session.ring_stats().retained_ms <= 25_000);
    }
    assert!(session.stop().await);
}

#[test]
fn entry_limited_lag_recovery_and_slow_packager_restart_have_headroom() {
    let ring = Ring::new(RingConfig {
        startup: StartupBufferConfig::default(),
        max_bytes: 8 << 20,
        depth: 1,
    });
    let reader = |kind| Receiver::subscribe(&Arc::downgrade(&ring), kind);
    let mut ts = reader(ReaderKind::Viewer);
    let mut hls = reader(ReaderKind::NativeHls);
    ring.release(VecDeque::new(), 0);
    for n in 1..=40 {
        ring.append(payload(n).into());
    }
    let mut late = reader(ReaderKind::NativeHls);
    let mut converter = reader(ReaderKind::Converter);
    assert_eq!(ts.try_recv(), Err(TryRecvError::Lagged(16)));
    assert_eq!(hls.try_recv(), Err(TryRecvError::Lagged(24)));
    ring.append(payload(41).into());
    for r in [&mut late, &mut ts] {
        assert_eq!(r.try_recv(), Ok(StreamEvent::Data(payload(17))));
    }
    assert_eq!(converter.try_recv(), Ok(StreamEvent::Data(payload(25))));
    // A converter may take longer than the entire retained interval to restart.
    for n in 42..=100 {
        ring.append(payload(n).into());
    }
    assert_eq!(hls.try_recv(), Ok(StreamEvent::Data(payload(85))));
    assert!(hls.replay_complete());
}

#[tokio::test]
async fn time_limited_late_packager_has_room_for_more_media() {
    let (tx, session, _tracker) = start(20_000, 100 * 188);
    for n in 1..=25 {
        send(&tx, n).await;
    }
    let mut hls = session.raw_receiver();
    send(&tx, 26).await;
    data(&mut hls, 2).await;
    assert!(session.stop().await);
}

#[tokio::test]
async fn delayed_converter_keeps_time_and_byte_headroom() {
    for (cap, first) in [(100, 6), (8, 22)] {
        let (tx, session, _tracker) = start(20_000, cap * 188);
        for n in 1..=25 {
            send(&tx, n).await;
        }
        let mut converter = session.converter_receiver();
        for n in 26..=29 {
            send(&tx, n).await;
        }
        data(&mut converter, first).await;
        assert!(session.stop().await);
    }
}
