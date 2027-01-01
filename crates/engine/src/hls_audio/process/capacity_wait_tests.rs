use super::progress::reserve_capacity;
use super::*;

#[tokio::test(start_paused = true)]
async fn only_polled_pending_capacity_pauses_stall_and_drop_restores_remaining_time() {
    let progress = Arc::new(Progress::default());
    let start = Instant::now();
    progress.clock.lock().unwrap().pending(start);
    let (tx, mut rx) = mpsc::channel::<u8>(1);
    tx.send(1).await.unwrap();
    let observer = Observer::default();
    let mut waiting = Box::pin(reserve_capacity(
        tx.clone().reserve_owned(),
        progress.clone(),
        &observer,
    ));
    assert_eq!(
        progress.clock.lock().unwrap().deadline(),
        Some(start + STALL)
    );
    assert!(matches!(
        futures::poll!(&mut waiting),
        std::task::Poll::Pending
    ));
    assert!(progress.clock.lock().unwrap().deadline().is_none());
    tokio::time::advance(Duration::from_secs(60)).await;
    // Drop the future itself, not merely a pinned reference.
    drop(waiting);
    assert_eq!(
        progress.clock.lock().unwrap().deadline(),
        Some(start + Duration::from_secs(60) + STALL)
    );
    rx.recv().await.unwrap();
    let permit = tx.reserve_owned().await.unwrap();
    permit.send(2);
    assert_eq!(rx.recv().await, Some(2));
}

#[tokio::test(start_paused = true)]
async fn ready_capacity_never_refreshes_the_oldest_pending_stall_deadline() {
    let progress = Arc::new(Progress::default());
    let start = Instant::now();
    progress.clock.lock().unwrap().pending(start);
    tokio::time::advance(Duration::from_secs(20)).await;
    reserve_capacity(
        std::future::ready(()),
        progress.clone(),
        &Observer::default(),
    )
    .await;
    assert_eq!(
        progress.clock.lock().unwrap().deadline(),
        Some(start + STALL)
    );
}
