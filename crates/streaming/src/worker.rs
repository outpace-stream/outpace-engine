//! Owned worker cleanup: cancellation, join transfer to one coordinator per tracker, drain,
//! and source shutdown that retains a failed source's reservation.

use std::future::Future;
use std::sync::{Arc, Mutex as StdMutex};
use stream_core::TsSource;
use tokio::sync::watch;
use tokio::task::JoinHandle;

pub type FailedSources = Arc<StdMutex<Vec<Box<dyn TsSource>>>>;

#[derive(Debug)]
enum CleanupJob {
    Join(JoinHandle<()>, watch::Sender<bool>),
    Close,
}

struct CleanupCoordinator {
    sender: tokio::sync::mpsc::UnboundedSender<CleanupJob>,
    // Shared polling keeps the coordinator join owned if a shutdown caller is cancelled.
    join: futures::future::Shared<futures::future::BoxFuture<'static, ()>>,
}

pub struct WorkerControl {
    cancel: watch::Sender<bool>,
    join: Option<JoinHandle<()>>,
    completed: watch::Receiver<bool>,
    done: Option<watch::Sender<bool>>,
    cleanup: tokio::sync::mpsc::UnboundedSender<CleanupJob>,
}

/// False plus a closed sender denotes failed/unknown cleanup, never completion.
pub async fn wait_cleanup(completed: &mut watch::Receiver<bool>) -> bool {
    loop {
        if *completed.borrow_and_update() {
            return true;
        }
        if completed.changed().await.is_err() {
            return false;
        }
    }
}

impl WorkerControl {
    pub fn cancellation_signal(&self) -> watch::Sender<bool> {
        self.cancel.clone()
    }

    pub fn completion_receiver(&self) -> watch::Receiver<bool> {
        self.completed.clone()
    }

    pub fn cancel(&self) {
        self.cancel.send_replace(true);
    }

    pub fn transfer(&mut self) {
        if let Some(join) = self.join.take() {
            // The coordinator is runtime-owned and exits only after every sender closes and
            // every transferred join completes. Neither HTTP cancellation nor Drop aborts it.
            self.cleanup
                .send(CleanupJob::Join(join, self.done.take().unwrap()))
                .expect("cleanup coordinator must live while controls exist");
        }
    }

    pub async fn join(mut self) -> bool {
        self.transfer();
        wait_cleanup(&mut self.completed).await
    }
}

impl Drop for WorkerControl {
    fn drop(&mut self) {
        self.cancel();
        self.transfer();
    }
}

/// Completion is registered synchronously before spawn/publication. A single coordinator per
/// manager owns transferred joins, rather than adding a monitor task to every worker. Draining
/// borrows registered completion receivers, so cancelling its caller never abandons cleanup.
#[derive(Default)]
pub struct CleanupTracker {
    pending: StdMutex<Vec<watch::Receiver<bool>>>,
    failed: Arc<std::sync::atomic::AtomicBool>,
    failed_sources: FailedSources,
    coordinator: StdMutex<Option<CleanupCoordinator>>,
}

/// Transfer a failed source intact; partial shutdown must not free its reservation.
pub async fn shutdown_source(
    mut source: Box<dyn TsSource>,
    failed_sources: &FailedSources,
) -> Result<(), Box<dyn std::any::Any + Send>> {
    use futures::FutureExt;
    match std::panic::AssertUnwindSafe(source.shutdown())
        .catch_unwind()
        .await
    {
        Ok(()) => Ok(()),
        Err(panic) => {
            failed_sources.lock().unwrap().push(source);
            logging::alog!(
                "[session] source cleanup failed; reservation retained until manager destruction"
            );
            Err(panic)
        }
    }
}

impl CleanupTracker {
    pub async fn dispose_source(&self, source: Box<dyn TsSource>) -> bool {
        if shutdown_source(source, &self.failed_sources).await.is_err() {
            self.failed
                .store(true, std::sync::atomic::Ordering::Release);
            false
        } else {
            true
        }
    }

    pub fn failed_sources(&self) -> FailedSources {
        self.failed_sources.clone()
    }

    /// Whether a previously started coordinator has closed its queue.
    pub fn coordinator_closed(&self) -> bool {
        self.coordinator
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|c| c.sender.is_closed())
    }

    fn coordinator(&self) -> tokio::sync::mpsc::UnboundedSender<CleanupJob> {
        use futures::future::BoxFuture;
        use futures::stream::{FuturesUnordered, StreamExt};
        use futures::FutureExt;
        let mut coordinator = self.coordinator.lock().unwrap();
        coordinator
            .get_or_insert_with(|| {
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<CleanupJob>();
                let failed = self.failed.clone();
                let task = tokio::spawn(async move {
                    let mut joins: FuturesUnordered<BoxFuture<'static, ()>> =
                        FuturesUnordered::new();
                    let mut closed = false;
                    loop {
                        tokio::select! {
                            job = rx.recv(), if !closed => match job {
                                Some(CleanupJob::Join(join, done)) => {
                                    let failed = failed.clone();
                                    joins.push(Box::pin(async move {
                                        if join.await.is_ok() {
                                            done.send_replace(true);
                                        } else {
                                            failed.store(true, std::sync::atomic::Ordering::Release);
                                            logging::alog!("[session] owned worker failed; cleanup is unconfirmed");
                                        }
                                    }));
                                },
                                Some(CleanupJob::Close) => rx.close(),
                                None => closed = true,
                            },
                            _ = joins.next(), if !joins.is_empty() => {},
                            else => break,
                        }
                    }
                });
                CleanupCoordinator {
                    sender: tx,
                    join: async move { let _ = task.await; }.boxed().shared(),
                }
            })
            .sender.clone()
    }

    pub fn spawn<F, Fut>(&self, run: F) -> WorkerControl
    where
        F: FnOnce(watch::Receiver<bool>) -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let cleanup = self.coordinator();
        let (cancel, rx) = watch::channel(false);
        let (done, completed) = watch::channel(false);
        {
            let mut pending = self.pending.lock().unwrap();
            pending.retain(|rx| !*rx.borrow());
            pending.push(completed.clone());
        }
        let join = Some(tokio::spawn(run(rx)));
        WorkerControl {
            cancel,
            join,
            done: Some(done),
            completed,
            cleanup,
        }
    }

    pub async fn drain(&self) -> bool {
        loop {
            let pending = self.pending.lock().unwrap().clone();
            for mut done in pending {
                if !wait_cleanup(&mut done).await {
                    self.failed
                        .store(true, std::sync::atomic::Ordering::Release);
                }
            }
            let mut pending = self.pending.lock().unwrap();
            pending.retain(|done| !*done.borrow() && done.has_changed().is_ok());
            if pending.is_empty() {
                break;
            }
        }
        let join = self
            .coordinator
            .lock()
            .unwrap()
            .as_ref()
            .map(|coordinator| {
                let _ = coordinator.sender.send(CleanupJob::Close);
                coordinator.join.clone()
            });
        if let Some(join) = join {
            join.await;
        }
        !self.failed.load(std::sync::atomic::Ordering::Acquire)
    }
}
