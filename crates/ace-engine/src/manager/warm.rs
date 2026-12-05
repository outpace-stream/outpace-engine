//! Viewer-less starts (`POST /streams/{network}/{id}`, issue #703).
//!
//! The idle reaper retires a session with no subscribers and no support pins on its next sweep,
//! which can come moments after the start, so a stream started with no viewer needs a hold of
//! its own. A warm hold is a support pin kept by one background task per stream until
//! [`WARM_HOLD`] has passed since the stream started or since the latest warm request,
//! whichever is later. It then releases the pin through [`StreamManager::release_support`]:
//! a session nobody else uses ends at once (reported as `idle`), and one a viewer joined keeps
//! running under the normal viewer rules.
//!
//! At most one hold exists per stream; a repeated request only moves its deadline. The start
//! itself is the ordinary owned live start, so admission limits, start-status records and
//! typed failures are exactly those of a viewer start.

use super::*;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::oneshot;
use tokio::time::Instant as TokioInstant;

/// How long a stream started without a viewer is kept after it starts, or after the latest
/// warm request, before it stops for lack of viewers.
pub const WARM_HOLD: Duration = Duration::from_secs(60);

/// The live warm holds, at most one per stream.
#[derive(Default)]
pub(super) struct WarmHolds {
    holds: StdMutex<HashMap<StreamKey, WarmHold>>,
    generation: AtomicU64,
}

struct WarmHold {
    generation: u64,
    deadline: TokioInstant,
    /// Dropping this (shutdown) ends the holder task and its pin.
    _cancel: watch::Sender<()>,
}

/// Result of a warm request.
pub enum WarmStart {
    /// A hold already existed for this stream; its deadline moved.
    Refreshed,
    /// A new hold is starting the stream; the receiver yields the start's outcome.
    Started(oneshot::Receiver<Result<(), ProviderError>>),
}

impl WarmHolds {
    /// Move `generation`'s deadline to at least `deadline`. `false` when that hold is gone.
    fn extend(&self, key: &StreamKey, generation: u64, deadline: TokioInstant) -> bool {
        let mut holds = self.holds.lock().unwrap();
        match holds.get_mut(key) {
            Some(hold) if hold.generation == generation => {
                hold.deadline = hold.deadline.max(deadline);
                true
            }
            _ => false,
        }
    }

    fn deadline(&self, key: &StreamKey, generation: u64) -> Option<TokioInstant> {
        let holds = self.holds.lock().unwrap();
        holds
            .get(key)
            .filter(|hold| hold.generation == generation)
            .map(|hold| hold.deadline)
    }

    /// Remove `generation`'s hold if its deadline has passed at `now` (or unconditionally with
    /// `force`). `true` when the caller should release its pin.
    fn take(&self, key: &StreamKey, generation: u64, now: TokioInstant, force: bool) -> bool {
        let mut holds = self.holds.lock().unwrap();
        match holds.get(key) {
            Some(hold) if hold.generation == generation => {
                if force || hold.deadline <= now {
                    holds.remove(key);
                    true
                } else {
                    false
                }
            }
            // Gone (shutdown) or replaced: nothing of ours to remove.
            _ => force,
        }
    }

    pub(super) fn clear(&self) {
        // Drop the cancel senders outside the lock.
        let holds = std::mem::take(&mut *self.holds.lock().unwrap());
        drop(holds);
    }
}

impl StreamManager {
    /// Start `(network, id)` with no viewer, or refresh the hold of one already warming. The
    /// start runs in a background task that owns the hold, so it outlives the request.
    pub fn start_warm(self: &Arc<Self>, network: &str, id: &str) -> WarmStart {
        let id = self.canonical_id(network, id).into_owned();
        let key: StreamKey = (network.to_owned(), id);
        let now = TokioInstant::now();
        let (cancel, cancelled) = watch::channel(());
        let generation = {
            let mut holds = self.warm.holds.lock().unwrap();
            if let Some(hold) = holds.get_mut(&key) {
                hold.deadline = hold.deadline.max(now + WARM_HOLD);
                return WarmStart::Refreshed;
            }
            let generation = self.warm.generation.fetch_add(1, Ordering::Relaxed);
            holds.insert(
                key.clone(),
                WarmHold {
                    generation,
                    deadline: now + WARM_HOLD,
                    _cancel: cancel,
                },
            );
            generation
        };
        let (outcome, receiver) = oneshot::channel();
        tokio::spawn(self.clone().hold_warm(key, generation, cancelled, outcome));
        WarmStart::Started(receiver)
    }

    async fn hold_warm(
        self: Arc<Self>,
        key: StreamKey,
        generation: u64,
        mut cancelled: watch::Receiver<()>,
        outcome: oneshot::Sender<Result<(), ProviderError>>,
    ) {
        let started = tokio::select! {
            biased;
            // Shutdown dropped the hold: an owned start still settles on its own.
            _ = cancelled.changed() => return,
            started = self.acquire_support(&key.0, &key.1) => started,
        };
        let pin = match started {
            Ok(pin) => pin,
            Err(error) => {
                self.warm.take(&key, generation, TokioInstant::now(), true);
                let _ = outcome.send(Err(error));
                return;
            }
        };
        let _ = outcome.send(Ok(()));
        crate::alog!("[manager] warm hold started: network={}", key.0);
        // The hold counts from when the stream is up, not only from the request.
        self.warm
            .extend(&key, generation, TokioInstant::now() + WARM_HOLD);
        let manager = Arc::downgrade(&self);
        drop(self);
        let mut completion = pin.session().completion_receiver();
        loop {
            let Some(deadline) = manager
                .upgrade()
                .and_then(|manager| manager.warm.deadline(&key, generation))
            else {
                // Shutdown cleared the hold; it stops the session itself.
                return;
            };
            tokio::select! {
                biased;
                _ = cancelled.changed() => return,
                // The session ended (stopped or its source finished): nothing left to hold.
                _ = wait_cleanup(&mut completion) => {
                    if let Some(manager) = manager.upgrade() {
                        manager.warm.take(&key, generation, TokioInstant::now(), true);
                    }
                    return;
                }
                _ = tokio::time::sleep_until(deadline) => {}
            }
            let Some(strong) = manager.upgrade() else {
                return;
            };
            if strong
                .warm
                .take(&key, generation, TokioInstant::now(), false)
            {
                let retired = strong.release_support(&key.0, &key.1, pin).await;
                crate::alog!(
                    "[manager] warm hold ended: network={} retired={}",
                    key.0,
                    matches!(retired, Ok(true))
                );
                return;
            }
        }
    }
}
