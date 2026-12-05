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
    /// The held session, once the start succeeded.
    session: Option<Weak<StreamSession>>,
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

impl WarmHold {
    /// The held session was stopped or has finished, so this hold keeps nothing running.
    fn finished(&self) -> bool {
        self.session.as_ref().is_some_and(|session| {
            session.upgrade().is_none_or(|session| {
                session.cancellation_requested() || *session.completion_receiver().borrow()
            })
        })
    }
}

impl WarmHolds {
    /// Record `generation`'s started session and move its deadline to at least `deadline`.
    fn attach(
        &self,
        key: &StreamKey,
        generation: u64,
        session: &Arc<StreamSession>,
        deadline: TokioInstant,
    ) {
        let mut holds = self.holds.lock().unwrap();
        if let Some(hold) = holds.get_mut(key) {
            if hold.generation == generation {
                hold.session = Some(Arc::downgrade(session));
                hold.deadline = hold.deadline.max(deadline);
            }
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

/// Removes its generation's hold when the holder task exits, however it exits. A no-op once
/// the hold was taken, replaced or cleared.
struct HoldGuard {
    manager: Weak<StreamManager>,
    key: StreamKey,
    generation: u64,
}

impl Drop for HoldGuard {
    fn drop(&mut self) {
        if let Some(manager) = self.manager.upgrade() {
            manager
                .warm
                .take(&self.key, self.generation, TokioInstant::now(), true);
        }
    }
}

impl StreamManager {
    /// Start `(network, id)` with no viewer, or refresh the hold of one already warming. The
    /// start runs in a background task that owns the hold, so it outlives the request. A hold
    /// whose session already finished (stopped, or ended before its holder noticed) is
    /// replaced by a new one, so a request right after a stop starts the stream again.
    pub fn start_warm(self: &Arc<Self>, network: &str, id: &str) -> WarmStart {
        let id = self.canonical_id(network, id).into_owned();
        let key: StreamKey = (network.to_owned(), id);
        let now = TokioInstant::now();
        let (cancel, cancelled) = watch::channel(());
        let (generation, replaced) = {
            let mut holds = self.warm.holds.lock().unwrap();
            let mut replaced = None;
            if let Some(hold) = holds.get_mut(&key) {
                if !hold.finished() {
                    hold.deadline = hold.deadline.max(now + WARM_HOLD);
                    return WarmStart::Refreshed;
                }
                // Dropping the old hold's cancel sender ends its holder.
                replaced = holds.remove(&key);
            }
            let generation = self.warm.generation.fetch_add(1, Ordering::Relaxed);
            holds.insert(
                key.clone(),
                WarmHold {
                    generation,
                    deadline: now + WARM_HOLD,
                    session: None,
                    _cancel: cancel,
                },
            );
            (generation, replaced)
        };
        drop(replaced);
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
        let manager = Arc::downgrade(&self);
        let _guard = HoldGuard {
            manager: manager.clone(),
            key: key.clone(),
            generation,
        };
        let started = tokio::select! {
            biased;
            // Shutdown or a replacement dropped the hold: an owned start still settles on its own.
            _ = cancelled.changed() => return,
            started = self.acquire_support(&key.0, &key.1) => started,
        };
        let pin = match started {
            Ok(pin) => pin,
            Err(error) => {
                // The guard removes the hold, so the next request starts afresh.
                let _ = outcome.send(Err(error));
                return;
            }
        };
        let _ = outcome.send(Ok(()));
        crate::alog!("[manager] warm hold started: network={}", key.0);
        // The hold counts from when the stream is up, not only from the request.
        self.warm.attach(
            &key,
            generation,
            pin.session(),
            TokioInstant::now() + WARM_HOLD,
        );
        drop(self);
        let mut completion = pin.session().completion_receiver();
        loop {
            let Some(deadline) = manager
                .upgrade()
                .and_then(|manager| manager.warm.deadline(&key, generation))
            else {
                // Shutdown cleared the hold, or a new one replaced it.
                return;
            };
            tokio::select! {
                biased;
                _ = cancelled.changed() => return,
                // The session ended (stopped or its source finished): nothing left to hold.
                _ = wait_cleanup(&mut completion) => return,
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
