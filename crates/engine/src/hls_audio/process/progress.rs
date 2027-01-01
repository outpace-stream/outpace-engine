//! Stall deadlines and publication fencing shared by pumps and supervisor.

use super::{Observer, STALL};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use tokio::time::Instant;

/// Only valid *complete* output packets retire accepted input. More input never
/// refreshes the oldest pending deadline. Empty, fully drained sources stay idle.
#[derive(Default)]
pub(super) struct StallClock {
    pending: bool,
    accepted: bool,
    since: Option<Instant>,
    capacity_paused: Option<Instant>,
}
impl StallClock {
    pub(super) fn pending(&mut self, now: Instant) {
        self.pending = true;
        self.since.get_or_insert(now);
    }
    pub(super) fn accepted(&mut self) {
        self.accepted = true;
    }
    pub(super) fn drained(&mut self) {
        self.pending = false;
        if !self.accepted {
            self.since = None;
        }
    }
    pub(super) fn output(&mut self, now: Instant) {
        self.accepted = false;
        self.since = self.pending.then_some(now);
    }
    fn pause_capacity(&mut self, now: Instant) {
        self.capacity_paused.get_or_insert(now);
    }
    fn resume_capacity(&mut self, now: Instant) {
        if let Some(paused) = self.capacity_paused.take() {
            if let Some(since) = self.since.as_mut() {
                *since += now.saturating_duration_since(paused.max(*since));
            }
        }
    }
    pub(super) fn deadline(&self) -> Option<Instant> {
        if self.capacity_paused.is_some() {
            None
        } else {
            self.since.map(|t| t + STALL)
        }
    }
}

#[derive(Default)]
pub(super) struct Progress {
    pub(super) clock: Mutex<StallClock>,
    pub(super) changed: Notify,
    // Publication and teardown share this lock: no feed can follow fencing.
    pub(super) publishing: Mutex<bool>,
}

// A ready reservation does not alter the stall clock. Only an observed Pending
// pauses it; Drop resumes even when select cancellation discards the future.
struct CapacityPause {
    progress: Arc<Progress>,
    paused: bool,
}
impl Drop for CapacityPause {
    fn drop(&mut self) {
        if self.paused {
            self.progress
                .clock
                .lock()
                .unwrap()
                .resume_capacity(Instant::now());
            self.progress.changed.notify_one();
        }
    }
}
pub(super) async fn reserve_capacity<F: std::future::Future>(
    future: F,
    progress: Arc<Progress>,
    _observer: &Observer,
) -> F::Output {
    let mut pause = CapacityPause {
        progress,
        paused: false,
    };
    tokio::pin!(future);
    std::future::poll_fn(|cx| {
        let result = future.as_mut().poll(cx);
        if result.is_pending() && !pause.paused {
            #[cfg(test)]
            {
                _observer.counters.lock().unwrap().capacity_waits += 1;
            }
            pause
                .progress
                .clock
                .lock()
                .unwrap()
                .pause_capacity(Instant::now());
            pause.paused = true;
            pause.progress.changed.notify_one();
        }
        result
    })
    .await
}
