//! Process-wide memory of a source that is down (#611, spec §7.2 "Outage memory").
//!
//! When a lookup finds a source unavailable (unreachable, timed out, or only unusable replies,
//! never a rejection), the source is remembered as down for every name, not only the one that
//! failed. While it is remembered, the chain serves a name that has a saved copy from that copy
//! at once instead of waiting through the source again. Names without a saved copy still ask
//! the source in the foreground: the memory never fails a lookup that a real attempt might
//! have answered.
//!
//! The source is retried by such a lookup, at most once per backoff window, and only when
//! someone is resolving a name: no timer runs while the process is idle. The lookup waits up to
//! [`RETRY_BUDGET`] for the retry, so a recovered source serves it fresh data; otherwise it
//! uses the saved copy and the retry finishes in the background. The window starts at
//! [`BASE_BACKOFF`] and doubles after each retry that finds the source still down, up to
//! [`MAX_BACKOFF`]. Any answer from the source clears the memory. A memory that nothing has
//! confirmed for [`MEMORY`] is forgotten, so a lookup after a quiet spell asks the source in
//! the foreground again rather than trusting an old outage.
//!
//! Every lookup takes an [`Epoch`] when it starts. An answer advances the epoch, and a failure
//! reported under an older epoch is ignored: a slow failing lookup cannot bring back an outage
//! that a newer answer ended.
//!
//! The timings are those of the AceStream catalog, the first source to use this memory.

use std::sync::Mutex;
use std::time::Duration;
use tokio::time::Instant;

/// The first window after an outage, in which no lookup with a saved copy asks the source.
/// For the catalog it matches the old per-id outage marker, which covered a compat start's
/// prepare and open.
const BASE_BACKOFF: Duration = Duration::from_secs(30);
/// The longest window between retries while the catalog stays down. It bounds how long, after
/// the catalog recovers, starts of other saved ids keep using saved copies without asking: at
/// most a minute. The price is at most one catalog lookup a minute during a long outage, and
/// only while streams are being started.
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// How long the start that claims a retry waits for it before using its saved descriptor.
/// Healthy catalog hosts answer in 0.2 to 0.6 s, so a recovered catalog normally answers in
/// time; while the catalog is still down, this is the only extra wait, once per window.
pub const RETRY_BUDGET: Duration = Duration::from_secs(1);
/// A claimed retry that has not reported by now (a lookup lasts at most 16 s) is treated as
/// lost, for example a foreground retry refused for capacity, so another start may claim one.
const RETRY_STALE: Duration = Duration::from_secs(60);
/// How long an unconfirmed outage is remembered. Longer than [`MAX_BACKOFF`], so a busy daemon
/// keeps retrying, while an idle one forgets.
const MEMORY: Duration = Duration::from_secs(10 * 60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Outage {
    /// When a lookup last found the source unavailable.
    confirmed_at: Instant,
    /// The current window: starts in it use saved copies without a retry.
    backoff: Duration,
    /// When the running retry was claimed.
    retrying: Option<Instant>,
}

/// The answers seen when a lookup started; see the module docs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Epoch(u64);

#[derive(Default)]
struct State {
    outage: Option<Outage>,
    /// Advanced by every answer.
    epoch: u64,
}

/// What a lookup whose name has a saved copy should do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Remembered {
    /// No outage is remembered: ask the source in the foreground.
    No,
    /// Use the saved copy and leave the source alone.
    Outage,
    /// Retry the source, waiting up to [`RETRY_BUDGET`] before using the saved copy.
    /// The caller now owns the retry and must report its result with [`DownMemory::note`]
    /// or [`DownMemory::clear`].
    RetryDue,
}

/// See the module docs. Cheap to query: one uncontended mutex.
#[derive(Default)]
pub struct DownMemory(Mutex<State>);

impl DownMemory {
    /// Whether an outage is remembered, claiming the background retry when one is due.
    pub fn remembered(&self) -> Remembered {
        self.remembered_at(Instant::now())
    }

    /// Whether an outage is remembered, without claiming a retry.
    pub fn is_remembered(&self) -> bool {
        let now = Instant::now();
        self.0
            .lock()
            .unwrap()
            .outage
            .is_some_and(|outage| now.saturating_duration_since(outage.confirmed_at) < MEMORY)
    }

    fn remembered_at(&self, now: Instant) -> Remembered {
        let mut state = self.0.lock().unwrap();
        let Some(outage) = state.outage.as_mut() else {
            return Remembered::No;
        };
        let since = now.saturating_duration_since(outage.confirmed_at);
        if since >= MEMORY {
            state.outage = None;
            return Remembered::No;
        }
        let retry_running = outage
            .retrying
            .is_some_and(|at| now.saturating_duration_since(at) < RETRY_STALE);
        if since < outage.backoff || retry_running {
            return Remembered::Outage;
        }
        outage.retrying = Some(now);
        Remembered::RetryDue
    }

    /// Taken when a lookup starts, and passed back to [`Self::note`].
    pub fn epoch(&self) -> Epoch {
        Epoch(self.0.lock().unwrap().epoch)
    }

    /// A lookup that started at `epoch` found the source unavailable. A failure after
    /// the window has passed (a retry) doubles the window; one inside it (a concurrent
    /// foreground lookup) only confirms it. An answer since `epoch` wins, and the
    /// failure is ignored. Returns whether this starts a new outage.
    pub fn note(&self, epoch: Epoch) -> bool {
        self.note_at(epoch, Instant::now())
    }

    fn note_at(&self, epoch: Epoch, now: Instant) -> bool {
        let mut state = self.0.lock().unwrap();
        if state.epoch != epoch.0 {
            return false;
        }
        let backoff = match state.outage {
            Some(outage) if now.saturating_duration_since(outage.confirmed_at) < MEMORY => {
                if now.saturating_duration_since(outage.confirmed_at) >= outage.backoff {
                    (outage.backoff * 2).min(MAX_BACKOFF)
                } else {
                    outage.backoff
                }
            }
            _ => {
                state.outage = Some(Outage {
                    confirmed_at: now,
                    backoff: BASE_BACKOFF,
                    retrying: None,
                });
                return true;
            }
        };
        state.outage = Some(Outage {
            confirmed_at: now,
            backoff,
            retrying: None,
        });
        false
    }

    /// The source answered: forget the outage, and ignore failures of lookups that started
    /// before. Returns whether an outage was remembered.
    pub fn clear(&self) -> bool {
        let mut state = self.0.lock().unwrap();
        state.epoch = state.epoch.wrapping_add(1);
        state.outage.take().is_some()
    }

    /// Move the remembered outage `by` into the past, as if that much time had passed.
    #[cfg(any(test, feature = "test-support"))]
    pub fn age_for_test(&self, by: Duration) {
        if let Some(outage) = self.0.lock().unwrap().outage.as_mut() {
            outage.confirmed_at -= by;
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn backoff_for_test(&self) -> Option<Duration> {
        self.0.lock().unwrap().outage.map(|outage| outage.backoff)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: Duration = Duration::from_secs(1);

    /// Note a failure for a lookup that started just now.
    fn fail(outage: &DownMemory, now: Instant) -> bool {
        outage.note_at(outage.epoch(), now)
    }

    #[test]
    fn nothing_is_remembered_until_an_outage() {
        let outage = DownMemory::default();
        assert_eq!(outage.remembered(), Remembered::No);
        assert!(!outage.clear());
    }

    #[test]
    fn an_outage_is_remembered_for_every_id_until_its_window_ends() {
        let outage = DownMemory::default();
        let t0 = Instant::now();
        assert!(fail(&outage, t0));
        assert_eq!(outage.remembered_at(t0), Remembered::Outage);
        assert_eq!(outage.remembered_at(t0 + 29 * S), Remembered::Outage);
        // The first start after the window owns the retry; later ones do not start another.
        assert_eq!(outage.remembered_at(t0 + 30 * S), Remembered::RetryDue);
        assert_eq!(outage.remembered_at(t0 + 31 * S), Remembered::Outage);
        assert_eq!(outage.backoff_for_test(), Some(BASE_BACKOFF));
        // A retry that never reports is given up on, and another start may claim one.
        assert_eq!(
            outage.remembered_at(t0 + 30 * S + RETRY_STALE),
            Remembered::RetryDue
        );
    }

    #[test]
    fn failed_retries_back_off_up_to_the_cap() {
        let outage = DownMemory::default();
        let mut now = Instant::now();
        fail(&outage, now);
        for expected in [60, 60, 60] {
            let window = outage.backoff_for_test().unwrap();
            now += window;
            assert_eq!(outage.remembered_at(now), Remembered::RetryDue);
            assert!(!fail(&outage, now), "a retry confirms the same outage");
            assert_eq!(outage.backoff_for_test(), Some(expected * S));
            assert_eq!(outage.remembered_at(now + S), Remembered::Outage);
        }
        assert_eq!(MAX_BACKOFF, 60 * S);
    }

    #[test]
    fn a_failure_inside_the_window_confirms_without_backing_off() {
        let outage = DownMemory::default();
        let t0 = Instant::now();
        fail(&outage, t0);
        assert!(!fail(&outage, t0 + 10 * S));
        assert_eq!(outage.backoff_for_test(), Some(BASE_BACKOFF));
        // The window restarts from the latest confirmation.
        assert_eq!(outage.remembered_at(t0 + 35 * S), Remembered::Outage);
        assert_eq!(outage.remembered_at(t0 + 40 * S), Remembered::RetryDue);
    }

    #[test]
    fn an_unconfirmed_outage_expires() {
        let outage = DownMemory::default();
        let t0 = Instant::now();
        fail(&outage, t0);
        assert_eq!(outage.remembered_at(t0 + MEMORY), Remembered::No);
        // Forgotten: the next outage starts over at the base window.
        assert!(fail(&outage, t0 + MEMORY));
        assert_eq!(outage.backoff_for_test(), Some(BASE_BACKOFF));
    }

    #[test]
    fn a_catalog_answer_clears_the_outage() {
        let outage = DownMemory::default();
        outage.note(outage.epoch());
        assert_eq!(outage.remembered(), Remembered::Outage);
        assert!(outage.clear());
        assert_eq!(outage.remembered(), Remembered::No);
        assert!(outage.note(outage.epoch()), "a later outage is a new one");
    }

    #[test]
    fn a_failure_that_started_before_an_answer_is_ignored() {
        let outage = DownMemory::default();
        let t0 = Instant::now();
        fail(&outage, t0);
        // A slow retry starts, then a concurrent lookup succeeds before the retry fails.
        let slow = outage.epoch();
        assert!(outage.clear());
        assert!(!outage.note_at(slow, t0 + 10 * S));
        assert_eq!(outage.remembered_at(t0 + 10 * S), Remembered::No);
        // Without an outage remembered, a stale failure cannot start one either.
        assert!(!outage.note_at(slow, t0 + 11 * S));
        assert_eq!(outage.backoff_for_test(), None);
        // A lookup that starts after the answer still reports normally.
        assert!(fail(&outage, t0 + 12 * S));
    }
}
