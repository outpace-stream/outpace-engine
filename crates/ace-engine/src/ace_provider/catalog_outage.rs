//! Process-wide memory of a catalog outage (#611).
//!
//! When a content-id lookup finds every catalog host unavailable (unreachable, timed out, or
//! only unusable replies, never a rejection), the catalog is remembered as down for every id,
//! not only the one that failed. While it is remembered, a start whose id has a saved
//! descriptor uses it at once instead of waiting through the catalog hosts again. Ids without a
//! saved descriptor still ask the catalog in the foreground: the memory never fails a start
//! that a real attempt might have resolved.
//!
//! The catalog is retried in the background by such a start, at most once per backoff window,
//! and only when someone is starting a stream: no timer runs while the daemon is idle. The
//! window starts at [`BASE_BACKOFF`] and doubles after each retry that finds the catalog still
//! down, up to [`MAX_BACKOFF`]. Any catalog answer clears the memory. A memory that nothing has
//! confirmed for [`MEMORY`] is forgotten, so a start after a quiet spell asks the catalog in the
//! foreground again rather than trusting an old outage.

use std::sync::Mutex;
use std::time::Duration;
use tokio::time::Instant;

/// The first window after an outage, in which no lookup with a saved descriptor asks the
/// catalog. It matches the old per-id outage marker, which covered a compat start's prepare
/// and open.
const BASE_BACKOFF: Duration = Duration::from_secs(30);
/// The longest window between background retries while the catalog stays down.
const MAX_BACKOFF: Duration = Duration::from_secs(5 * 60);
/// A claimed retry that has not reported by now (a lookup lasts at most 16 s) is treated as
/// lost, for example a foreground retry refused for capacity, so another start may claim one.
const RETRY_STALE: Duration = Duration::from_secs(60);
/// How long an unconfirmed outage is remembered. Longer than [`MAX_BACKOFF`], so a busy daemon
/// keeps retrying in the background, while an idle one forgets.
const MEMORY: Duration = Duration::from_secs(10 * 60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Outage {
    /// When a lookup last found every host unavailable.
    confirmed_at: Instant,
    /// The current window: starts in it use saved descriptors without a retry.
    backoff: Duration,
    /// When the running retry was claimed.
    retrying: Option<Instant>,
}

/// What a start whose id has a saved descriptor should do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Remembered {
    /// No outage is remembered: ask the catalog in the foreground.
    No,
    /// Use the saved descriptor and leave the catalog alone.
    Outage,
    /// Use the saved descriptor and retry the catalog in the background. The caller now owns
    /// the retry and must report its result with [`CatalogOutage::note`] or
    /// [`CatalogOutage::clear`].
    RetryDue,
}

/// See the module docs. Cheap to query: one uncontended mutex.
#[derive(Default)]
pub(crate) struct CatalogOutage(Mutex<Option<Outage>>);

impl CatalogOutage {
    /// Whether an outage is remembered, claiming the background retry when one is due.
    pub(crate) fn remembered(&self) -> Remembered {
        self.remembered_at(Instant::now())
    }

    fn remembered_at(&self, now: Instant) -> Remembered {
        let mut state = self.0.lock().unwrap();
        let Some(outage) = state.as_mut() else {
            return Remembered::No;
        };
        let since = now.saturating_duration_since(outage.confirmed_at);
        if since >= MEMORY {
            *state = None;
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

    /// A lookup found every catalog host unavailable. A failure after the window has passed
    /// (a retry) doubles the window; one inside it (a concurrent foreground lookup) only
    /// confirms it. Returns whether this starts a new outage.
    pub(crate) fn note(&self) -> bool {
        self.note_at(Instant::now())
    }

    fn note_at(&self, now: Instant) -> bool {
        let mut state = self.0.lock().unwrap();
        let backoff = match *state {
            Some(outage) if now.saturating_duration_since(outage.confirmed_at) < MEMORY => {
                if now.saturating_duration_since(outage.confirmed_at) >= outage.backoff {
                    (outage.backoff * 2).min(MAX_BACKOFF)
                } else {
                    outage.backoff
                }
            }
            _ => {
                *state = Some(Outage {
                    confirmed_at: now,
                    backoff: BASE_BACKOFF,
                    retrying: None,
                });
                return true;
            }
        };
        *state = Some(Outage {
            confirmed_at: now,
            backoff,
            retrying: None,
        });
        false
    }

    /// The catalog answered: forget the outage. Returns whether one was remembered.
    pub(crate) fn clear(&self) -> bool {
        self.0.lock().unwrap().take().is_some()
    }

    /// Move the remembered outage `by` into the past, as if that much time had passed.
    #[cfg(test)]
    pub(crate) fn age_for_test(&self, by: Duration) {
        if let Some(outage) = self.0.lock().unwrap().as_mut() {
            outage.confirmed_at -= by;
        }
    }

    #[cfg(test)]
    pub(crate) fn backoff_for_test(&self) -> Option<Duration> {
        self.0.lock().unwrap().map(|outage| outage.backoff)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: Duration = Duration::from_secs(1);

    #[test]
    fn nothing_is_remembered_until_an_outage() {
        let outage = CatalogOutage::default();
        assert_eq!(outage.remembered(), Remembered::No);
        assert!(!outage.clear());
    }

    #[test]
    fn an_outage_is_remembered_for_every_id_until_its_window_ends() {
        let outage = CatalogOutage::default();
        let t0 = Instant::now();
        assert!(outage.note_at(t0));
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
        let outage = CatalogOutage::default();
        let mut now = Instant::now();
        outage.note_at(now);
        for expected in [60, 120, 240, 300, 300] {
            let window = outage.backoff_for_test().unwrap();
            now += window;
            assert_eq!(outage.remembered_at(now), Remembered::RetryDue);
            assert!(!outage.note_at(now), "a retry confirms the same outage");
            assert_eq!(outage.backoff_for_test(), Some(expected * S));
            assert_eq!(outage.remembered_at(now + S), Remembered::Outage);
        }
    }

    #[test]
    fn a_failure_inside_the_window_confirms_without_backing_off() {
        let outage = CatalogOutage::default();
        let t0 = Instant::now();
        outage.note_at(t0);
        assert!(!outage.note_at(t0 + 10 * S));
        assert_eq!(outage.backoff_for_test(), Some(BASE_BACKOFF));
        // The window restarts from the latest confirmation.
        assert_eq!(outage.remembered_at(t0 + 35 * S), Remembered::Outage);
        assert_eq!(outage.remembered_at(t0 + 40 * S), Remembered::RetryDue);
    }

    #[test]
    fn an_unconfirmed_outage_expires() {
        let outage = CatalogOutage::default();
        let t0 = Instant::now();
        outage.note_at(t0);
        assert_eq!(outage.remembered_at(t0 + MEMORY), Remembered::No);
        // Forgotten: the next outage starts over at the base window.
        assert!(outage.note_at(t0 + MEMORY));
        assert_eq!(outage.backoff_for_test(), Some(BASE_BACKOFF));
    }

    #[test]
    fn a_catalog_answer_clears_the_outage() {
        let outage = CatalogOutage::default();
        outage.note();
        assert_eq!(outage.remembered(), Remembered::Outage);
        assert!(outage.clear());
        assert_eq!(outage.remembered(), Remembered::No);
        assert!(outage.note(), "a later outage is a new one");
    }
}
