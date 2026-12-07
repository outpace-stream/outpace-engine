//! Byte-rate measurement shared by the engine's traffic reports (#743, #744).
//!
//! A [`RateMeter`] turns a cumulative byte counter into bytes per second without a background
//! loop: the first read takes a baseline, a read at least [`RATE_MIN_INTERVAL`] after the last
//! sample measures the rate since it and takes a new sample, and a sooner read repeats the last
//! rate. Every reader of one meter shares its samples, so they all see the same value.

use std::time::{Duration, Instant};

/// The shortest interval a rate is measured over; reads closer together reuse the last rate
/// instead of dividing a few bytes by a few milliseconds.
pub const RATE_MIN_INTERVAL: Duration = Duration::from_secs(1);

/// Samples of one cumulative counter. See the module docs.
#[derive(Clone, Copy, Debug, Default)]
pub struct RateMeter {
    sample: Option<(Instant, u64)>,
    rate: Option<u64>,
}

impl RateMeter {
    pub const fn new() -> Self {
        RateMeter {
            sample: None,
            rate: None,
        }
    }

    /// The rate in bytes per second given the counter's current `total`; `None` until a second
    /// sample. A counter that went backwards (a reset) reads as no bytes since the last sample.
    pub fn read(&mut self, now: Instant, total: u64) -> Option<u64> {
        match self.sample {
            None => self.sample = Some((now, total)),
            Some((at, then)) => {
                let elapsed = now.saturating_duration_since(at);
                if elapsed >= RATE_MIN_INTERVAL {
                    let bytes = total.saturating_sub(then);
                    self.rate = Some((bytes as f64 / elapsed.as_secs_f64()).round() as u64);
                    self.sample = Some((now, total));
                }
            }
        }
        self.rate
    }

    /// Moves the last sample `by` into the past, so tests can measure without sleeping.
    #[cfg(test)]
    pub(crate) fn backdate(&mut self, by: Duration) {
        if let Some((at, _)) = &mut self.sample {
            *at -= by;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_read_is_a_baseline_then_rates_are_measured_between_samples() {
        let start = Instant::now();
        let mut meter = RateMeter::new();
        assert_eq!(meter.read(start, 1_000_000), None, "baseline");
        // Too soon: still no rate.
        assert_eq!(
            meter.read(start + Duration::from_millis(500), 1_000_500),
            None
        );
        let rate = meter.read(start + Duration::from_secs(2), 1_010_000);
        assert_eq!(rate, Some(5_000), "10 000 B over 2 s");
        // A sooner read repeats the last rate.
        assert_eq!(
            meter.read(start + Duration::from_millis(2_100), 2_000_000),
            Some(5_000)
        );
    }

    #[test]
    fn a_counter_reset_reads_as_zero() {
        let start = Instant::now();
        let mut meter = RateMeter::new();
        meter.read(start, 50_000);
        assert_eq!(meter.read(start + Duration::from_secs(1), 10), Some(0));
    }
}
