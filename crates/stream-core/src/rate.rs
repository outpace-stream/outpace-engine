use std::collections::VecDeque;
use std::time::Duration;
use tokio::time::Instant;

const WINDOW: Duration = Duration::from_secs(5);

/// Bytes per second of a cumulative counter that its owner samples about once a second. Reading
/// takes no sample, so any number of readers see the same rate.
pub struct RateMeter {
    samples: VecDeque<(Instant, u64)>,
}
impl RateMeter {
    pub fn new(now: Instant, total: u64) -> Self {
        Self {
            samples: VecDeque::from([(now, total)]),
        }
    }
    /// Take a sample. A total that went backwards starts over.
    pub fn observe(&mut self, now: Instant, total: u64) {
        if let Some(&(last, old)) = self.samples.back() {
            if now < last {
                return;
            }
            if total < old {
                self.samples.clear();
            } else if now == last {
                self.samples.pop_back();
            }
        }
        self.samples.push_back((now, total));
        while self.samples.len() > 6 {
            self.samples.pop_front();
        }
    }
    /// The rate over the last few seconds, given the current total.
    pub fn rate(&self, now: Instant, total: u64) -> u64 {
        let Some(&(last_at, last_total)) = self.samples.back() else {
            return 0;
        };
        if total < last_total || now < last_at {
            return 0;
        }
        let cutoff = now.checked_sub(WINDOW).unwrap_or(now);
        if last_at <= cutoff && total == last_total {
            return 0;
        }
        let &(at, baseline) = self
            .samples
            .iter()
            .rev()
            .find(|(at, _)| *at <= cutoff)
            .or_else(|| self.samples.front())
            .expect("meter always has a baseline");
        let elapsed = now.saturating_duration_since(at).as_secs_f64();
        if elapsed == 0.0 {
            return 0;
        }
        (total.saturating_sub(baseline) as f64 / elapsed) as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_measures_flow_and_expires() {
        let start = Instant::now();
        let mut meter = RateMeter::new(start, 0);
        for second in 1..=10 {
            let now = start + Duration::from_secs(second);
            meter.observe(now, second * 1024);
            assert_eq!(meter.rate(now, second * 1024), 1024);
        }
        assert_eq!(meter.rate(start + Duration::from_secs(15), 10240), 0);
    }
    #[test]
    fn rate_reads_are_pure() {
        let start = Instant::now();
        let meter = RateMeter::new(start, 0);
        let now = start + Duration::from_secs(1);
        assert_eq!(meter.rate(now, 1024), 1024);
        assert_eq!(meter.rate(now, 1024), 1024);
        assert_eq!(meter.samples.len(), 1);
    }
    #[test]
    fn rate_reset_is_not_traffic() {
        let start = Instant::now();
        let mut meter = RateMeter::new(start, 10000);
        assert_eq!(meter.rate(start + Duration::from_secs(1), 5), 0);
        meter.observe(start + Duration::from_secs(1), 5);
        assert_eq!(meter.rate(start + Duration::from_secs(2), 1029), 1024);
    }
    #[test]
    fn rate_history_is_bounded() {
        let start = Instant::now();
        let mut meter = RateMeter::new(start, 0);
        for second in 1..=10000 {
            meter.observe(start + Duration::from_secs(second), second);
            assert!(meter.samples.len() <= 6);
        }
    }
}
