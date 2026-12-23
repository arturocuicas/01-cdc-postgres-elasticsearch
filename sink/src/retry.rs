use std::time::Duration;

/// Exponential backoff with jitter ("equal jitter").
///
/// The base delay doubles on each attempt (`initial`, `2·initial`, `4·initial`... up to
/// `max`) and the actual delay is a random value between half the base and the base. The
/// jitter keeps several consumers from all retrying at once against a recovering Elasticsearch.
#[derive(Debug, Clone, Copy)]
pub struct Backoff {
    pub initial: Duration,
    pub max: Duration,
}

impl Backoff {
    pub fn new(initial: Duration, max: Duration) -> Self {
        Self { initial, max: max.max(initial) }
    }

    /// Base delay (without jitter) before retry number `attempt` (1, 2, 3...).
    pub fn base(&self, attempt: u32) -> Duration {
        let factor = 2u32.saturating_pow(attempt.saturating_sub(1).min(30));
        self.initial.saturating_mul(factor).min(self.max)
    }

    /// Delay with jitter: within `[base/2, base]`.
    pub fn delay(&self, attempt: u32) -> Duration {
        let base = self.base(attempt);
        let half = base / 2;
        half + half.mul_f64(fastrand::f64())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: fn(u64) -> Duration = Duration::from_millis;

    #[test]
    fn grows_exponentially_up_to_the_max() {
        let b = Backoff::new(MS(200), MS(2_000));
        let bases: Vec<_> = (1..=6).map(|a| b.base(a).as_millis()).collect();
        assert_eq!(bases, [200, 400, 800, 1600, 2000, 2000]);
    }

    #[test]
    fn jitter_stays_between_half_and_base() {
        let b = Backoff::new(MS(200), MS(10_000));
        for attempt in 1..=8 {
            for _ in 0..200 {
                let d = b.delay(attempt);
                assert!(d >= b.base(attempt) / 2 && d <= b.base(attempt), "{attempt}: {d:?}");
            }
        }
    }

    #[test]
    fn does_not_overflow_with_many_attempts() {
        assert_eq!(Backoff::new(MS(200), MS(10_000)).base(u32::MAX), MS(10_000));
    }
}
