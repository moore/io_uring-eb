//! A larger in-flight population is useful only if it frees a bottleneck.
//! Compare rates only at eligible global pressure. Never compare a sparse
//! drain with a previous peak or count cancellations as useful work.
use serde::Serialize;

#[derive(Debug)]
struct Trial {
    limit: usize,
    rate: u64,
}

#[derive(Debug, Default, Serialize)]
pub(super) struct Capacity {
    pub last_rate: Option<u64>,
    pub rate_limit: Option<usize>,
    pub probes: u64,
    pub plateaus: u64,
    #[serde(skip)]
    trial: Option<Trial>,
    #[serde(skip)]
    wait: usize,
    #[serde(skip)]
    misses: usize,
}

impl Capacity {
    pub fn reset(&mut self) {
        self.trial = None;
        self.wait = 0;
        self.misses = 0;
    }

    pub fn probe(&mut self, old: usize, next: usize, exits: u64, us: u128, target: u64) -> usize {
        let rate = ((exits as u128 * 1_000_000) / us) as u64;
        // Rate × time is an estimate of an average population. Round
        // upward as at startup to avoid turning the average into a hard
        // peak under bursty arrivals. A larger peak still has to pay off.
        let budget = (exits as u128 * u128::from(target))
            .div_ceil(us)
            .next_power_of_two()
            .min(usize::MAX as u128) as usize;
        self.rate_limit = Some(budget);
        self.last_rate = Some(rate);
        if let Some(previous) = self.trial.take() {
            if rate <= previous.rate {
                self.plateaus += 1;
                // Wait progressively more pressured intervals before
                // retrying. The search must resume after workload changes.
                self.misses = (self.misses + 1).min(old.ilog2() as usize);
                self.wait = 1 << self.misses;
                return previous.limit;
            }
            self.misses = 0;
        }
        if self.wait != 0 {
            self.wait -= 1;
            return old;
        }
        let candidate = next.min(budget);
        if candidate > old {
            self.probes += 1;
            self.trial = Some(Trial { limit: old, rate });
            candidate
        } else {
            old
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allow_burst_headroom_over_the_mean_population() {
        let mut c = Capacity::default();
        assert_eq!(c.probe(120, 300, 2600, 10_000, 700), 256);
        assert_eq!(c.last_rate, Some(260000));
        assert_eq!(c.probe(256, 300, 4000, 10_000, 700), 300);
        assert_eq!(c.probes, 2);
    }

    #[test]
    fn stop_and_retry_when_more_credits_stop_helping() {
        let mut c = Capacity::default();
        assert_eq!(c.probe(32, 64, 1000, 1000, 700), 64);
        assert_eq!(c.probe(64, 128, 1000, 1000, 700), 32);
        assert_eq!(c.plateaus, 1);
        for _ in 0..2 {
            assert_eq!(c.probe(32, 64, 1000, 1000, 700), 32);
        }
        assert_eq!(c.probe(32, 64, 1000, 1000, 700), 64);
        c.reset();
        assert_eq!(c.probe(64, 128, 1, 100, 700), 64);
    }
}
