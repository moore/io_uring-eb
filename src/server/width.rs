//! Track the high water mark over useful work, ignoring idle polls. The
//! owner may borrow a larger share when it actually leaves work behind.
//! Shrinking only affects the next turn. No work is canceled or delayed
//! to fill a batch.
use serde::Serialize;

#[derive(Debug, Serialize)]
pub(super) struct Width {
    pub limit: usize,
    pub bound: usize,
    pub increases: u64,
    pub decreases: u64,
    #[serde(skip)]
    left: usize,
    #[serde(skip)]
    peak: usize,
    #[serde(skip)]
    fixed: bool,
}

impl Width {
    pub fn new(initial: usize, bound: usize, fixed: bool) -> Self {
        assert!((1..=bound).contains(&initial));
        Self {
            limit: initial,
            bound,
            increases: 0,
            decreases: 0,
            left: bound,
            peak: 0,
            fixed,
        }
    }

    // One sample per productive turn. Take a full capacity's worth of samples
    // before reducing it. Keep the range geometric to avoid chasing
    // every change in occupancy.
    pub fn observe(&mut self, demand: usize) {
        if self.fixed || demand == 0 {
            return;
        }
        self.peak = self.peak.max(demand.min(self.bound));
        self.left -= 1;
        if self.left == 0 || self.peak > self.limit {
            let next = self
                .peak
                .next_power_of_two()
                .clamp(self.limit.div_ceil(2), (2 * self.limit).min(self.bound));
            self.increases += u64::from(next > self.limit);
            self.decreases += u64::from(next < self.limit);
            self.limit = next;
            self.left = self.bound;
            self.peak = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adaptive_width_ignores_idle_and_recovers_from_a_slow_start() {
        let mut width = Width::new(8, 17, false);
        for _ in 0..100 {
            width.observe(0);
        }
        assert_eq!(width.limit, 8);
        for _ in 0..3 * width.bound {
            width.observe(1);
        }
        assert_eq!(width.limit, 1);
        for _ in 0..5 {
            width.observe(100);
        }
        assert_eq!(width.limit, 17);
        assert_eq!((width.decreases, width.increases), (3, 5));
    }

    #[test]
    fn exact_override_and_minimum_bound_never_change() {
        for mut width in [Width::new(3, 8, true), Width::new(1, 1, false)] {
            let initial = width.limit;
            for i in 0..1000 {
                width.observe(i % 10);
                assert_eq!(width.limit, initial);
            }
        }
    }
}
