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
        self.observe_bounded(demand, self.bound);
    }

    pub fn observe_bounded(&mut self, demand: usize, useful: usize) -> bool {
        if self.fixed || demand == 0 {
            return false;
        }
        let cap = self.bound.min(useful.max(1));
        let contracted = self.limit > cap;
        self.peak = self.peak.max(demand).min(cap);
        self.left -= 1;
        if contracted || self.left == 0 || self.peak > self.limit {
            let next = self
                .peak
                .next_power_of_two()
                .clamp(self.limit.div_ceil(2), 2 * self.limit)
                .min(cap);
            self.increases += u64::from(next > self.limit);
            self.decreases += u64::from(next < self.limit);
            self.limit = next;
            self.left = self.bound;
            self.peak = 0;
        }
        contracted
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

    #[test]
    fn read_depth_cannot_grow_past_the_learned_admission_limit() {
        let mut width = Width::new(64, 512, false);
        assert!(width.observe_bounded(100, 23));
        assert_eq!(width.limit, 23);
        assert!(!width.observe_bounded(100, 23));
        assert_eq!(width.limit, 23);
        assert!(!width.observe_bounded(100, 40));
        assert_eq!(width.limit, 40);
        let mut fixed = Width::new(64, 64, true);
        assert!(!fixed.observe_bounded(100, 23));
        assert_eq!(fixed.limit, 64);
    }
}
