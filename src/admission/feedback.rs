//! Conservative moves around the operator's mean residence target.
//! Only compare observations made at similar demand. One overloaded
//! window should not erase a long-lived pool of admission credits.
use serde::Serialize;

#[derive(Default, Debug, Serialize)]
pub(super) struct Feedback {
    pub variation_us: u64,
    #[serde(skip)]
    previous_us: Option<u64>,
}

impl Feedback {
    pub fn reset(&mut self) {
        self.previous_us = None;
        self.variation_us = 0;
    }

    pub fn step(
        &mut self,
        old: usize,
        mean: u64,
        target: u64,
        capacity: usize,
        pressure: bool,
    ) -> usize {
        // Use the previous error estimate for this decision so a real
        // step in workload cannot hide behind its own noise measurement.
        let uncertainty = self.variation_us.min(target / 2);
        if let Some(previous) = self.previous_us.replace(mean) {
            self.variation_us = self.variation_us.midpoint(mean.abs_diff(previous));
        }
        if mean.abs_diff(target) <= uncertainty {
            return old;
        }
        if mean > target {
            // Move toward the observed capacity. A midpoint dampens a
            // single outlier but still reaches one after repeated overload.
            return old.midpoint(capacity.min(old - 1)).max(1);
        }
        if !pressure || capacity <= old {
            return old;
        }
        // Grow by at most a square root of the active population.
        // The step shrinks to one slot near the target.
        let fraction = (target - mean - uncertainty) as u128;
        let step = (old.isqrt() as u128 * fraction).div_ceil(target as u128);
        (old + step as usize).min(capacity)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn smaller_moves_near_target_and_no_growth_without_demand() {
        for (mean, pressure, expected) in [(50, false, 100), (50, true, 110), (699, true, 101)] {
            assert_eq!(
                Feedback::default().step(100, mean, 700, 250, pressure),
                expected
            );
        }
    }

    #[test]
    fn jitter_is_learned_but_a_real_overload_still_shrinks() {
        let mut f = Feedback::default();
        f.step(64, 705, 700, 64, true);
        f.step(64, 695, 700, 64, true);
        assert_eq!(f.step(64, 703, 700, 60, true), 64);
        assert_eq!(f.step(64, 1500, 700, 30, true), 47);
        let mut limit = 47;
        for _ in 0..10 {
            limit = f.step(limit, 2100, 700, 1, true);
        }
        assert_eq!(limit, 1);
        f.reset();
        assert_eq!(f.variation_us, 0);
    }
}
