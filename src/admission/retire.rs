//! Completion-driven admission. A busy interval starts with the first
//! admitted GET and closes at a drain or every 10,000 retirements.
//! No helper, clock read on a continuing GET, or per-GET deadline.
use super::{ADMISSION_TICK_US, AdmissionOptions, Policy, Report};
use serde::Serialize;

const INTERVAL: u64 = 10_000;
const TRACE_LIMIT: usize = 256;
const CHECK_STRIDE: u64 = 256;

#[derive(Default, Serialize)]
pub struct Totals {
    interval_gets: u64,
    midpoint: bool,
    pub drains: u64,
    pub count_windows: u64,
    pub count_exits: u64,
    busy_us: u64,
    pressure_windows: u64,
    limit_us: u128,
    depth_sum: u64,
    max_exits: u64,
    idle_reset_us: u64,
    idle_refusals: u64,
    idle_resets: u64,
    pub shared_probe_reads: u64,
    // Sum of absolute errors of window means weighted by retirements.
    audit_absolute_us: Option<u128>,
    // Score the first depth of each run of releases without new arrivals.
    cohort_absolute_us: Option<u128>,
    // In a sparse audit compare both estimates to the same direct sample.
    release_area_twice_us: Option<u128>,
    cohort_area_twice_us: Option<u128>,
    trace: Vec<Trace>,
}

#[derive(Serialize)]
struct Trace {
    end_us: u64,
    elapsed_us: u64,
    remaining: usize,
    depth_sum: u64,
    audit_us: Option<u64>,
    cohort_sum: Option<u64>,
    exits: u64,
    area_twice_us: u128,
    pressure: bool,
    limit: usize,
    next_limit: usize,
    next_mean_us: Option<u64>,
}

pub struct Retirement {
    policy: Policy,
    predict: bool,
    trace: bool,
    population: usize,
    origin: u64,
    last_end: Option<u64>,
    pressure: bool,
    exits: u64,
    depth_sum: u64,
    audit_us: Option<u64>,
    cohort_depth: usize,
    cohort_sum: Option<u64>,
    random: u64,
    next_check: u64,
    pub totals: Totals,
}

impl Retirement {
    pub fn new(options: &AdmissionOptions, slots: usize, audit: bool, sample_audit: bool) -> Self {
        let ceiling = options.max_outstanding.unwrap_or(slots);
        let initial = options.initial_limit.unwrap_or(32.min(ceiling));
        let target = options.target_us.expect("retirement target");
        Self {
            policy: Policy::new(target, initial, ceiling),
            predict: options.predict_budget,
            trace: options.control_trace,
            population: 0,
            origin: 0,
            last_end: None,
            pressure: false,
            exits: 0,
            depth_sum: 0,
            audit_us: audit.then_some(0),
            cohort_depth: 0,
            cohort_sum: (options.retire_midpoint || audit || sample_audit).then_some(0),
            random: 0,
            next_check: 0,
            totals: Totals {
                interval_gets: INTERVAL,
                midpoint: options.retire_midpoint,
                idle_reset_us: options
                    .idle_reset_us
                    .unwrap_or(target.min(ADMISSION_TICK_US)),
                audit_absolute_us: audit.then_some(0),
                cohort_absolute_us: audit.then_some(0),
                release_area_twice_us: sample_audit.then_some(0),
                cohort_area_twice_us: sample_audit.then_some(0),
                ..Totals::default()
            },
        }
    }

    pub fn report(&self) -> Report {
        self.policy.report
    }

    pub fn limit(&self) -> usize {
        self.policy.report.limit
    }

    pub fn limited(&mut self) {
        self.pressure = true;
    }

    pub fn idle(&self) -> bool {
        self.population == 0
    }

    /// Called only for a positive budget with capacity. Read the clock
    /// once on the idle-to-busy transition. Reuse it to age out a stale
    /// refusal when no more retirements can refresh the forecast.
    pub fn admit(&mut self, budget: u64, idle_time: Option<u64>) -> bool {
        debug_assert_eq!(self.idle(), idle_time.is_some());
        if let Some(now) = idle_time {
            // Measure the gap from the last retirement. Rejections must
            // never move the origin of this gap or extend the lockout.
            if self.predict
                && self
                    .last_end
                    .is_some_and(|last| now - last >= self.totals.idle_reset_us)
            {
                self.policy.report.last_mean_us = None;
                self.last_end = None;
                self.totals.idle_resets += 1;
            }
            self.origin = now;
        }
        if self.predict
            && self
                .policy
                .report
                .last_mean_us
                .is_some_and(|us| budget <= us)
        {
            self.totals.idle_refusals += u64::from(self.idle());
            return false;
        }
        self.population += 1;
        self.cohort_depth = self.population;
        true
    }

    pub fn needs_end(&self) -> bool {
        self.population == 1 || self.exits + 1 == INTERVAL
    }

    /// Independent diagnostic only. Measure one GET in each block at a
    /// varying offset, including when the server is overloaded. Neither
    /// its start nor its elapsed time enters the control rule.
    pub fn check_sample(&mut self, index: u64) -> bool {
        if index.is_multiple_of(CHECK_STRIDE) {
            self.next_check = index + super::probes::offset(&mut self.random, CHECK_STRIDE);
        }
        index == self.next_check
    }

    pub fn exit(&mut self, arrived: u64, now: Option<u64>) {
        debug_assert!(self.population > 0);
        // A count of retirements gives a rate, not a residence time.
        // Estimate mean occupancy from the population just before each
        // release. This is exact for an isolated GET or constant depth.
        self.depth_sum += self.population as u64;
        self.population -= 1;
        self.exits += 1;
        if let Some(total) = &mut self.audit_us {
            *total += now.expect("audited retirement") - arrived;
        }
        if let Some(sum) = &mut self.cohort_sum {
            *sum += self.cohort_depth as u64;
        }
        if self.population != 0 && self.exits < INTERVAL {
            return;
        }
        self.close(now.expect("retirement boundary"));
    }

    #[cold]
    fn close(&mut self, end_us: u64) {
        let elapsed_us = (end_us - self.origin).max(1);
        let exits = self.exits;
        let limit = self.limit();
        // Consecutive releases can represent a single vectored write.
        // The midpoint keeps half of the initial depth and half of the
        // declining per-GET depth. Round only after summing the interval.
        let other = if self.totals.midpoint {
            self.cohort_sum.expect("grouped depth")
        } else {
            self.depth_sum
        };
        let area = |depth: u64| depth as u128 * elapsed_us as u128 / exits as u128;
        let area_twice_us = area(self.depth_sum + other);
        self.policy
            .update(elapsed_us, area_twice_us, exits, self.pressure, None);
        let t = &mut self.totals;
        if self.population == 0 {
            t.drains += 1;
        } else {
            t.count_windows += 1;
            t.count_exits += exits;
        }
        t.busy_us += elapsed_us;
        t.limit_us += limit as u128 * elapsed_us as u128;
        t.pressure_windows += u64::from(self.pressure);
        t.depth_sum += self.depth_sum;
        t.max_exits = t.max_exits.max(exits);
        if let Some(total) = &mut t.cohort_area_twice_us {
            *total += area(2 * self.cohort_sum.unwrap());
            *t.release_area_twice_us.as_mut().unwrap() += area(2 * self.depth_sum);
        }
        if let (Some(error), Some(measured)) = (&mut t.audit_absolute_us, self.audit_us) {
            *error += (area_twice_us / 2).abs_diff(measured as u128);
            let grouped = area(self.cohort_sum.unwrap());
            *t.cohort_absolute_us.as_mut().unwrap() += grouped.abs_diff(measured as u128);
        }
        if self.trace && t.trace.len() < TRACE_LIMIT {
            t.trace.push(Trace {
                end_us,
                elapsed_us,
                remaining: self.population,
                depth_sum: self.depth_sum,
                audit_us: self.audit_us,
                cohort_sum: self.cohort_sum,
                exits,
                area_twice_us,
                pressure: self.pressure,
                limit,
                next_limit: self.policy.report.limit,
                next_mean_us: self.policy.report.last_mean_us,
            });
        }
        self.origin = end_us;
        self.last_end = Some(end_us);
        self.pressure = false;
        self.exits = 0;
        self.depth_sum = 0;
        self.cohort_sum = self.cohort_sum.map(|_| 0);
        self.cohort_depth = self.population;
        self.audit_us = self.audit_us.map(|_| 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(audit: bool) -> Retirement {
        configured(audit, false, false)
    }

    fn configured(audit: bool, sample_audit: bool, midpoint: bool) -> Retirement {
        Retirement::new(
            &AdmissionOptions {
                target_us: Some(700),
                initial_limit: Some(64),
                control_trace: true,
                predict_budget: true,
                retire_midpoint: midpoint,
                ..AdmissionOptions::default()
            },
            128,
            audit,
            sample_audit,
        )
    }

    #[test]
    fn count_boundary_keeps_live_gets_and_reuses_the_read() {
        let mut r = policy(false);
        assert!(r.admit(2000, Some(100)));
        for _ in 1..64 {
            assert!(r.admit(2000, None));
        }
        r.limited();
        for i in 1..=INTERVAL {
            assert_eq!(r.needs_end(), i == INTERVAL);
            r.exit(0, r.needs_end().then_some(50_100));
            if i < INTERVAL {
                assert!(r.admit(2000, None));
            }
        }
        // Five microseconds between retirements, 64 requests outstanding.
        assert_eq!(r.report().last_mean_us, Some(320));
        assert_eq!(r.limit(), 68);
        assert!(!r.admit(320, None));
        assert_eq!(r.totals.count_windows, 1);
        assert_eq!(r.totals.trace[0].remaining, 63);
        for _ in 0..63 {
            r.exit(0, r.needs_end().then_some(50_730));
        }
        assert!(r.idle());
        assert_eq!(r.totals.drains, 1);
        assert_eq!(r.report().last_elapsed_us, 630);
        assert_eq!(r.report().total_departures, INTERVAL + 63);
        assert_eq!(r.totals.busy_us, 50_630);
    }

    #[test]
    fn a_drain_restarts_the_clock_and_idle_cannot_lock_out_a_short_budget() {
        let mut r = policy(true);
        assert!(r.admit(1, Some(100)));
        assert!(r.needs_end());
        r.exit(100, Some(165));
        assert_eq!(r.report().last_mean_us, Some(65));
        assert!(!r.admit(65, Some(170)));
        assert!(r.idle());
        assert_eq!(r.totals.idle_refusals, 1);
        assert!(r.admit(65, Some(200_165)));
        r.exit(200_165, Some(200_175));
        assert_eq!(r.totals.idle_resets, 1);
        assert_eq!(r.report().last_mean_us, Some(10));
        assert_eq!(r.totals.busy_us, 75);
        assert_eq!(r.totals.audit_absolute_us, Some(0));
        assert_eq!(r.totals.cohort_absolute_us, Some(0));
    }

    #[test]
    fn idle_refusals_cannot_extend_the_previous_forecast() {
        for (override_us, gap) in [(None, 44), (Some(100_000), 100_000)] {
            let mut r = Retirement::new(
                &AdmissionOptions {
                    predict_budget: true,
                    target_us: Some(44),
                    idle_reset_us: override_us,
                    ..AdmissionOptions::default()
                },
                32,
                false,
                false,
            );
            assert!(r.admit(125, Some(0)));
            r.exit(0, Some(160));
            for elapsed in [1, 26, gap - 1] {
                assert!(!r.admit(125, Some(160 + elapsed)));
                assert!(r.idle());
            }
            assert!(r.admit(125, Some(160 + gap)));
            assert_eq!(r.report().last_mean_us, None);
            r.exit(0, Some(175 + gap));
            assert_eq!(r.report().last_mean_us, Some(15));
            assert_eq!((r.totals.idle_refusals, r.totals.idle_resets), (3, 1));
            assert_eq!(r.totals.busy_us, 175);
        }
    }

    #[test]
    fn audit_observes_bias_when_a_group_finishes_together() {
        let mut r = policy(true);
        for i in 0..4 {
            assert!(r.admit(2000, (i == 0).then_some(10)));
        }
        for _ in 0..4 {
            r.exit(10, Some(110));
        }
        assert_eq!(r.report().last_mean_us, Some(62));
        assert_eq!(r.totals.audit_absolute_us, Some(150));
        assert_eq!(r.totals.cohort_absolute_us, Some(0));
    }

    #[test]
    fn sample_audit_scores_consecutive_releases_without_changing_the_policy() {
        let mut r = configured(false, true, false);
        for i in 0..4 {
            assert!(r.admit(2000, (i == 0).then_some(0)));
        }
        r.exit(0, None);
        r.exit(0, None);
        assert!(r.admit(2000, None));
        r.exit(0, None);
        r.exit(0, None);
        r.exit(0, Some(100));
        // Depth by release is 4,3,3,2,1. By cohort it is 4,4,3,3,3.
        assert_eq!(r.report().last_mean_us, Some(52));
        assert_eq!(r.totals.trace[0].cohort_sum, Some(17));
        assert_eq!(r.totals.release_area_twice_us, Some(520));
        assert_eq!(r.totals.cohort_area_twice_us, Some(680));
    }

    #[test]
    fn midpoint_preserves_fractional_depth_and_reuses_the_same_two_boundaries() {
        for sample in [false, true] {
            let mut r = configured(false, sample, true);
            for i in 0..4 {
                assert!(r.admit(2000, (i == 0).then_some(10)));
            }
            for _ in 0..3 {
                assert!(!r.needs_end());
                r.exit(0, None);
            }
            r.exit(0, Some(110));
            // (4+3+2+1 + 4+4+4+4) / (2*4) = 3.25. Spacing is 25 µs.
            assert_eq!(r.report().last_mean_us, Some(81));
            assert_eq!(r.report().total_area_twice_us, 650);
            assert_eq!(r.totals.release_area_twice_us, sample.then_some(500));
            assert_eq!(r.totals.cohort_area_twice_us, sample.then_some(800));
            assert!(!r.admit(81, Some(112)));
            assert!(r.admit(82, Some(114)));
            r.exit(0, Some(144));
            assert_eq!(r.report().last_mean_us, Some(30));
            assert_eq!(r.report().total_area_twice_us, 710);
        }
    }

    #[test]
    fn audit_checks_one_varying_member_per_block() {
        let mut r = policy(false);
        let offsets = (0..32 * CHECK_STRIDE)
            .filter(|&i| r.check_sample(i))
            .collect::<Vec<_>>();
        assert_eq!(offsets.len(), 32);
        for (block, i) in offsets.iter().enumerate() {
            assert_eq!(i / CHECK_STRIDE, block as u64);
        }
        assert!(offsets.windows(2).any(|w| w[1] - w[0] != CHECK_STRIDE));
    }

    #[test]
    fn simultaneous_drain_and_count_is_one_update_and_tracing_is_bounded() {
        let mut r = policy(false);
        assert!(r.admit(2000, Some(0)));
        for _ in 1..INTERVAL {
            assert!(r.admit(2000, None));
            r.exit(0, None);
        }
        r.exit(0, Some(10_000));
        assert_eq!(
            (r.report().windows, r.totals.drains, r.totals.count_windows),
            (1, 1, 0)
        );
        for i in 1..=TRACE_LIMIT as u64 {
            assert!(r.admit(2000, Some(10_000 + i)));
            r.exit(0, Some(10_000 + i));
        }
        assert_eq!(r.totals.trace.len(), TRACE_LIMIT);
        assert_eq!(r.report().last_elapsed_us, 1);
    }
}
