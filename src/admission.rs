//! The receiver owns admission. A GET stays outstanding from enqueue until
//! the receiver processes the writer’s completion or cancellation receipt.
mod capacity;
mod feedback;
use capacity::Capacity;
use feedback::Feedback;
use std::{collections::VecDeque, time::Instant};

use anyhow::{Result, ensure};
use clap::Args;
use serde::Serialize;

#[derive(Args, Debug)]
pub struct Options {
    /// Target mean time from admission to retirement, in microseconds.
    #[arg(long, default_value_t = 700, value_parser = clap::value_parser!(u64).range(1..=60_000_000))]
    pub target_us: u64,
    /// Retirements per measurement. A full drain always ends a measurement.
    #[arg(long, default_value_t = 10_000, value_parser = clap::value_parser!(u32).range(1..))]
    pub retire_every: u32,
}

// A bounded trace of changes, with no additional clock reads.
const HISTORY: usize = 32;

#[derive(Debug, Serialize)]
struct Decision {
    retired: u64,
    from: usize,
    to: usize,
    mean_us: u64,
}

#[derive(Debug, Serialize)]
pub struct Admission {
    target_us: u64,
    retire_every: u32,
    initial: usize,
    ceiling: usize,
    limit: usize,
    #[cfg(any(test, feature = "tuning-lab"))]
    fixed: bool,
    lowest: usize,
    highest: usize,
    increases: u64,
    decreases: u64,
    outstanding: usize,
    capacity: Capacity,
    feedback: Feedback,
    recent: VecDeque<Decision>,
    #[serde(skip)]
    canceled: bool,

    #[serde(skip)]
    start: Option<Instant>,
    #[serde(skip)]
    pressure: bool,
    #[serde(skip)]
    exits: u64,
    #[serde(skip)]
    depth_sum: u64,

    retired: u64,
    drains: u64,
    count_windows: u64,
    clock_reads: u64,
    pressure_windows: u64,
    busy_us: u128,
    last_mean_us: Option<u64>,
    estimated_total_us: u128,
}

impl Admission {
    pub fn new(options: &Options, initial: usize, ceiling: usize) -> Result<Self> {
        ensure!(
            (1..=4096).contains(&ceiling),
            "max-outstanding must be 1..4096"
        );
        ensure!(
            (1..=ceiling).contains(&initial),
            "initial-limit must fit max-outstanding"
        );
        Ok(Self {
            target_us: options.target_us,
            retire_every: options.retire_every,
            initial,
            ceiling,
            limit: initial,
            #[cfg(any(test, feature = "tuning-lab"))]
            fixed: false,
            lowest: initial,
            highest: initial,
            increases: 0,
            decreases: 0,
            outstanding: 0,
            capacity: Capacity::default(),
            feedback: Feedback::default(),
            recent: VecDeque::with_capacity(HISTORY),
            canceled: false,
            start: None,
            pressure: false,
            exits: 0,
            depth_sum: 0,
            retired: 0,
            drains: 0,
            count_windows: 0,
            clock_reads: 0,
            pressure_windows: 0,
            busy_us: 0,
            last_mean_us: None,
            estimated_total_us: 0,
        })
    }

    #[cfg(any(test, feature = "tuning-lab"))]
    pub fn fixed(mut self, fixed: bool) -> Self {
        self.fixed = fixed;
        self
    }

    pub fn ceiling(&self) -> usize {
        self.ceiling
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn outstanding(&self) -> usize {
        self.outstanding
    }

    // Only a positive-budget request can reach this point. A saturated
    // peer alone must not create demand for a bigger global limit.
    pub fn admit(&mut self, stream_room: bool) -> bool {
        if !stream_room {
            return false;
        }
        if self.outstanding >= self.limit {
            self.pressure = true;
            return false;
        }
        if self.outstanding == 0 {
            self.start = Some(self.now());
        }
        self.outstanding += 1;
        true
    }

    pub fn retire(&mut self, sent: bool) {
        self.canceled |= !sent;
        // Sample depth immediately before every release, without timing it.
        debug_assert!(self.outstanding > 0);
        self.depth_sum += self.outstanding as u64;
        self.outstanding -= 1;
        self.exits += 1;
        if self.outstanding != 0 && self.exits < u64::from(self.retire_every) {
            return;
        }

        let end = self.now();
        let elapsed = end
            .duration_since(self.start.take().unwrap())
            .as_micros()
            .max(1);
        if self.outstanding == 0 {
            self.drains += 1;
        } else {
            // One read closes this window and opens the next.
            self.count_windows += 1;
            self.start = Some(end);
        }
        self.update(elapsed);
    }

    fn now(&mut self) -> Instant {
        self.clock_reads += 1;
        Instant::now()
    }

    fn update(&mut self, elapsed_us: u128) {
        // Mean residence ≈ mean observed depth × busy time per retirement.
        let n = u128::from(self.exits);
        let area = u128::from(self.depth_sum) * elapsed_us / n;
        let mean = (area / n) as u64;
        self.last_mean_us = Some(mean);
        self.estimated_total_us += area;
        self.pressure_windows += u64::from(self.pressure);
        self.busy_us += elapsed_us;
        self.retired += self.exits;

        let old = self.limit;
        let target = self.target_us;
        let half_full = 2 * u128::from(self.depth_sum) >= old as u128 * n;
        #[cfg(any(test, feature = "tuning-lab"))]
        let usable = !self.fixed;
        #[cfg(not(any(test, feature = "tuning-lab")))]
        let usable = true;
        if !self.pressure || self.canceled {
            self.capacity.reset();
        }
        if !usable || self.canceled || (!self.pressure && !half_full) {
            // Disconnects and sparse drains still count toward residence,
            // but are poor measurements of available processing capacity.
            self.feedback.reset();
        } else {
            let bound = if mean > target {
                (n * u128::from(target) / elapsed_us).clamp(1, self.ceiling as u128) as usize
            } else {
                self.ceiling
            };
            let next = self.feedback.step(old, mean, target, bound, self.pressure);
            self.limit = if next < old {
                self.capacity.reset();
                next
            } else if self.pressure {
                self.capacity
                    .probe(old, next, self.exits, elapsed_us, target)
            } else {
                old
            };
        }
        if self.limit != old {
            if self.recent.len() == HISTORY {
                self.recent.pop_front();
            }
            self.recent.push_back(Decision {
                retired: self.retired,
                from: old,
                to: self.limit,
                mean_us: mean,
            });
        }
        self.increases += u64::from(self.limit > old);
        self.decreases += u64::from(self.limit < old);
        self.lowest = self.lowest.min(self.limit);
        self.highest = self.highest.max(self.limit);

        self.exits = 0;
        self.depth_sum = 0;
        self.pressure = false;
        self.canceled = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> Admission {
        Admission::new(
            &Options {
                target_us: 700,
                retire_every: 10_000,
            },
            32,
            128,
        )
        .unwrap()
    }

    #[test]
    fn a_fixed_experimental_limit_still_measures_every_window() {
        let mut a = policy().fixed(true);
        for elapsed in [100, 10_000_000, 350, 200_000] {
            a.exits = 100;
            a.depth_sum = 3200;
            a.pressure = true;
            a.update(elapsed);
            assert_eq!(a.limit, 32);
        }
        assert_eq!(a.retired, 400);
        assert_eq!(a.pressure_windows, 4);
        assert_eq!(a.capacity.probes, 0);
        assert!(a.recent.is_empty());
    }

    #[test]
    fn a_stream_with_no_room_does_not_signal_global_pressure() {
        let mut a = policy();
        a.limit = 1;
        assert!(a.admit(true));
        assert!(!a.admit(false));
        assert!(!a.pressure);
        a.retire(true);
        assert_eq!(a.pressure_windows, 0);
        assert!(a.admit(true));
        assert!(!a.admit(true));
        a.retire(true);
        assert_eq!(a.pressure_windows, 1);
    }

    #[test]
    fn configurable_count_preserves_shared_clock_edges_and_drain_precedence() {
        for count in [1, 2, 7] {
            let mut a = policy();
            a.retire_every = count;
            assert!(a.admit(true));
            for _ in 1..=2 * count {
                assert!(a.admit(true));
                a.retire(true);
            }
            a.retire(true);
            assert_eq!((a.clock_reads, a.count_windows, a.drains), (4, 2, 1));
            assert_eq!(a.retired, 2 * u64::from(count) + 1);
        }
    }

    #[test]
    fn aborted_work_does_not_raise_the_limit() {
        let mut a = policy();
        a.limit = 1;
        assert!(a.admit(true));
        assert!(!a.admit(true));
        a.retire(false);
        assert_eq!(a.limit, 1);
        assert_eq!(a.capacity.probes, 0);
        assert_eq!(a.retired, 1);
    }

    #[test]
    fn full_drain_excludes_idle_time_and_refusals() {
        let mut a = policy();
        assert!(!a.admit(false));
        assert_eq!(a.clock_reads, 0);
        for _ in 0..2 {
            assert!(a.admit(true));
        }
        a.retire(true);
        assert_eq!((a.clock_reads, a.drains, a.last_mean_us), (1, 0, None));
        a.retire(true);
        assert!(a.start.is_none());
        assert_eq!((a.retired, a.drains, a.clock_reads), (2, 1, 2));
        assert!(a.admit(true));
        a.retire(true);
        assert_eq!((a.retired, a.drains, a.clock_reads), (3, 2, 4));
    }

    #[test]
    fn consecutive_busy_windows_share_the_edge_and_keep_the_population() {
        let mut a = policy();
        assert!(a.admit(true));
        for i in 1..=20_000 {
            assert!(a.admit(true));
            a.retire(true);
            assert_eq!(a.outstanding(), 1);
            assert_eq!(a.count_windows, i / 10_000);
            assert_eq!(a.clock_reads, 1 + i / 10_000);
            assert_eq!(a.depth_sum, 2 * (i % 10_000));
        }
        a.retire(true);
        assert_eq!(
            (a.retired, a.count_windows, a.drains, a.clock_reads),
            (20_001, 2, 1, 4)
        );
    }

    #[test]
    fn simultaneous_count_and_drain_is_one_drain() {
        let mut a = policy();
        assert!(a.admit(true));
        for _ in 1..10_000 {
            assert!(a.admit(true));
            a.retire(true);
        }
        a.retire(true);
        assert_eq!(
            (a.retired, a.count_windows, a.drains, a.clock_reads),
            (10_000, 0, 1, 2)
        );
    }

    #[test]
    fn depth_and_pressure_control_growth_and_contraction() {
        let mut a = policy();
        let mut window = |time, depth, pressure| {
            a.exits = 100;
            a.depth_sum = depth * a.exits;
            a.pressure = pressure;
            a.update(time);
            (a.limit, a.last_mean_us.unwrap())
        };
        assert_eq!(window(1000, 16, false), (32, 160)); // no pressure
        let (larger, _) = window(1000, 16, true);
        assert!(larger > 32);
        let (smaller, _) = window(5000, 32, false);
        assert!((larger / 2..larger).contains(&smaller));
        assert_eq!(window(100_000, 1, false), (smaller, 1000)); // sparse outlier
    }

    #[test]
    fn limit_trace_is_bounded_and_no_admitted_work_is_evicted() {
        let mut a = policy();
        for _ in 0..32 {
            assert!(a.admit(true));
        }
        for _ in 0..2 * HISTORY {
            for us in [100_000, 100] {
                a.exits = 100;
                a.depth_sum = a.limit as u64 * 100;
                a.pressure = true;
                a.update(us);
                assert!((1..=a.ceiling).contains(&a.limit));
            }
        }
        assert_eq!(a.outstanding(), 32);
        assert_eq!(a.recent.len(), HISTORY);
        assert_eq!(a.recent.back().unwrap().to, a.limit);
        assert!(!a.admit(true));
    }

    #[test]
    fn bounds_the_initial_limit_and_global_admissions() {
        let opts = Options {
            target_us: 700,
            retire_every: 10_000,
        };
        let mut a = Admission::new(&opts, 2, 2).unwrap();
        assert!(a.admit(true) && a.admit(true));
        assert!(!a.admit(true));
        assert_eq!(a.clock_reads, 1);
        a.retire(true);
        a.retire(true);
        assert!(a.limit <= 2);
        assert!(Admission::new(&opts, 3, 2).is_err());
        assert!(Admission::new(&opts, 1, 0).is_err());
    }
}
