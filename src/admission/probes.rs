//! Select a small number of GETs for direct residence measurements when
//! the reactor has spare capacity. All expensive work is per sample or tick.
use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

const GOAL: u64 = 32;
const MAX_PROBES: u64 = 64;
// A brief burst can bias the first few probes before sampling stops.
// Require a quarter of the normal sample before trusting interrupted data.
const MIN_INTERRUPTED: u64 = GOAL / 4;
const COUNT_BITS: u32 = 24;
const MASK: u64 = (1 << COUNT_BITS) - 1;

#[derive(Clone, Copy, Default, Serialize)]
pub(super) struct Times {
    pub count: u64,
    pub sum_us: u64,
}

impl Times {
    // Publish a coherent pair. Deltas are unambiguous for fewer than
    // 2^24 measured exits and 2^40 µs of residence between ticks.
    fn publish(&mut self, time: u64, destination: &AtomicU64) {
        self.count = self.count.wrapping_add(1);
        self.sum_us = self.sum_us.wrapping_add(time);
        destination.store((self.sum_us << COUNT_BITS) | (self.count & MASK), Relaxed);
    }

    fn take_delta(&mut self, source: &AtomicU64) -> Self {
        let value = source.load(Relaxed);
        let count = value & MASK;
        let sum_us = value >> COUNT_BITS;
        let change = Self {
            count: count.wrapping_sub(self.count) & MASK,
            sum_us: sum_us.wrapping_sub(self.sum_us) & (u64::MAX >> COUNT_BITS),
        };
        *self = Self { count, sum_us };
        change
    }
}

#[derive(Clone, Copy, Serialize)]
pub(super) struct Observation {
    sample: Times,
    audit: Option<Times>,
    drains: u64,
    stride: u32,
    next_stride: u32,
    use_sample: bool,
    carry_us: Option<u64>,
}

impl Observation {
    pub fn mean(self) -> Option<u64> {
        self.carry_us.or_else(|| {
            self.use_sample
                .then(|| self.sample.sum_us / self.sample.count)
        })
    }
}

#[derive(Default)]
pub(super) struct Shared {
    pub audit: bool,
    plan: AtomicU64,
    drains: AtomicU64,
    sample: AtomicU64,
    reference: AtomicU64,
}

impl Shared {
    pub fn new(audit: bool) -> Self {
        Self {
            audit,
            // Start ready for isolated GETs. The per-tick cap and
            // immediate pressure stop still bound a sudden burst.
            plan: AtomicU64::new(1),
            ..Self::default()
        }
    }

    pub fn drained(&self) {
        self.drains.fetch_add(1, Relaxed);
    }
}

#[derive(Default)]
pub(super) struct Reader {
    sample: Times,
    reference: Times,
    last_fresh: Option<u64>,
}

impl Reader {
    pub fn observe(
        &mut self,
        shared: &Shared,
        generation: u64,
        exits: u64,
        limit: usize,
        pressure: bool,
        area_twice: u128,
    ) -> Observation {
        let drains = shared.drains.swap(0, Relaxed);
        let sample = self.sample.take_delta(&shared.sample);
        let audit = shared
            .audit
            .then(|| self.reference.take_delta(&shared.reference));
        // A typical busy spell should finish within one limit's worth
        // of GETs. No assumptions about requests/second or CPU speed.
        let spare = !pressure && drains > 0 && drains.saturating_mul(limit as u64) >= exits;
        // An idle interval clears the forecast but leaves the reactor
        // ready to measure the first GET after a long gap.
        let idle = exits == 0 && area_twice == 0 && !pressure;
        let next_stride = if spare || idle {
            exits.div_ceil(GOAL).clamp(1, u32::MAX as u64) as u32
        } else {
            0
        };
        let plan = (generation << 32) | next_stride as u64;
        let stride = shared.plan.swap(plan, Relaxed) as u32;
        // Empty boundaries can miss all of the work done during a tick.
        // Under pressure use a partial sample only to repair this case.
        let raw = (exits > 0).then(|| super::occupancy_mean(area_twice, exits));
        let use_sample = exits > 0
            && sample.count > 0
            && (spare || (raw == Some(0) && sample.count >= MIN_INTERRUPTED));
        let fresh = if use_sample {
            Some(sample.sum_us / sample.count)
        } else {
            raw
        };
        // One missing estimate can borrow the previous busy window.
        // An idle tick or another miss must clear history, even if a
        // nonzero value was published this time.
        let carry_us = if fresh == Some(0) {
            self.last_fresh
        } else {
            None
        };
        self.last_fresh = fresh.filter(|&us| us > 0);
        Observation {
            sample,
            audit,
            drains,
            stride,
            next_stride,
            use_sample,
            carry_us,
        }
    }
}

/// Reactor-local state. Randomize the offset within each block to avoid
/// repeatedly timing the same stream or position within a client write.
#[derive(Default)]
pub(super) struct Selector {
    plan: u64,
    position: u64,
    selected: u64,
    next: u64,
    random: u64,
    sample: Times,
    reference: Times,
}

pub(super) fn offset(random: &mut u64, stride: u64) -> u64 {
    *random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
    (*random >> 32) % stride
}

impl Selector {
    pub fn select(&mut self, shared: &Shared, pressure: bool) -> bool {
        let plan = shared.plan.load(Relaxed);
        let stride = plan & u32::MAX as u64;
        if stride == 0 || pressure {
            return false;
        }
        if plan != self.plan {
            self.plan = plan;
            self.position = 0;
            self.selected = 0;
            self.next = offset(&mut self.random, stride);
        }
        self.position += 1;
        if self.position - 1 != self.next || self.selected >= MAX_PROBES {
            return false;
        }
        self.selected += 1;
        self.next = self.selected * stride + offset(&mut self.random, stride);
        true
    }

    pub fn exit(&mut self, shared: &Shared, sampled: bool, elapsed_us: u64) {
        if sampled {
            self.sample.publish(elapsed_us, &shared.sample);
        }
        if shared.audit {
            self.reference.publish(elapsed_us, &shared.reference);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn change_in_coherent_totals_survives_both_wraps() {
        let mut totals = Times {
            count: MASK - 1,
            sum_us: (u64::MAX >> COUNT_BITS) - 4,
        };
        let mut before = totals;
        let slot = AtomicU64::default();
        totals.publish(7, &slot);
        totals.publish(11, &slot);
        let delta = before.take_delta(&slot);
        assert_eq!((delta.count, delta.sum_us), (2, 18));
        assert_eq!(before.take_delta(&slot).count, 0);
    }

    #[test]
    fn sample_varies_its_position_stops_at_budget_and_reacts_to_pressure() {
        let shared = Shared::new(true);
        let mut selector = Selector::default();
        let mut reader = Reader::default();
        assert!(selector.select(&shared, false));
        for _ in 0..20 {
            shared.drained();
        }
        let first = reader.observe(&shared, 1, 512, 32, false, 0);
        assert_eq!(first.next_stride, 16);
        assert!(first.mean().is_none());
        let mut positions = Vec::new();
        for _ in 0..64 {
            let mut in_block = 0;
            for index in 0..16 {
                let selected = selector.select(&shared, false);
                if selected {
                    in_block += 1;
                    positions.push(index);
                }
                selector.exit(&shared, selected, 17);
            }
            assert_eq!(in_block, 1);
            shared.drained();
        }
        assert!(positions.windows(2).any(|pair| pair[0] != pair[1]));
        assert!(!(0..512).any(|_| selector.select(&shared, false)));
        let sampled = reader.observe(&shared, 2, 1024, 32, false, 0);
        assert_eq!(sampled.mean(), Some(17));
        assert_eq!(sampled.sample.count, 64);
        assert_eq!(sampled.audit.unwrap().count, 1024);
        assert!(!(0..128).any(|_| selector.select(&shared, true)));
        selector.exit(&shared, true, 999);
        shared.drained();
        let refused = reader.observe(&shared, 3, 16, 32, true, 3200);
        assert_eq!((refused.mean(), refused.next_stride), (None, 0));
        assert!(!(0..128).any(|_| selector.select(&shared, false)));
        let busy = reader.observe(&shared, 4, 512, 32, false, 6400);
        assert_eq!(busy.next_stride, 0);
        shared.drained();
        let quiet = reader.observe(&shared, 5, 3, 32, false, 0);
        assert_eq!(quiet.next_stride, 1);
        assert!(selector.select(&shared, false));
    }

    #[test]
    fn empty_boundaries_can_use_interrupted_samples_or_one_fresh_estimate() {
        let shared = Shared::default();
        let mut reader = Reader::default();
        let mut selector = Selector::default();
        for _ in 0..MIN_INTERRUPTED {
            selector.exit(&shared, true, 72);
        }
        let interrupted = reader.observe(&shared, 1, 1000, 32, true, 0);
        assert_eq!(interrupted.mean(), Some(72));
        assert_eq!(interrupted.next_stride, 0);
        assert!(interrupted.use_sample);
        for _ in 0..MIN_INTERRUPTED - 1 {
            selector.exit(&shared, true, 999);
        }
        let small = reader.observe(&shared, 2, 1000, 32, true, 0);
        assert!(!small.use_sample);
        assert_eq!(small.carry_us, Some(72));
        assert_eq!(small.mean(), Some(72));
        assert_eq!(reader.observe(&shared, 3, 1000, 32, true, 0).mean(), None);

        // A busy boundary estimate can also be carried once.
        reader.observe(&shared, 4, 1000, 32, true, 200_000);
        assert_eq!(
            reader.observe(&shared, 5, 1000, 32, true, 0).mean(),
            Some(100)
        );
        reader.observe(&shared, 6, 1000, 32, true, 200_000);
        assert_eq!(reader.observe(&shared, 7, 0, 32, false, 0).mean(), None);
        assert_eq!(reader.observe(&shared, 8, 1000, 32, false, 0).mean(), None);
    }

    #[test]
    fn even_one_direct_measurement_counts_when_quiet() {
        let shared = Shared::default();
        let mut reader = Reader::default();
        shared.drained();
        Selector::default().exit(&shared, true, 31);
        let quiet = reader.observe(&shared, 1, 1, 32, false, 0);
        assert_eq!(quiet.mean(), Some(31));
        assert_eq!(quiet.next_stride, 1);
    }

    #[test]
    fn idle_arms_the_next_probe_but_a_stall_does_not() {
        let shared = Shared::new(false);
        let mut selector = Selector::default();
        let mut reader = Reader::default();
        assert!(selector.select(&shared, false));
        selector.exit(&shared, true, 42);
        shared.drained();
        assert_eq!(reader.observe(&shared, 1, 1, 32, false, 0).mean(), Some(42));
        let idle = reader.observe(&shared, 2, 0, 32, false, 0);
        assert_eq!((idle.mean(), idle.next_stride), (None, 1));
        assert!(selector.select(&shared, false));
        let stalled = reader.observe(&shared, 3, 0, 32, false, 100_000);
        assert_eq!((stalled.mean(), stalled.next_stride), (None, 0));
        assert!(!selector.select(&shared, false));
    }
}
