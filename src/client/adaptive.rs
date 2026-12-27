//! One controller per load generator. Decisions only use events already
//! observed on its streams. No rate schedule or server state enters the policy.

use super::{Bench, MS, SEC};

const PERIOD_NS: u64 = 20 * MS;
const ENTER_HZ: u64 = 10_000;
const EXIT_HZ: u64 = 8_500;
// Stop waiting on an idle stream without waiting for a whole feedback period.
pub(super) const IDLE_NS: u64 = SEC.div_ceil(EXIT_HZ);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Pace {
    pub(super) live: u64,
    pub(super) batch: usize,
}

impl Pace {
    fn initial(cfg: &Bench) -> Self {
        Self {
            live: cfg.max_live.min(8),
            batch: 1,
        }
    }

    fn adjust(self, cfg: &Bench, elapsed: u64, events: Events) -> Self {
        let streams = (cfg.connections / cfg.generators) as u64;
        let rate = |n: u64| n * SEC / elapsed / streams;
        let arrivals = rate(events.offered);
        // Avoid intentional collection if a second arrival would normally
        // take over 100 us. Use a lower exit threshold to avoid chatter.
        let threshold = if self.batch == 1 { ENTER_HZ } else { EXIT_HZ };
        if arrivals < threshold {
            return Self::initial(cfg);
        }

        // Reserve time for service and jitter beyond the nominal group fill
        // time. A timer still fires at half the original deadline at latest.
        let horizon_us = cfg.batch_wait_us.min(cfg.deadline_us / 2).min(700);
        let fit = 1 + arrivals * horizon_us / 1_000_000;
        let cap = (cfg.batch_size as u64).min(cfg.max_live);
        let batch = (1 << fit.ilog2()).min(cap);
        if batch == 1 {
            return Self::initial(cfg);
        }
        // Don't increase concurrency to compensate for a stalled peer.
        if events.sent > 0 && 4 * events.good < events.sent {
            let live = self.live.div_ceil(2);
            return Self {
                live,
                batch: batch.min(live) as usize,
            };
        }

        // One new group plus the useful completions in a collection horizon.
        // Round to four credits. If the previous group was fragmented and
        // waiting a long time, leave more headroom for a complete write.
        let service = (rate(events.good) * horizon_us).div_ceil(1_000_000);
        let mut live = (batch + service).next_multiple_of(4).max(8);
        if events.writes > 0
            && 4 * events.sent < 3 * self.batch as u64 * events.writes
            && 2 * events.queue_ns > events.sent * horizon_us * 1000
        {
            live += batch.div_ceil(2);
        }
        Self {
            live: live.min(cfg.max_live),
            batch: batch as usize,
        }
    }
}

#[derive(Default, Clone, Copy, Debug)]
pub(super) struct Events {
    offered: u64,
    pub(super) good: u64,
    sent: u64,
    writes: u64,
    pub(super) queue_ns: u64,
}

pub(super) struct Feedback {
    pub(super) pace: Pace,
    pub(super) events: Events,
    start: u64,
    starts: usize,
}

impl Feedback {
    pub(super) fn new(cfg: &Bench) -> Self {
        Self {
            pace: Pace::initial(cfg),
            events: Events::default(),
            start: 0,
            starts: 0,
        }
    }

    pub(super) fn written(&mut self, n: usize) {
        if n == 0 {
            return;
        }
        self.events.sent += n as u64;
        self.events.writes += 1;
    }

    pub(super) fn tick(&mut self, cfg: &Bench, now: u64, offered: usize) {
        let elapsed = now - self.start;
        if elapsed < PERIOD_NS {
            return;
        }
        let mut events = std::mem::take(&mut self.events);
        events.offered = (offered - self.starts) as u64;
        self.pace = self.pace.adjust(cfg, elapsed, events);
        self.start = now;
        self.starts = offered;
    }
}
