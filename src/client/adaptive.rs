//! One congestion controller per virtual client. The generator thread
//! merely multiplexes sockets and never combines their feedback.
use super::{Attempt, MS, Outcome, SEC};

const MIN_SAMPLE: u64 = 64;

fn estimate_lifetime(budget: u64) -> u64 {
    (4 * budget).max(100 * MS)
}

fn recovery_threshold(budget: u64) -> u64 {
    budget / 16
}

pub(super) struct Window {
    ceiling: u64,
    pub(super) limit: u64,
    sent_through: u64,
    ignore_through: u64,
    replies: u64,
    refusals: u64,
    healthy: u64,
    pub(super) nak_cuts: u64,
    pub(super) timeout_cuts: u64,
    pub(super) increases: u64,
    gap: u64,
    pub(super) earliest: u64,
    random: u64,
    pub(super) nak_delays: u64,
    pub(super) timeout_delays: u64,
    pub(super) probe_recoveries: u64,
    pub(super) rtt_recoveries: u64,
}

impl Window {
    pub(super) fn new(ceiling: u64, first_write: usize, seed: u64) -> Self {
        Self {
            ceiling,
            limit: ceiling.min(first_write as u64),
            sent_through: 0,
            ignore_through: 0,
            replies: 0,
            refusals: 0,
            healthy: 0,
            nak_cuts: 0,
            timeout_cuts: 0,
            increases: 0,
            gap: 0,
            earliest: 0,
            random: seed,
            nak_delays: 0,
            timeout_delays: 0,
            probe_recoveries: 0,
            rtt_recoveries: 0,
        }
    }

    pub(super) fn sent(&mut self, last_id: u64) {
        debug_assert!(last_id > self.sent_through);
        self.sent_through = last_id;
    }

    fn adjust(&mut self, limit: u64) {
        self.limit = limit;
        self.replies = 0;
        self.refusals = 0;
        self.healthy = 0;
        // IDs increase on each stream. All GETs already on the wire saw
        // the old window, even when their replies arrive out of order.
        self.ignore_through = self.sent_through;
    }

    // Once a sender reaches one slot it can still control the time of
    // its next send. Return true while backoff prevents window growth.
    fn pace_one(&mut self, a: &Attempt, period: u64, deadline: u64, low_rtt: bool) -> bool {
        let outcome = a.outcome;
        // At the floor the actual cycle includes the wait for feedback.
        // Backing off from a shorter nominal period would have no effect
        // if the next send was already due before the refusal arrived.
        let cycle = period.max(match outcome {
            Outcome::Rejected => a.latency - a.paced_ns,
            Outcome::Timeout | Outcome::Late(_) => deadline,
            _ => 0,
        });
        let previous = self.gap.max(cycle);
        // Keep probing under sustained loss. A slow client's cap must
        // still leave room for a real decrease from its normal rate.
        let max_gap = SEC.max(2 * period).max(2 * deadline);
        match outcome {
            Outcome::Timeout | Outcome::Late(_) => {
                self.gap = (previous * 2).min(max_gap);
                self.timeout_delays += 1;
            }
            Outcome::Rejected => {
                self.gap = (previous * 4).div_ceil(3).min(max_gap);
                self.nak_delays += 1;
            }
            Outcome::Hit | Outcome::Miss if self.gap != 0 => {
                // Long pauses leave few opportunities to learn that the
                // server has recovered. A fast probe can undo one doubling.
                let fast_probe = self.gap >= estimate_lifetime(deadline)
                    && a.latency < recovery_threshold(deadline);
                let divisor = if fast_probe {
                    self.probe_recoveries += 1;
                    2
                } else if low_rtt {
                    self.rtt_recoveries += 1;
                    4
                } else {
                    16
                };
                self.gap -= self.gap.div_ceil(divisor);
                if self.gap <= period {
                    self.gap = 0;
                    self.earliest = 0;
                }
            }
            _ => (),
        }
        if self.gap == 0 {
            return false;
        }
        // Desynchronize the next probes. Keep independent streams
        // of pseudo-random numbers and never outrun local demand.
        self.random = self.random.wrapping_add(1);
        let mix = super::mix(self.random) >> 48;
        let span = (self.gap / 2).min(self.gap.saturating_sub(cycle));
        let delay = self.gap - span + ((2 * span * mix) >> 16);
        self.earliest = a.start + delay;
        true
    }

    // Called exactly once when an attempt gives back its slot. A reply first
    // observed past its deadline has the same effect as an explicit expiry.
    pub(super) fn observe(
        &mut self,
        id: u64,
        a: &Attempt,
        period: u64,
        deadline: u64,
        low_rtt: bool,
    ) {
        let outcome = a.outcome;
        if id <= self.ignore_through {
            return;
        }
        if self.limit == 1 && self.pace_one(a, period, deadline, low_rtt) {
            self.adjust(1);
            return;
        }
        match outcome {
            Outcome::Timeout | Outcome::Late(_) => {
                let next = (self.limit / 2).max(1);
                self.timeout_cuts += u64::from(next < self.limit);
                self.adjust(next);
                return;
            }
            Outcome::Rejected => self.refusals += 1,
            Outcome::Hit | Outcome::Miss => (),
            Outcome::Pending => unreachable!("a pending GET still owns a slot"),
        }
        self.replies += 1;
        let sample = self.limit.max(MIN_SAMPLE);
        if self.replies < sample {
            return;
        }

        // At least 5% timely NAKs signal sustained pressure. Below 1%,
        // four healthy samples earn one more GET. Hold in between.
        if 20 * self.refusals >= self.replies {
            let next = (self.limit - self.limit.div_ceil(4)).max(1);
            self.nak_cuts += u64::from(next < self.limit);
            self.adjust(next);
            return;
        }
        if self.refusals * 100 < self.replies {
            self.healthy += 1;
        } else {
            self.healthy = 0;
        }
        // If the next GET is not even due within the deadline, a
        // larger concurrency window could never increase useful demand.
        if self.healthy >= 4 && self.limit < self.ceiling && period < deadline {
            self.increases += 1;
            self.adjust(self.limit + 1);
        } else {
            self.replies = 0;
            self.refusals = 0;
        }
    }
}

/// The network sample starts at the write. Add the *current* remaining
/// backoff when quoting a submission, so no pause enters the estimate twice.
#[derive(Default)]
pub(super) struct Latency {
    mean: u64,
    valid_until: u64,
}

impl Latency {
    // Only verified hits or misses provide a service-time observation.
    // Fast refusals would systematically bias this estimate down.
    pub(super) fn answer(&mut self, now: u64, elapsed: u64, budget: u64) -> bool {
        let fresh = now < self.valid_until;
        self.mean = if fresh {
            (7 * self.mean + elapsed) / 8
        } else {
            elapsed
        };
        // Retire stale samples so a high estimate cannot prevent the
        // next measurement indefinitely.
        self.valid_until = now + estimate_lifetime(budget);
        // A falling RTT can still be high. Require a low mean backed by
        // more than one observation before speeding up normal recovery.
        fresh && self.mean < recovery_threshold(budget)
    }

    pub(super) fn estimate(&self, now: u64, earliest: u64) -> u64 {
        let rtt = if now < self.valid_until { self.mean } else { 0 };
        earliest.saturating_sub(now) + rtt
    }
}
