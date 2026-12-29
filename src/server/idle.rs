//! Each thread weighs the number of empty checks against avoided wakes.
//! One wake is worth at most "cap" checks, estimated only at startup.
use serde::Serialize;

#[derive(Debug, Serialize)]
pub(super) struct Idle {
    pub budget: usize,
    pub cap: usize,
    pub polls: u64,
    pub hits: u64,
    pub parks: u64,
    pub increases: u64,
    pub decreases: u64,
    pub probes: u64,
    #[serde(skip)]
    state: State,
}

#[derive(Debug, Default)]
struct State {
    fixed: bool,
    left: usize,
    used: usize,
    // Count only gaps in the flow of work. Continuous work needs no
    // spin and says nothing about the arrival time of the next burst.
    gaps: usize,
    samples: usize,
    spent: usize,
    saved: usize,
    probe: bool,
}

impl Idle {
    pub fn new(cap: usize, fixed: bool) -> Self {
        Self {
            budget: cap,
            cap,
            polls: 0,
            hits: 0,
            parks: 0,
            increases: 0,
            decreases: 0,
            probes: 0,
            state: State {
                fixed,
                samples: cap.isqrt().max(2),
                ..Default::default()
            },
        }
    }

    pub fn worked(&mut self) {
        if self.state.used != 0 {
            self.hits += 1;
            self.finish_gap(true);
        }
        self.state.left = if self.state.probe {
            self.probes += 1;
            self.state.probe = false;
            self.cap
        } else {
            self.budget
        };
    }

    #[inline]
    pub fn poll(&mut self) -> bool {
        if self.state.left != 0 {
            self.state.left -= 1;
            self.state.used += 1;
            self.polls += 1;
            true
        } else {
            if self.state.used != 0 {
                self.finish_gap(false);
            }
            self.parks += 1;
            false
        }
    }

    fn finish_gap(&mut self, hit: bool) {
        let s = &mut self.state;
        let spent = std::mem::take(&mut s.used);
        if s.fixed {
            return;
        }
        s.spent += spent;
        s.saved += usize::from(hit) * self.cap;
        s.gaps += 1;
        if s.gaps == s.samples {
            let old = self.budget;
            self.budget = if s.saved > s.spent {
                (2 * old).min(self.cap)
            } else {
                old.div_ceil(2)
            };
            self.increases += u64::from(self.budget > old);
            self.decreases += u64::from(self.budget < old);
            // Try a full grace period once in the next observation window.
            // Without this, short waits never discover later arrivals.
            s.probe = self.budget < self.cap;
            s.gaps = 0;
            s.spent = 0;
            s.saved = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_empty_checks_cost_budget_and_hits_earn_it_back() {
        let mut wait = Idle::new(16, false);
        assert!(!wait.poll());
        for _ in 0..100 {
            wait.worked();
        }
        assert_eq!(wait.hits, 0);
        for _ in 0..16 {
            wait.worked();
            while wait.poll() {}
        }
        assert_eq!(wait.budget, 1);
        assert_eq!(wait.decreases, 4);
        assert_eq!(wait.hits, 0);
        for _ in 0..16 {
            wait.worked();
            assert!(wait.poll());
        }
        wait.worked();
        assert_eq!((wait.hits, wait.budget), (16, 16));
        assert_eq!(wait.increases, 4);
        assert!(wait.probes > 0);
    }

    #[test]
    fn zero_parks_immediately_and_exact_budgets_stay_fixed() {
        for cap in [0, 1, 32] {
            let mut idle = Idle::new(cap, true);
            for _ in 0..100 {
                idle.worked();
                let mut turns = 0;
                while idle.poll() {
                    turns += 1;
                }
                assert_eq!(turns, cap);
            }
            assert_eq!(idle.parks, 100);
            assert_eq!(idle.polls, 100 * cap as u64);
        }
    }
}
