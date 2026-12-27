//! Pure decisions. The caller supplies monotonic microseconds and resource state.
//! No clock, heap, Linux API or executor is required here.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Decision {
    Proceed,
    Expired,
    Full,
    Infeasible,
}

#[derive(Clone, Copy, Debug)]
pub struct Deadline(pub u64);

impl Deadline {
    pub fn new(now: u64, budget: u64) -> Option<Self> {
        now.checked_add(budget).map(Self)
    }

    pub fn admit(self, now: u64, capacity: bool, wait: u64, service: u64) -> Decision {
        if now >= self.0 {
            Decision::Expired
        } else if !capacity {
            Decision::Full
        } else if wait > self.0 - now || service > self.0 - now - wait {
            Decision::Infeasible
        } else {
            Decision::Proceed
        }
    }

    pub fn dispatch(self, now: u64, service: u64) -> Decision {
        self.admit(now, true, 0, service)
    }

    pub fn can_start(self, now: u64) -> bool {
        now < self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fake_clock_records_only_feasible_submissions() {
        let mut reads = Vec::new();
        let arrival = 90_000;
        let mut drive = |id, budget, available, actual_wait| {
            let end = Deadline::new(arrival, budget).unwrap();
            let decision = end.admit(arrival, available, 500, 800);
            if decision != Decision::Proceed {
                return decision;
            }
            let at_dispatch = end.dispatch(arrival + actual_wait, 800);
            if at_dispatch == Decision::Proceed {
                reads.push(id);
            }
            at_dispatch
        };
        assert_eq!(drive(1, 2_000, false, 0), Decision::Full);
        assert_eq!(drive(2, 1_299, true, 0), Decision::Infeasible);
        assert_eq!(drive(3, 2_000, true, 2_000), Decision::Expired);
        assert_eq!(drive(4, 2_000, true, 1_400), Decision::Infeasible);
        assert_eq!(drive(5, 2_000, true, 1_000), Decision::Proceed);
        assert_eq!(reads, [5]);
    }

    #[test]
    fn checked_deadlines_and_output_gate() {
        assert!(Deadline::new(1, u64::MAX).is_none());
        assert_eq!(Deadline(5).admit(5, true, 0, 0), Decision::Expired);
        assert_eq!(
            Deadline(100).admit(50, true, 2, u64::MAX),
            Decision::Infeasible
        );
        assert!(Deadline(1234).can_start(1233));
        assert!(!Deadline(1234).can_start(1234));
    }
}
