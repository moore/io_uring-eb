//! Isolate the cost of submitting and reaping a group from TCP progress.
//! NOP has no payload, file, socket, or application-owned kernel pointer.
use std::{io, time::Instant};

use io_uring::{IoUring, opcode};
use serde::Serialize;

use super::{super::BATCH, median_cost};

const POINTS: usize = BATCH.ilog2() as usize + 1;

#[derive(Debug, Serialize)]
pub(super) struct Submission {
    pub per_op_ns: [u64; POINTS],
    pub width: usize,
}

impl Submission {
    pub fn measure(end: Instant) -> io::Result<Self> {
        if Instant::now() >= end {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let mut ring = IoUring::new(BATCH as u32)?;
        let nop = opcode::Nop::new().build();
        let mut per_op_ns = [0; POINTS];
        for (index, ns) in per_op_ns.iter_mut().enumerate() {
            let width = 1 << index;
            let cost = median_cost(end, || {
                {
                    let mut sq = ring.submission();
                    for _ in 0..width {
                        // SAFETY: NOP has no referenced data or descriptors.
                        unsafe { sq.push(&nop) }.map_err(|_| io::ErrorKind::WouldBlock)?;
                    }
                }
                if ring.submit()? != width {
                    return Err(io::ErrorKind::WouldBlock.into());
                }
                let mut cq = ring.completion();
                if cq.len() != width || cq.any(|c| c.result() != 0) {
                    return Err(io::ErrorKind::WouldBlock.into());
                }
                Ok(())
            })?;
            *ns = cost.div_ceil(width as u64);
        }
        Ok(Self {
            width: knee(&per_op_ns),
            per_op_ns,
        })
    }
}

// Pick the point farthest below a straight line from the singleton cost
// to the best per-operation cost at the largest width. This balances
// remaining overhead against group size, normalized to the measured range.
// Prefer the smaller group on ties. No improvement means direct writes.
fn knee(costs: &[u64; POINTS]) -> usize {
    let best = *costs.iter().min().unwrap();
    let range = u128::from(costs[0] - best);
    1 << (0..POINTS)
        .min_by_key(|&i| {
            u128::from(costs[i] - best) * (BATCH - 1) as u128 + ((1u128 << i) - 1) * range
        })
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_savings_early_plateau_and_amortized_fixed_cost() {
        assert_eq!(knee(&[10; POINTS]), 1);
        assert_eq!(knee(&[100, 100, 101, 103, 107, 115, 131]), 1);
        assert_eq!(knee(&[500, 300, 200, 200, 200, 200, 200]), 4);
        assert_eq!(knee(&[6400, 3200, 1600, 800, 400, 200, 100]), 8);
        assert!(Submission::measure(Instant::now()).is_err());
    }
}
