//! Only the receiver changes admission and socket ownership. A stale
//! publication count can only change the choice of queue.
use super::QuerySignal;
use std::sync::atomic::Ordering::{Acquire, Relaxed};

#[derive(Default)]
struct WriterLoad {
    outstanding: usize,
    connections: usize,
}

pub(super) struct Router {
    pub admitted: Vec<u64>,
    writers: Vec<WriterLoad>,
    random: u64,
}

impl Router {
    pub fn new(queries: usize, writers: usize) -> Self {
        Self {
            admitted: vec![0; queries],
            writers: (0..writers).map(|_| WriterLoad::default()).collect(),
            random: 0xb46a6fe6c116d111,
        }
    }

    // Cheap, deterministic sampling of two different queues.
    fn choices(&mut self, n: usize) -> (usize, usize) {
        debug_assert!(n >= 2);
        let mut x = self.random;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.random = x;
        let a = (((x as u32 as u64) * n as u64) >> 32) as usize;
        let b = (((x >> 32) * (n - 1) as u64) >> 32) as usize;
        (a, b + usize::from(b >= a))
    }

    pub fn connect(&mut self, id: usize) -> usize {
        let n = self.writers.len();
        // Preserve round robin for initial fan-out. On churn, avoid
        // assigning a new peer to an already busier writer.
        let a = id % n;
        let b = if n > 1 {
            let (i, j) = self.choices(n);
            if i == a { j } else { i }
        } else {
            a
        };
        let load = |i: usize| (self.writers[i].outstanding, self.writers[i].connections);
        let owner = if load(b) < load(a) { b } else { a };
        self.writers[owner].connections += 1;
        owner
    }

    pub fn disconnect(&mut self, writer: usize) {
        self.writers[writer].connections -= 1;
    }

    pub fn query(&mut self, signals: &[QuerySignal]) -> Option<usize> {
        if signals.len() == 1 {
            return Some(0);
        }
        let (a, b) = self.choices(signals.len());
        let load = |i: usize| {
            let q = &signals[i];
            (q.blocked_buffers.load(Acquire) < q.buffers)
                .then(|| self.admitted[i] - q.published.load(Relaxed))
        };
        match (load(a), load(b)) {
            (Some(x), Some(y)) => Some(if x <= y { a } else { b }),
            (Some(_), None) => Some(a),
            (None, Some(_)) => Some(b),
            // Both sampled pools are pinned behind slow readers. A
            // scan is only necessary on this exceptional path.
            _ => (0..signals.len())
                .filter_map(|i| load(i).map(|x| (x, i)))
                .min()
                .map(|(_, i)| i),
        }
    }

    pub fn dispatch(&mut self, query: usize, writer: usize) {
        self.admitted[query] += 1;
        self.writers[writer].outstanding += 1;
    }

    pub fn retire(&mut self, writer: usize) {
        self.writers[writer].outstanding -= 1;
    }

    pub fn drained(&self) -> bool {
        self.writers
            .iter()
            .all(|w| w.outstanding == 0 && w.connections == 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{net::Reactor, server::Bell};

    fn signals(n: usize) -> anyhow::Result<Vec<QuerySignal>> {
        let reactor = Reactor::new()?;
        (0..n)
            .map(|_| {
                Ok(QuerySignal {
                    bell: Bell::new(&reactor)?,
                    published: 0.into(),
                    cancel_pending: false.into(),
                    blocked_buffers: 0.into(),
                    buffers: 8,
                })
            })
            .collect()
    }

    #[test]
    fn picks_distinct_candidates_and_finds_the_last_free_pool() -> anyhow::Result<()> {
        for n in 2..=8 {
            let mut r = Router::new(n, 1);
            let qs = signals(n)?;
            for q in &qs {
                q.blocked_buffers.store(8, Relaxed);
            }
            assert_eq!(r.query(&qs), None);
            for i in 0..n {
                qs[i].blocked_buffers.store(7, Relaxed);
                for _ in 0..64 {
                    let (a, b) = r.choices(n);
                    assert!(a != b && a < n && b < n);
                    assert_eq!(r.query(&qs), Some(i));
                }
                qs[i].blocked_buffers.store(8, Relaxed);
            }
        }
        Ok(())
    }

    #[test]
    fn published_results_leave_the_search_load_before_socket_retirement() -> anyhow::Result<()> {
        let qs = signals(2)?;
        let mut r = Router::new(2, 1);
        r.dispatch(0, 0);
        r.dispatch(0, 0);
        r.dispatch(1, 0);
        assert_eq!(r.query(&qs), Some(1));
        qs[0].published.store(2, Relaxed);
        assert_eq!(r.query(&qs), Some(0));
        assert_eq!(r.writers[0].outstanding, 3);
        Ok(())
    }

    #[test]
    fn only_new_connections_are_assigned_to_the_less_busy_writer() {
        let mut r = Router::new(2, 2);
        assert_eq!(r.connect(0), 0);
        assert_eq!(r.connect(1), 1);
        r.dispatch(1, 0);
        assert_eq!(r.connect(2), 1);
        r.disconnect(0);
        r.disconnect(1);
        r.disconnect(1);
        assert!(!r.drained());
        r.retire(0);
        assert!(r.drained());
    }
}
