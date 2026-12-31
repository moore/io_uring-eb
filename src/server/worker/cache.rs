//! Shared record history and worker-local advisory index state. A bit grants permission
//! to attempt a load. Only the kernel knows whether the page is still there.
use super::mapped::Page;
use std::{
    collections::HashMap,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};

#[derive(Debug, Default, serde::Serialize)]
pub(super) struct Counts {
    pub promotions: u64,
    pub population_errors: u64,
    pub replacements: u64,
    pub discard_errors: u64,
    pub shared_fills: u64,
    pub busy_fallbacks: u64,
    pub frequency_fallbacks: u64,
    pub peak_eligible: usize,
}

// Workers can finish reads of different rows in the same word concurrently.
// Only the hint is shared here. The mapping was immutable before startup,
// so the hint does not publish any bytes from a worker's scratch buffer.
pub(super) struct History(Box<[AtomicU64]>);
impl History {
    pub(super) fn new(n: usize) -> Self {
        Self((0..n.div_ceil(64)).map(|_| AtomicU64::new(0)).collect())
    }
    pub(super) fn bytes(&self) -> usize {
        size_of_val(&*self.0)
    }
    pub(super) fn has(&self, i: usize) -> bool {
        self.0[i / 64].load(Relaxed) & (1 << (i % 64)) != 0
    }
    pub(super) fn set(&self, i: usize) {
        self.0[i / 64].fetch_or(1 << (i % 64), Relaxed);
    }
}

struct Bits(Vec<u64>);
impl Bits {
    fn new(n: usize) -> Self {
        Self(vec![0; n.div_ceil(64)])
    }
    fn has(&self, i: usize) -> bool {
        (self.0[i / 64] & (1 << (i % 64))) != 0
    }
    fn set(&mut self, i: usize) {
        self.0[i / 64] |= 1 << (i % 64);
    }
    fn clear(&mut self, i: usize) {
        self.0[i / 64] &= !(1 << (i % 64));
    }
}

#[derive(Debug, PartialEq)]
pub(super) enum Access {
    Read,
    Direct(Page),
    Joined,
    Fill { target: Page, discard: Option<Page> },
}

pub(super) struct Cache {
    pub limit: usize,
    pub discard: bool,
    ready: Bits,
    references: Vec<u16>,
    retiring: Bits,
    borrowers: Vec<u16>,
    selected: Vec<Page>,
    loading: HashMap<usize, Vec<usize>>,
    joined: usize,
    random: u64,
    age: usize,
    pub counts: Counts,
}

impl Cache {
    pub fn new(pages: usize, limit: usize, discard: bool) -> Self {
        Self {
            limit,
            discard,
            ready: Bits::new(pages),
            references: vec![0; pages],
            retiring: Bits::new(pages),
            borrowers: vec![0; pages],
            selected: Vec::with_capacity(limit),
            loading: HashMap::new(),
            joined: 0,
            random: 0x7df0_3c8b_9021_5367,
            age: 0,
            counts: Counts::default(),
        }
    }

    pub fn access(&mut self, page: Page, slot: usize) -> Access {
        let i = page.id;
        // Count logical visits including hits. Decay without reading a clock.
        // At most 16,384 increments between halvings keeps counts below 32,768.
        self.age += 1;
        if self.age > 16_384 {
            for count in &mut self.references {
                *count /= 2;
            }
            self.age = 1;
        }
        self.references[i] += 1;
        if self.ready.has(i) {
            self.borrowers[i] += 1;
            return Access::Direct(page);
        }
        if let Some(waiters) = self.loading.get_mut(&i) {
            waiters.push(slot);
            self.joined += 1;
            self.counts.shared_fills += 1;
            return Access::Joined;
        }
        if self.references[i] < 2 {
            return Access::Read;
        }
        // One random candidate keeps the lookup cost bounded. A candidate
        // may still be needed across multiple full-key comparisons.
        let mut discard = None;
        if self.retiring.has(i) || self.selected.is_empty() && self.loading.len() == self.limit {
            self.counts.busy_fallbacks += 1;
            return Access::Read;
        }
        if self.selected.len() + self.loading.len() == self.limit {
            self.random ^= self.random << 13;
            self.random ^= self.random >> 7;
            self.random ^= self.random << 17;
            let pos = self.random as usize % self.selected.len();
            let victim = self.selected[pos].id;
            if self.borrowers[victim] != 0 {
                self.counts.busy_fallbacks += 1;
                return Access::Read;
            }
            // A replacement costs two advice operations and may displace
            // a hot page. Prefer reading once when popularity is similar.
            if self.references[i] < self.references[victim] * 2 {
                self.counts.frequency_fallbacks += 1;
                return Access::Read;
            }
            let old = self.selected.swap_remove(pos);
            self.ready.clear(old.id);
            self.counts.replacements += 1;
            if self.discard {
                self.retiring.set(old.id);
                discard = Some(old);
            }
        }
        self.loading.insert(i, vec![slot]);
        Access::Fill {
            target: page,
            discard,
        }
    }

    pub fn discarded(&mut self, page: Page, success: bool) {
        debug_assert!(self.retiring.has(page.id));
        self.retiring.clear(page.id);
        self.counts.discard_errors += u64::from(!success);
    }

    pub fn populated(&mut self, page: Page, success: bool) -> Option<Vec<usize>> {
        let slots = self.loading.remove(&page.id)?;
        self.joined -= slots.len() - 1;
        if success {
            self.ready.set(page.id);
            // Reserve the page for every waiter before advancing any one
            // of them. A continuation may immediately evict another page.
            self.borrowers[page.id] = slots.len().try_into().expect("bounded by ring depth");
            self.selected.push(page);
            self.counts.promotions += 1;
            self.counts.peak_eligible = self.counts.peak_eligible.max(self.selected.len());
            debug_assert!(self.selected.len() + self.loading.len() <= self.limit);
        } else {
            self.counts.population_errors += 1;
        }
        Some(slots)
    }

    pub fn release(&mut self, page: Page) {
        debug_assert!(self.ready.has(page.id));
        self.borrowers[page.id] -= 1;
    }

    pub fn reserved(&self) -> usize {
        self.joined
    }

    pub fn drained(&self) -> bool {
        self.joined == 0
            && self.loading.is_empty()
            && self.borrowers.iter().all(|n| *n == 0)
            && self.retiring.0.iter().all(|bits| *bits == 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page(id: usize) -> Page {
        Page {
            id,
            table: 0,
            offset: (id * 4096) as u64,
        }
    }

    #[test]
    fn protect_joiners_and_borrowers_then_order_replacement() {
        let mut c = Cache::new(70, 1, true);
        let (a, b) = (page(0), page(69));
        assert_eq!(c.access(a, 0), Access::Read);
        assert_eq!(
            c.access(a, 0),
            Access::Fill {
                target: a,
                discard: None
            }
        );
        assert_eq!(c.access(a, 1), Access::Joined);
        assert_eq!(c.reserved(), 1);
        assert_eq!(c.access(b, 2), Access::Read);
        assert_eq!(c.access(b, 2), Access::Read); // only slot reserved
        assert_eq!(c.populated(a, true), Some(vec![0, 1]));
        assert_eq!(c.reserved(), 0);
        c.release(a);
        assert_eq!(c.access(b, 2), Access::Read); // candidate key is in flight
        c.release(a);
        assert_eq!(c.access(b, 2), Access::Read);
        assert_eq!(c.access(b, 2), Access::Read);
        assert_eq!(c.counts.frequency_fallbacks, 2);
        assert_eq!(
            c.access(b, 2),
            Access::Fill {
                target: b,
                discard: Some(a)
            }
        );
        assert_eq!(c.access(a, 3), Access::Read);
        assert_eq!(c.access(b, 3), Access::Joined);
        c.discarded(a, false);
        assert_eq!(c.populated(b, true), Some(vec![2, 3]));
        c.release(b);
        c.release(b);
        assert_eq!(c.counts.peak_eligible, 1);
        assert_eq!(c.counts.discard_errors, 1);
        assert_eq!(c.counts.shared_fills, 2);
        assert!(c.drained());
    }

    #[test]
    fn failed_fill_does_not_publish_and_history_reset_keeps_ready_pages() {
        let mut c = Cache::new(3, 1, false);
        let a = page(0);
        assert_eq!(c.access(a, 0), Access::Read);
        assert!(matches!(c.access(a, 0), Access::Fill { .. }));
        assert_eq!(c.access(a, 1), Access::Joined);
        assert_eq!(c.populated(a, false), Some(vec![0, 1]));
        assert!(c.drained());
        assert_eq!(c.counts.population_errors, 1);
        assert_eq!(
            c.access(a, 1),
            Access::Fill {
                target: a,
                discard: None
            }
        );
        c.populated(a, true);
        c.release(a);
        assert_eq!(c.access(page(2), 0), Access::Read);
        c.age = 16_384;
        assert_eq!(c.access(a, 1), Access::Direct(a));
        c.release(a);
        assert_eq!(c.access(page(2), 0), Access::Read);
        for _ in 2..6 {
            assert_eq!(c.access(page(2), 0), Access::Read);
        }
        assert_eq!(
            c.access(page(2), 0),
            Access::Fill {
                target: page(2),
                discard: None
            }
        );
        c.populated(page(2), false);
        assert_eq!(c.counts.replacements, 1);
        assert!(c.drained());
    }

    #[test]
    fn stable_popularity_limits_churn_and_a_new_hot_page_can_take_over() {
        let mut c = Cache::new(2, 1, true);
        let (a, b) = (page(0), page(1));
        assert_eq!(c.access(a, 0), Access::Read);
        assert!(matches!(c.access(a, 0), Access::Fill { .. }));
        c.populated(a, true);
        c.release(a);
        for _ in 0..100_000 {
            assert_eq!(c.access(a, 0), Access::Direct(a));
            c.release(a);
            assert_eq!(c.access(b, 1), Access::Read);
        }
        assert_eq!(c.counts.replacements, 0);
        for _ in 0..32_768 {
            if let Access::Fill { target, discard } = c.access(b, 0) {
                assert_eq!((target, discard), (b, Some(a)));
                c.discarded(a, true);
                assert_eq!(c.populated(b, true), Some(vec![0]));
                c.release(b);
                break;
            }
        }
        assert_eq!(c.counts.replacements, 1);
        assert!(c.drained());
    }
}
