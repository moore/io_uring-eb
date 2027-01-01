use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    io::{self, Write},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};

use anyhow::{Result, ensure};

use super::{Bench, MS, SEC, wire};

pub(super) const MAX_BATCH: usize = 64;
pub(super) const FRAME: usize = wire::QUERY;

/// One virtual client owns one TCP stream and its own share of the phase.
/// No unused allowance can be transferred to a more responsive neighbor.
pub(super) struct Pacer {
    begin: u64,
    pub(super) end: u64,
    // Relative nanoseconds multiplied by aggregate rate to avoid rounding.
    rate: u64,
    step: u64,
    next: u64,
    remaining: usize,
    batch: usize,
    blocked: Option<u64>,
    waited: u64,
    parked: bool,
    offered: Option<u64>,
}

impl Pacer {
    pub(super) fn width(cfg: &Bench, phase: usize) -> usize {
        let demand = cfg.rates[phase] / cfg.connections as u64;
        let target = if demand < 10_000 {
            1
        } else {
            1 + demand * 700 / 1_000_000
        };
        (target.min(cfg.max_live) as usize)
            .min(cfg.batch_size)
            .min(cfg.live_cap())
    }

    pub(super) fn new(cfg: &Bench, phase: usize, client: usize) -> Self {
        let begin = phase as u64 * cfg.phase_ms * MS;
        // Stripe the nominal starts across all virtual clients, independently
        // of the number of generator threads. A client may batch only its own.
        Self {
            begin,
            end: begin + cfg.phase_ms * MS,
            rate: cfg.rates[phase],
            step: cfg.connections as u64 * SEC,
            next: client as u64 * SEC,
            remaining: cfg
                .starts(phase)
                .saturating_sub(client)
                .div_ceil(cfg.connections),
            batch: Self::width(cfg, phase),
            blocked: None,
            waited: 0,
            parked: false,
            offered: None,
        }
    }

    pub(super) fn due(&self, now: u64) -> usize {
        if (self.begin..self.end).contains(&now) && (now - self.begin) * self.rate >= self.next {
            self.remaining.min(self.batch)
        } else {
            0
        }
    }

    pub(super) fn blocked(&mut self, now: u64) {
        self.blocked.get_or_insert(now);
    }

    pub(super) fn advance(&mut self, now: u64, started: usize) {
        debug_assert!(started > 0 && started <= self.due(now));
        self.remaining -= started;
        self.offered = None;
        let at = (now - self.begin) * self.rate;
        let cost = started as u64 * self.step;
        // Keep cadence through small scheduling delays, but never accumulate
        // a backlog during a stall or transfer the missed starts elsewhere.
        if let Some(since) = self.blocked.take() {
            self.waited += now - since;
            self.next = at;
        } else if at >= self.next + cost {
            self.next = at;
        }
        self.next += cost;
    }

    pub(super) fn finish(&self) -> u64 {
        self.waited + self.blocked.map_or(0, |since| self.end - since)
    }
}

/// The heap contains at most one wakeup per socket. It holds no request
/// IDs, keys or payloads. A blocked client waits for its own credit or
/// write readiness without forcing a scan of every connection on each tick.
pub(super) struct Schedule {
    pub(super) end: u64,
    pub(super) period: u64,
    pacers: Vec<Pacer>,
    next: BinaryHeap<Reverse<(u64, usize)>>,
}

impl Schedule {
    pub(super) fn new(cfg: &Bench, phase: usize, shard: usize) -> Self {
        if cfg.demand.independent() {
            // The trace supplies all wakeups. Only the congestion controller's
            // reference period and the phase boundary apply in this mode.
            return Self {
                end: (phase + 1) as u64 * cfg.phase_ms * MS,
                period: (cfg.connections as u64 * SEC).div_ceil(cfg.rates[phase]),
                pacers: Vec::new(),
                next: BinaryHeap::new(),
            };
        }
        let pacers: Vec<_> = (shard..cfg.connections)
            .step_by(cfg.generators)
            .map(|id| Pacer::new(cfg, phase, id))
            .collect();
        let next = pacers
            .iter()
            .enumerate()
            .filter(|(_, p)| p.remaining != 0)
            .map(|(conn, p)| Reverse((p.next, conn)))
            .collect();
        Self {
            end: pacers[0].end,
            period: pacers[0].step.div_ceil(pacers[0].rate),
            pacers,
            next,
        }
    }

    pub(super) fn due(&self, now: u64) -> Option<(usize, usize)> {
        let &Reverse((_, conn)) = self.next.peek()?;
        let width = self.pacers[conn].due(now);
        (width > 0).then_some((conn, width))
    }

    pub(super) fn park(&mut self, conn: usize, now: u64) {
        let p = &mut self.pacers[conn];
        debug_assert!(!p.parked);
        p.blocked(now);
        p.parked = true;
        let Reverse((_, scheduled)) = self.next.pop().unwrap();
        debug_assert_eq!(scheduled, conn);
    }

    pub(super) fn offered(&self, conn: usize) -> Option<u64> {
        self.pacers[conn].offered
    }

    pub(super) fn defer(&mut self, conn: usize, now: u64, time: u64) {
        let p = &mut self.pacers[conn];
        p.blocked(now);
        p.offered.get_or_insert(now);
        p.next = (time.min(p.end) - p.begin) * p.rate;
        *self.next.peek_mut().unwrap() = Reverse((p.next, conn));
    }

    pub(super) fn wake(&mut self, conn: usize) {
        if self.pacers.is_empty() {
            return;
        }
        let p = &mut self.pacers[conn];
        if p.parked {
            p.parked = false;
            self.next.push(Reverse((p.next, conn)));
        }
    }

    // An explicit process-wide test cap can stall any sender. Keep it
    // scheduled because another generator may return the required credit.
    pub(super) fn blocked(&mut self, conn: usize, now: u64) {
        self.pacers[conn].blocked(now);
    }

    pub(super) fn advance(&mut self, conn: usize, now: u64, started: usize) {
        let p = &mut self.pacers[conn];
        p.advance(now, started);
        let mut entry = self.next.peek_mut().unwrap();
        let Reverse((_, scheduled)) = *entry;
        debug_assert_eq!(scheduled, conn);
        if p.remaining != 0 {
            *entry = Reverse((p.next, conn));
        } else {
            std::collections::binary_heap::PeekMut::pop(entry);
        }
    }

    pub(super) fn finish(&self) -> u64 {
        self.pacers.iter().map(Pacer::finish).sum()
    }
}

/// Shared across all workers. Covers unexpired GETs and reservations
/// held while a worker writes a group.
pub(super) struct LiveLimit {
    cap: usize,
    used: AtomicUsize,
    peak: AtomicUsize,
}

impl LiveLimit {
    pub(super) fn new(cap: usize) -> Self {
        Self {
            cap,
            used: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }

    #[cfg(test)]
    pub(super) fn full(&self) -> bool {
        self.used.load(Relaxed) == self.cap
    }

    // This counter is independent of the generator-local attempt records.
    // Reserve once per batch, even when several generators refill together.
    pub(super) fn reserve(&self, n: usize) -> bool {
        // Without a shared cap we still report the exact peak. The global
        // attempt bound makes overflow impossible, so no CAS loop is needed.
        if self.cap == usize::MAX {
            let live = self.used.fetch_add(n, Relaxed) + n;
            if live > self.peak.load(Relaxed) {
                self.peak.fetch_max(live, Relaxed);
            }
            return true;
        }
        let mut used = self.used.load(Relaxed);
        loop {
            if n > self.cap - used {
                return false;
            }
            match self
                .used
                .compare_exchange_weak(used, used + n, Relaxed, Relaxed)
            {
                Ok(_) => {
                    if used + n > self.peak.load(Relaxed) {
                        self.peak.fetch_max(used + n, Relaxed);
                    }
                    return true;
                }
                Err(actual) => used = actual,
            }
        }
    }

    pub(super) fn release(&self, n: usize) {
        if n != 0 {
            assert!(self.used.fetch_sub(n, Relaxed) >= n);
        }
    }

    pub(super) fn peak_after_drain(&self) -> usize {
        assert_eq!(self.used.load(Relaxed), 0);
        self.peak.load(Relaxed)
    }
}

// A short write commits every touched frame, including at most one partial
// frame. Keep only its suffix. Untouched frames are discarded and their
// IDs and slots are available to the next write.
#[derive(Default)]
pub(super) struct Output {
    tail: [u8; FRAME],
    left: usize,
    pub(super) started: usize,
    pub(super) writes: usize,
    pub(super) grouped: usize,
    pub(super) groups: usize,
    pub(super) partial: usize,
    pub(super) blocked: usize,
    pub(super) largest: usize,
}

impl Output {
    pub(super) fn pending(&self) -> bool {
        self.left != 0
    }

    pub(super) fn send(&mut self, writer: &mut impl Write, bytes: &[u8]) -> Result<usize> {
        debug_assert!(!self.pending() && !bytes.is_empty() && bytes.len().is_multiple_of(FRAME));
        let n = write_some(writer, bytes)?;
        if n == 0 {
            self.blocked += 1;
            return Ok(0);
        }
        self.writes += 1;
        self.partial += usize::from(n < bytes.len());
        let started = n.div_ceil(FRAME);
        self.started += started;
        self.left = started * FRAME - n;
        self.tail[..self.left].copy_from_slice(&bytes[n..n + self.left]);
        self.largest = self.largest.max(started);
        if started > 1 {
            self.groups += 1;
            self.grouped += started;
        }
        Ok(started)
    }

    pub(super) fn finish(&mut self, writer: &mut impl Write) -> Result<()> {
        let n = write_some(writer, &self.tail[..self.left])?;
        if n == 0 {
            self.blocked += 1;
        } else {
            self.writes += 1;
            self.partial += usize::from(n < self.left);
            self.tail.copy_within(n..self.left, 0);
            self.left -= n;
        }
        Ok(())
    }
}

fn write_some(writer: &mut impl Write, bytes: &[u8]) -> Result<usize> {
    loop {
        match writer.write(bytes) {
            Ok(n) => {
                ensure!(n > 0, "peer closed during a request write");
                return Ok(n);
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(0),
            Err(e) => return Err(e.into()),
        }
    }
}
