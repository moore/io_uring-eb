use std::{
    io::{self, Write},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};

use anyhow::{Result, ensure};

use super::{Bench, MS, SEC, wire};

pub(super) const MAX_BATCH: usize = 64;
pub(super) const FRAME: usize = wire::QUERY;

/// The phase rate is a ceiling shared by the workers. Only the next write
/// has a due time. A blocked generator never builds a list of missed starts.
pub(super) struct Pacer {
    begin: u64,
    pub(super) end: u64,
    // Relative nanoseconds multiplied by rate, to avoid per-write rounding.
    rate: u64,
    step: u64,
    next: u64,
    remaining: usize,
    batch: usize,
    blocked: Option<u64>,
    waited: u64,
}

impl Pacer {
    pub(super) fn new(cfg: &Bench, phase: usize, shard: usize) -> Self {
        let rate = cfg.rates[phase];
        let begin = phase as u64 * cfg.phase_ms * MS;
        // This worker can use any of its streams for the next write.
        // Keep single GETs for light traffic and cap the burst by 700 us
        // of demand here. Opening more sockets does not change the rate.
        let per_worker = rate / cfg.generators as u64;
        let batch = if per_worker < 10_000 {
            1
        } else {
            1 + per_worker * 700 / 1_000_000
        } as usize;
        Self {
            begin,
            end: begin + cfg.phase_ms * MS,
            rate,
            step: cfg.generators as u64 * SEC,
            next: shard as u64 * SEC,
            remaining: cfg.starts(phase) / cfg.generators,
            batch: batch.min(cfg.batch_size).min(cfg.max_live_total),
            blocked: None,
            waited: 0,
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

    fn resume(&mut self, now: u64) -> bool {
        if let Some(start) = self.blocked.take() {
            self.waited += now - start;
            true
        } else {
            false
        }
    }

    pub(super) fn sent(&mut self, now: u64, started: usize) {
        debug_assert!(started > 0 && started <= self.due(now));
        self.remaining -= started;
        let at = (now - self.begin) * self.rate;
        let cost = started as u64 * self.step;
        // Keep the cadence through short scheduling delays. After a
        // stall, restart at the actual send time without catching up.
        if self.resume(now) || at >= self.next + cost {
            self.next = at;
        }
        self.next += cost;
    }

    pub(super) fn finish(mut self) -> u64 {
        self.resume(self.end);
        self.waited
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

    pub(super) fn full(&self) -> bool {
        self.used.load(Relaxed) == self.cap
    }

    // This counter is independent of the generator-local attempt records.
    // Reserve once per batch, even when several generators refill together.
    pub(super) fn reserve(&self, n: usize) -> bool {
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
