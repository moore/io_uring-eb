//! The shared counter covers live requests plus reservations for a write in
//! progress. It does not include the local FIFO or expired, unanswered IDs.
use std::{
    collections::VecDeque,
    io::{self, Write},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};

use anyhow::{Result, ensure};

use super::{Bench, resp, wire};

pub(super) const MAX_BATCH: usize = 64;
pub(super) const FRAME: usize = if wire::QUERY > resp::QUERY {
    wire::QUERY
} else {
    resp::QUERY
};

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
        self.cap != 0 && self.used.load(Relaxed) == self.cap
    }

    // This counter is independent of the generator-local attempt records.
    // Reserve once per batch, even when several generators refill together.
    pub(super) fn reserve(&self, requested: usize) -> usize {
        if self.cap == 0 {
            return requested;
        }
        let mut used = self.used.load(Relaxed);
        loop {
            let n = requested.min(self.cap - used);
            if n == 0 {
                return 0;
            }
            match self
                .used
                .compare_exchange_weak(used, used + n, Relaxed, Relaxed)
            {
                Ok(_) => {
                    if used + n > self.peak.load(Relaxed) {
                        self.peak.fetch_max(used + n, Relaxed);
                    }
                    return n;
                }
                Err(actual) => used = actual,
            }
        }
    }

    pub(super) fn release(&self, n: usize) {
        if self.cap != 0 && n != 0 {
            assert!(self.used.fetch_sub(n, Relaxed) >= n);
        }
    }

    pub(super) fn peak_after_drain(&self) -> Option<usize> {
        assert_eq!(self.used.load(Relaxed), 0);
        (self.cap != 0).then(|| self.peak.load(Relaxed))
    }
}

#[derive(Default)]
pub(super) struct Queue {
    pub(super) ids: VecDeque<usize>,
    // Once blocked by capacity, do not start a new collection timer as
    // replies arrive. Fill every available slot until the backlog drains.
    pub(super) ready: bool,
}

impl Queue {
    pub(super) fn pop(&mut self) -> usize {
        let id = self.ids.pop_front().unwrap();
        if self.ids.is_empty() {
            self.ready = false;
        }
        id
    }

    pub(super) fn should_flush(
        &self,
        cfg: &Bench,
        oldest_age_ns: u64,
        width: usize,
        room: usize,
    ) -> bool {
        // Ordinary refills use every slot. The full-group policy can wait
        // briefly for enough slots but can never override the time limit.
        let full = cfg.prefer_full_groups();
        (!full && self.ready)
            || (self.ids.len() >= width && (!full || room >= width))
            || oldest_age_ns >= cfg.batch_wait_us.min(cfg.deadline_us) * 1000
            || oldest_age_ns >= cfg.deadline_us * 500
    }
}

// A short write commits every touched frame, including at most one partial
// frame. Keep only its suffix. Untouched GETs stay in the FIFO so their
// budgets can be shortened or they can expire before the next write.
#[derive(Default)]
pub(super) struct Output {
    tail: [u8; FRAME],
    left: usize,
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

    pub(super) fn send(
        &mut self,
        writer: &mut impl Write,
        bytes: &[u8],
        frame: usize,
    ) -> Result<usize> {
        debug_assert!(!self.pending() && !bytes.is_empty() && bytes.len().is_multiple_of(frame));
        let n = write_some(writer, bytes)?;
        if n == 0 {
            self.blocked += 1;
            return Ok(0);
        }
        self.writes += 1;
        self.partial += usize::from(n < bytes.len());
        let started = n.div_ceil(frame);
        self.left = started * frame - n;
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
