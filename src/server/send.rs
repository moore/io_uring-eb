//! Each writer exclusively owns its sockets. Watch EPOLLOUT only after WouldBlock.
mod batch;
use std::{
    collections::VecDeque,
    io::{self, Write},
    sync::atomic::Ordering::{AcqRel, Acquire, Release},
};

use anyhow::{Result, ensure};
use crossbeam_channel::{Receiver, Sender};
use io_uring::IoUring;
use rustix::event::{Timespec, epoll::Event};
use serde::Serialize;

use super::{BATCH, Bell, Frame, Receipt, Reply, Shared, deliver};
use crate::net::Reactor;
use batch::Batch;

const MAX_WRITE: usize = 32;

// Use the startup TCP send-buffer estimate as a byte allowance for
// one round. Divide it among the ready peers. A lone large frame
// always gets a chance to make progress, even on a small socket.
#[derive(Clone, Copy, Debug, Serialize)]
pub(super) struct Gather {
    frames: usize,
    bytes: usize,
    fixed: bool,
}

impl Gather {
    pub(super) fn new(exact: Option<usize>, bytes: usize) -> Result<Self> {
        let frames = exact.unwrap_or(MAX_WRITE);
        ensure!(
            (1..=MAX_WRITE).contains(&frames),
            "frames-per-write must be 1..{MAX_WRITE}"
        );
        Ok(Self {
            frames,
            bytes,
            fixed: exact.is_some(),
        })
    }

    pub(super) fn share(mut self, peers: usize) -> Self {
        self.bytes /= peers.max(1);
        self
    }

    pub(super) fn count(self, output: &Output) -> usize {
        let n = output.ready.len().min(self.frames);
        if n <= 1 || self.fixed {
            return n;
        }
        if output.sent != 0 {
            return 1;
        }
        let mut left = self.bytes;
        output
            .ready
            .iter()
            .take(n)
            .take_while(|r| {
                let Some(rest) = left.checked_sub(r.frame.bytes().len()) else {
                    return false;
                };
                left = rest;
                true
            })
            .count()
            .max(1)
    }
}

impl Frame {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Value(data, _) => data,
            Self::Empty(header) => header,
            Self::Canceled => unreachable!("canceled GET cannot be queued for writing"),
        }
    }
}

#[derive(Default)]
pub(super) struct Output {
    pub ready: VecDeque<Reply>,
    // Only the first frame may have been partially sent.
    pub sent: usize,
    pub blocked: bool,
}

impl Output {
    // A blocked stream can hold frames from several different pools.
    fn mark_blocked(&self, shared: &Shared, blocked: bool) -> usize {
        let mut held = 0;
        for reply in &self.ready {
            if let Frame::Value(_, origin) = reply.frame {
                let count = &shared.queries[origin].blocked_buffers;
                if blocked {
                    count.fetch_add(1, AcqRel);
                } else {
                    count.fetch_sub(1, AcqRel);
                }
                held += 1;
            }
        }
        held
    }
}

#[derive(Debug, Default, Serialize)]
pub(super) struct Stats {
    pub sent_frames: u64,
    pub canceled_frames: u64,
    pub sent_bytes: u64,
    pub output_calls: u64,
    pub grouped_calls: u64,
    pub ring_sends: u64,
    pub ring_enters: u64,
    pub ring_groups: u64,
    pub max_send_batch: usize,
    pub max_frames_per_write: usize,
    pub max_queued_replies: usize,
    pub max_ready_streams: usize,
    pub blocked_writes: u64,
    pub max_blocked_streams: usize,
    pub max_blocked_buffers: usize,
}

impl Stats {
    pub(super) fn merge(&mut self, other: &Self) {
        self.sent_frames += other.sent_frames;
        self.canceled_frames += other.canceled_frames;
        self.sent_bytes += other.sent_bytes;
        self.output_calls += other.output_calls;
        self.max_queued_replies = self.max_queued_replies.max(other.max_queued_replies);
        self.max_ready_streams = self.max_ready_streams.max(other.max_ready_streams);
        self.grouped_calls += other.grouped_calls;
        self.ring_sends += other.ring_sends;
        self.ring_enters += other.ring_enters;
        self.ring_groups += other.ring_groups;
        self.max_send_batch = self.max_send_batch.max(other.max_send_batch);
        self.max_frames_per_write = self.max_frames_per_write.max(other.max_frames_per_write);
        self.blocked_writes += other.blocked_writes;
        // Writers record high-water marks from the global blocked counts.
        self.max_blocked_streams = self.max_blocked_streams.max(other.max_blocked_streams);
        self.max_blocked_buffers = self.max_blocked_buffers.max(other.max_blocked_buffers);
    }
}

pub(super) struct Writer {
    pub reactor: Reactor,
    pub idle: super::idle::Idle,
    pub outputs: Vec<Output>,
    pub active: VecDeque<usize>,
    pub blocked_buffers: usize,
    pub blocked_streams: usize,
    buffers: usize,
    gather: Gather,
    pub sockets: super::width::Width,
    pub collect_turn: super::width::Width,
    pub output_turn: super::width::Width,
    ring: Option<IoUring>,
    ready: Receiver<Reply>,
    receipts: Sender<Receipt>,
    recycle: Vec<Sender<Vec<u8>>>,
    retired: bool,
    recycled: u8,
    pub stats: Stats,
    pub io_errors: u64,
}

impl Writer {
    pub(super) fn new(
        plan: &super::tuning::Plan,
        ring: Option<IoUring>,
        ready: Receiver<Reply>,
        receipts: Sender<Receipt>,
        recycle: Vec<Sender<Vec<u8>>>,
    ) -> Result<Self> {
        Ok(Self {
            reactor: Reactor::new()?,
            idle: super::idle::Idle::new(plan.writer_spins, plan.fixed_writer_spin),
            outputs: Vec::new(),
            active: VecDeque::new(),
            blocked_buffers: 0,
            blocked_streams: 0,
            buffers: plan.buffers,
            collect_turn: plan.collect_burst,
            output_turn: plan.output_burst,
            gather: plan.gather,
            sockets: super::width::Width::new(plan.write_batch, plan.write_batch, plan.fixed_batch),
            ring,
            ready,
            receipts,
            recycle,
            retired: false,
            recycled: 0,
            stats: Stats::default(),
            io_errors: 0,
        })
    }

    fn hold_buffers(&mut self, count: usize, shared: &Shared) {
        self.blocked_buffers += count;
        let total = shared.blocked_buffers.fetch_add(count, AcqRel) + count;
        debug_assert!(total <= self.buffers);
        self.stats.max_blocked_buffers = self.stats.max_blocked_buffers.max(total);
    }

    pub(super) fn block(&mut self, id: usize, shared: &Shared) -> Result<()> {
        let output = &mut self.outputs[id];
        debug_assert!(!output.blocked);
        let peer = &output.ready[0].peer;
        self.reactor.add_writer(&peer.stream, id)?;
        peer.blocked.store(true, Release);
        output.blocked = true;
        self.blocked_streams += 1;
        self.stats.blocked_writes += 1;
        let total = shared.blocked_streams.fetch_add(1, AcqRel) + 1;
        self.stats.max_blocked_streams = self.stats.max_blocked_streams.max(total);
        let held = output.mark_blocked(shared, true);
        self.hold_buffers(held, shared);
        Ok(())
    }

    pub(super) fn unblock(&mut self, id: usize, shared: &Shared) -> Result<()> {
        let output = &mut self.outputs[id];
        debug_assert!(output.blocked);
        let peer = &output.ready[0].peer;
        self.reactor.remove(&peer.stream)?;
        peer.blocked.store(false, Release);
        output.blocked = false;
        self.blocked_streams -= 1;
        shared.blocked_streams.fetch_sub(1, AcqRel);
        let held = output.mark_blocked(shared, false);
        self.blocked_buffers -= held;
        shared.blocked_buffers.fetch_sub(held, AcqRel);
        self.active.push_back(id);
        Ok(())
    }

    pub(super) fn collect(&mut self, shared: &Shared) -> Result<bool> {
        let waiting = self.ready.len();
        self.stats.max_queued_replies = self.stats.max_queued_replies.max(waiting);
        self.collect_turn.observe(waiting);
        let count = waiting.min(self.collect_turn.limit);
        for _ in 0..count {
            let Ok(reply) = self.ready.try_recv() else {
                break;
            };
            if matches!(reply.frame, Frame::Canceled) || reply.peer.closed.load(Acquire) {
                self.release(reply, false)?;
                continue;
            }
            let id = reply.peer.id;
            if id >= self.outputs.len() {
                self.outputs.resize_with(id + 1, Output::default);
            }
            // A nonempty queue is either scheduled exactly once or blocked.
            if self.outputs[id].ready.is_empty() {
                self.active.push_back(id);
            } else if self.outputs[id].blocked
                && let Frame::Value(_, origin) = reply.frame
            {
                shared.queries[origin].blocked_buffers.fetch_add(1, AcqRel);
                self.hold_buffers(1, shared);
            }
            self.outputs[id].ready.push_back(reply);
        }
        Ok(count != 0)
    }

    fn release(&mut self, reply: Reply, sent: bool) -> Result<()> {
        let conn = reply.peer.id;
        drop(reply.peer);
        self.stats.sent_frames += u64::from(sent);
        self.stats.canceled_frames += u64::from(!sent);
        if let Frame::Value(data, origin) = reply.frame {
            deliver(&self.recycle[origin], data)?;
            self.recycled |= 1 << origin;
        }
        deliver(&self.receipts, Receipt { conn, sent })?;
        self.retired = true;
        Ok(())
    }

    pub(super) fn written(&mut self, id: usize, mut bytes: usize) -> Result<()> {
        self.stats.sent_bytes += bytes as u64;
        while bytes != 0 {
            let output = &mut self.outputs[id];
            let left = output.ready[0].frame.bytes().len() - output.sent;
            if bytes < left {
                output.sent += bytes;
                break;
            }
            bytes -= left;
            output.sent = 0;
            let reply = output.ready.pop_front().unwrap();
            self.release(reply, true)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn write_ready(&mut self, id: usize, shared: &Shared) -> Result<()> {
        self.send_one(id, shared, self.gather.share(self.active.len() + 1))
    }

    fn send_one(&mut self, id: usize, shared: &Shared, gather: Gather) -> Result<()> {
        let output = &self.outputs[id];
        debug_assert!(!output.blocked);
        let peer = &output.ready[0].peer;
        if !peer.closed.load(Acquire) {
            let mut slices = [io::IoSlice::new(&[]); MAX_WRITE];
            let count = gather.count(output);
            self.stats.max_frames_per_write = self.stats.max_frames_per_write.max(count);
            for (i, reply) in output.ready.iter().take(count).enumerate() {
                let start = if i == 0 { output.sent } else { 0 };
                slices[i] = io::IoSlice::new(&reply.frame.bytes()[start..]);
            }
            self.stats.output_calls += 1;
            self.stats.grouped_calls += u64::from(count > 1);
            self.stats.max_send_batch = self.stats.max_send_batch.max(1);
            let result = loop {
                match (&peer.stream).write_vectored(&slices[..count]) {
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    r => break r,
                }
            };
            return self.finish_write(id, shared, result);
        }
        self.cancel_output(id)
    }

    fn finish_write(
        &mut self,
        id: usize,
        shared: &Shared,
        result: io::Result<usize>,
    ) -> Result<()> {
        match result {
            Ok(n) if n > 0 => self.written(id, n)?,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return self.block(id, shared),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
            _ => {
                self.io_errors += 1;
                self.outputs[id].ready[0].peer.close();
                return self.cancel_output(id);
            }
        }
        if !self.outputs[id].ready.is_empty() {
            self.active.push_back(id);
        }
        Ok(())
    }

    fn cancel_output(&mut self, id: usize) -> Result<()> {
        self.outputs[id].sent = 0;
        while let Some(reply) = self.outputs[id].ready.pop_front() {
            self.release(reply, false)?;
        }
        Ok(())
    }

    fn write_replies(&mut self, shared: &Shared, batch: &mut Batch) -> Result<()> {
        // Snapshot the round so a partial write cannot starve other peers.
        self.stats.max_ready_streams = self.stats.max_ready_streams.max(self.active.len());
        self.output_turn.observe(self.active.len());
        let mut left = self.active.len().min(self.output_turn.limit);
        let gather = self.gather.share(self.active.len());
        self.sockets.observe(left);
        let mut ids = [0; BATCH];
        while left != 0 {
            let take = left.min(self.sockets.limit);
            left -= take;
            if take == 1 {
                let id = self.active.pop_front().unwrap();
                self.send_one(id, shared, gather)?;
                continue;
            }
            let mut n = 0;
            for _ in 0..take {
                let id = self.active.pop_front().unwrap();
                if self.outputs[id].ready[0].peer.closed.load(Acquire) {
                    self.cancel_output(id)?;
                } else {
                    ids[n] = id;
                    n += 1;
                }
            }
            if n == 0 {
                continue;
            }
            if n == 1 {
                self.send_one(ids[0], shared, gather)?;
                continue;
            }
            let ring = self.ring.as_mut().expect("multi-socket writer has a ring");
            let results =
                batch.send(ring, &ids[..n], &mut self.outputs, gather, &mut self.stats)?;
            for (&id, &res) in ids[..n].iter().zip(results) {
                let result = if res < 0 {
                    Err(io::Error::from_raw_os_error(-res))
                } else {
                    Ok(res as usize)
                };
                self.finish_write(id, shared, result)?;
            }
        }
        while self.recycled != 0 {
            let i = self.recycled.trailing_zeros() as usize;
            self.recycled &= self.recycled - 1;
            shared.queries[i].bell.notify();
        }
        if self.retired {
            shared.receive.notify();
            self.retired = false;
        }
        Ok(())
    }

    fn resume(&mut self, events: &[Event], shared: &Shared) -> Result<()> {
        for event in events {
            self.unblock(event.data.u64() as usize, shared)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn step(&mut self, shared: &Shared) -> Result<()> {
        self.write_replies(shared, &mut Batch::new(self.sockets.bound))
    }

    pub(super) fn run(&mut self, shared: &Shared, bell: &Bell) -> Result<()> {
        let mut batch = Batch::new(self.sockets.bound);
        let mut events = Vec::with_capacity(BATCH);
        while !shared.stopping.load(Acquire) {
            if self.collect(shared)? || !self.active.is_empty() {
                if self.blocked_streams != 0 {
                    bell.poll(&self.reactor, &mut events, Some(&Timespec::default()))?;
                    self.resume(&events, shared)?;
                }
                self.write_replies(shared, &mut batch)?;
                self.idle.worked();
            } else if self.idle.poll() {
                std::hint::spin_loop();
            } else {
                bell.wait(&self.reactor, &mut events, || {
                    !self.ready.is_empty() || shared.stopping.load(Acquire)
                })?;
                self.resume(&events, shared)?;
            }
        }
        Ok(())
    }

    pub(super) fn finish(&self) -> Result<()> {
        ensure!(
            self.active.is_empty()
                && self.ready.is_empty()
                && self.blocked_streams == 0
                && self.blocked_buffers == 0
                && self
                    .outputs
                    .iter()
                    .all(|o| o.ready.is_empty() && o.sent == 0 && !o.blocked),
            "output left at shutdown"
        );
        Ok(())
    }
}
