//! Only this thread writes sockets. Watch EPOLLOUT only after WouldBlock.
use std::{
    collections::VecDeque,
    io::{self, Write},
    sync::atomic::Ordering::{Acquire, Release},
};

use anyhow::{Result, ensure};
use crossbeam_channel::{Receiver, Sender};
use rustix::event::{Timespec, epoll::Event};
use serde::Serialize;

use super::{BATCH, Frame, Receipt, Reply, Shared, deliver};
use crate::net::Reactor;

const MAX_WRITE: usize = 32;

impl Frame {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Value(data) => data,
            Self::Empty(header) | Self::Rejected(header) => header,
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
    fn held_buffers(&self) -> usize {
        self.ready
            .iter()
            .filter(|r| matches!(r.frame, Frame::Value(_)))
            .count()
    }
}

#[derive(Debug, Default, Serialize)]
pub(super) struct Stats {
    pub output_calls: u64,
    pub grouped_calls: u64,
    pub blocked_writes: u64,
    pub max_blocked_streams: usize,
    pub max_blocked_buffers: usize,
}

pub(super) struct Writer {
    pub reactor: Reactor,
    pub outputs: Vec<Output>,
    pub active: VecDeque<usize>,
    pub blocked_buffers: usize,
    pub blocked_streams: usize,
    buffers: usize,
    ready: Receiver<Reply>,
    receipts: Sender<Receipt>,
    recycle: Sender<Vec<u8>>,
    retired: bool,
    recycled: bool,
    pub stats: Stats,
    pub io_errors: u64,
}

impl Writer {
    pub(super) fn new(
        buffers: usize,
        ready: Receiver<Reply>,
        receipts: Sender<Receipt>,
        recycle: Sender<Vec<u8>>,
    ) -> Result<Self> {
        Ok(Self {
            reactor: Reactor::new()?,
            outputs: Vec::new(),
            active: VecDeque::new(),
            blocked_buffers: 0,
            blocked_streams: 0,
            buffers,
            ready,
            receipts,
            recycle,
            retired: false,
            recycled: false,
            stats: Stats::default(),
            io_errors: 0,
        })
    }

    fn hold_buffers(&mut self, count: usize, shared: &Shared) {
        self.blocked_buffers += count;
        debug_assert!(self.blocked_buffers <= self.buffers);
        self.stats.max_blocked_buffers = self.stats.max_blocked_buffers.max(self.blocked_buffers);
        if self.blocked_buffers == self.buffers {
            shared.buffers_stalled.store(true, Release);
        }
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
        self.stats.max_blocked_streams = self.stats.max_blocked_streams.max(self.blocked_streams);
        let held = output.held_buffers();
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
        self.blocked_buffers -= output.held_buffers();
        if self.blocked_buffers < self.buffers {
            shared.buffers_stalled.store(false, Release);
        }
        self.active.push_back(id);
        Ok(())
    }

    pub(super) fn collect(&mut self, shared: &Shared) -> Result<bool> {
        let count = self.ready.len().min(BATCH);
        let mut picked_up = 0;
        for _ in 0..count {
            let Ok(reply) = self.ready.try_recv() else {
                break;
            };
            if matches!(reply.frame, Frame::Rejected(_)) {
                picked_up += 1;
            }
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
            } else if self.outputs[id].blocked && matches!(reply.frame, Frame::Value(_)) {
                self.hold_buffers(1, shared);
            }
            self.outputs[id].ready.push_back(reply);
        }
        if picked_up != 0 {
            // Release only the global transit credits. The socket still owns
            // a separate slot for each unsent refusal.
            shared.picked_up.fetch_add(picked_up, Release);
        }
        Ok(count != 0)
    }

    fn release(&mut self, reply: Reply, sent: bool) -> Result<()> {
        let conn = reply.peer.id;
        drop(reply.peer);
        let nak = matches!(reply.frame, Frame::Rejected(_));
        if let Frame::Value(data) = reply.frame {
            deliver(&self.recycle, data)?;
            self.recycled = true;
        }
        deliver(&self.receipts, Receipt { conn, nak, sent })?;
        self.retired = true;
        Ok(())
    }

    pub(super) fn written(&mut self, id: usize, mut bytes: usize) -> Result<()> {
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

    pub(super) fn write_ready(&mut self, id: usize, shared: &Shared) -> Result<()> {
        let output = &self.outputs[id];
        debug_assert!(!output.blocked);
        let peer = &output.ready[0].peer;
        if !peer.closed.load(Acquire) {
            let mut slices = [io::IoSlice::new(&[]); MAX_WRITE];
            let count = output.ready.len().min(MAX_WRITE);
            for (i, reply) in output.ready.iter().take(count).enumerate() {
                let start = if i == 0 { output.sent } else { 0 };
                slices[i] = io::IoSlice::new(&reply.frame.bytes()[start..]);
            }
            self.stats.output_calls += 1;
            self.stats.grouped_calls += u64::from(count > 1);
            let result = loop {
                match (&peer.stream).write_vectored(&slices[..count]) {
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    r => break r,
                }
            };
            match result {
                Ok(n) if n > 0 => {
                    self.written(id, n)?;
                    if !self.outputs[id].ready.is_empty() {
                        self.active.push_back(id);
                    }
                    return Ok(());
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return self.block(id, shared),
                _ => {
                    self.io_errors += 1;
                    peer.close();
                }
            }
        }
        self.outputs[id].sent = 0;
        while let Some(reply) = self.outputs[id].ready.pop_front() {
            self.release(reply, false)?;
        }
        Ok(())
    }

    pub(super) fn write_replies(&mut self, shared: &Shared) -> Result<()> {
        // Snapshot the round so a partial write cannot starve other peers.
        for _ in 0..self.active.len().min(BATCH) {
            let id = self.active.pop_front().unwrap();
            self.write_ready(id, shared)?;
        }
        if self.recycled {
            shared.query.notify();
            self.recycled = false;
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

    pub(super) fn run(&mut self, shared: &Shared) -> Result<()> {
        let mut events = Vec::with_capacity(BATCH);
        let mut spins = 0;
        while !shared.stopping.load(Acquire) {
            if self.collect(shared)? || !self.active.is_empty() {
                if self.blocked_streams != 0 {
                    shared
                        .write
                        .poll(&self.reactor, &mut events, Some(&Timespec::default()))?;
                    self.resume(&events, shared)?;
                }
                self.write_replies(shared)?;
                spins = super::CHANNEL_SPINS;
            } else if spins != 0 {
                spins -= 1;
                std::hint::spin_loop();
            } else {
                shared.write.wait(&self.reactor, &mut events, || {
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
