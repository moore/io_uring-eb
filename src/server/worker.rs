//! One owner for the immutable index, io_uring and its file-buffer pool.
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc,
        atomic::Ordering::{AcqRel, Acquire},
    },
};

use anyhow::{Result, ensure};
use crossbeam_channel::{Receiver, Sender};
use serde::Serialize;

use super::width::Width;
use super::{Frame, Job, Peer, Reply, Shared, deliver};
use crate::{
    fixture::Record,
    net::Reactor,
    transfer::Reads,
    wire::{self, Status},
};

#[derive(Debug, Default, Serialize)]
pub(super) struct Stats {
    pub file_reads: u64,
    pub max_reads: usize,
    pub read_contractions: u64,
    pub max_buffers: usize,
    pub allocated_buffers: usize,
    pub buffer_stalls: u64,
    pub depth_stalls: u64,
    pub max_queued: usize,
}

pub(super) struct Worker {
    pub reactor: Reactor,
    pub idle: super::idle::Idle,
    pub reads: Reads<Arc<Peer>>,
    pub depth: Width,
    pub turn_size: Width,
    pub index: HashMap<u64, Record>,
    pub jobs: Receiver<Job>,
    pub held: VecDeque<Job>,
    replies: Vec<Sender<Reply>>,
    notify: u8,
    free: Receiver<Vec<u8>>,
    pub stats: Stats,
    pub io_errors: u64,
}

impl Worker {
    pub(super) fn new(
        index: HashMap<u64, Record>,
        reads: Reads<Arc<Peer>>,
        jobs: Receiver<Job>,
        replies: Vec<Sender<Reply>>,
        free: Receiver<Vec<u8>>,
        cfg: &super::Config,
        plan: &super::tuning::Plan,
    ) -> Result<Self> {
        let reactor = Reactor::new()?;
        reactor.add(reads.fd(), 0)?;
        Ok(Self {
            reactor,
            idle: super::idle::Idle::new(plan.query_spins, cfg.fixed.query_spins.is_some()),
            reads,
            depth: Width::new(plan.depth, plan.ring_depth, cfg.fixed.depth.is_some()),
            turn_size: plan.query_burst,
            index,
            jobs,
            held: VecDeque::new(),
            replies,
            notify: 0,
            free,
            stats: Stats::default(),
            io_errors: 0,
        })
    }

    pub(super) fn recycle(&mut self) {
        while let Ok(data) = self.free.try_recv() {
            self.reads.recycle(data);
        }
    }

    fn publish(&mut self, reply: Reply) -> Result<()> {
        let writer = reply.peer.writer;
        self.notify |= 1 << writer;
        deliver(&self.replies[writer], reply)
    }

    fn complete(&mut self) -> Result<()> {
        while let Some(done) = self.reads.reap()? {
            let peer = done.conn;
            if let Err(e) = done.result {
                self.io_errors += 1;
                eprintln!("file read failed on connection {}: {e}", peer.id);
                peer.close();
            }
            let frame = if peer.closed.load(Acquire) {
                self.reads.recycle(done.frame);
                Frame::Canceled
            } else {
                Frame::Value(done.frame)
            };
            self.publish(Reply { peer, frame })?;
        }
        Ok(())
    }

    fn cancel_closed(&mut self) -> Result<()> {
        for _ in 0..self.held.len() {
            let job = self.held.pop_front().unwrap();
            if job.peer.closed.load(Acquire) {
                self.publish(Reply {
                    peer: job.peer,
                    frame: Frame::Canceled,
                })?;
            } else {
                self.held.push_back(job);
            }
        }
        Ok(())
    }

    pub(super) fn turn(&mut self, shared: &Shared) -> Result<bool> {
        self.recycle();
        if self.reads.pending() != 0 {
            self.complete()?;
        }
        if shared.cancel_pending.load(Acquire) && shared.cancel_pending.swap(false, AcqRel) {
            self.cancel_closed()?;
        }
        let waiting = self.jobs.len() + self.held.len();
        self.stats.max_queued = self.stats.max_queued.max(waiting);
        let mut active = self.notify != 0;
        let before = self.stats.file_reads;
        if waiting != 0 && (self.held.is_empty() || self.reads.can_start(self.depth.limit)) {
            self.turn_size.observe(waiting);
        }
        for _ in 0..waiting.min(self.turn_size.limit) {
            // Preserve GET order when buffers run out, but keep consuming
            // closed peers' jobs so disconnects can return their credits.
            let room = self.reads.can_start(self.depth.limit);
            let next = if room {
                self.held.pop_front().or_else(|| self.jobs.try_recv().ok())
            } else {
                self.jobs.try_recv().ok()
            };
            let Some(job) = next else { break };
            active = true;
            let id = job.id;
            let frame = if job.peer.closed.load(Acquire) {
                Frame::Canceled
            } else {
                // A miss or empty hit does not need a read slot. Once
                // a job really needs to wait, preserve FIFO dispatch.
                if !room && !self.held.is_empty() {
                    self.defer(job);
                    continue;
                }
                let record = job.key.and_then(|k| self.index.get(&k).copied());
                if let Some(record) = record
                    && record.len != 0
                {
                    if !room {
                        self.defer(job);
                        continue;
                    }
                    self.reads.start(job.peer, id, record)?;
                    self.stats.file_reads += 1;
                    self.stats.max_reads = self.stats.max_reads.max(self.reads.pending());
                    self.stats.max_buffers = self.stats.max_buffers.max(self.reads.in_use());
                    continue;
                }
                let status = if record.is_some() {
                    Status::Hit
                } else {
                    Status::Miss
                };
                Frame::Empty(wire::header(id, status, 0))
            };
            self.publish(Reply {
                peer: job.peer,
                frame,
            })?;
        }
        if self.stats.file_reads != before {
            // A buffer shortage cannot be relieved by deeper reads.
            let deferred = self.held.len().min(self.reads.available());
            // Reuse the receiver's throughput and residence decisions.
            // A stale hint can change the next batch but never its safety.
            let useful = shared.useful.load(std::sync::atomic::Ordering::Relaxed);
            self.stats.read_contractions += u64::from(
                self.depth
                    .observe_bounded(self.reads.pending() + deferred, useful),
            );
        }
        // Signal only the writers that received work in this turn.
        while self.notify != 0 {
            let writer = self.notify.trailing_zeros() as usize;
            self.notify &= self.notify - 1;
            shared.write[writer].notify();
        }
        // A short or interrupted completion may also require resubmission.
        if self.reads.pending() != 0 {
            self.reads.flush()?;
        }
        Ok(active)
    }

    fn defer(&mut self, job: Job) {
        if self.reads.available() == 0 {
            self.stats.buffer_stalls += 1;
        } else {
            self.stats.depth_stalls += 1;
        }
        self.held.push_back(job);
    }

    pub(super) fn run(&mut self, shared: &Shared) -> Result<()> {
        let mut events = Vec::with_capacity(2);
        while !shared.stopping.load(Acquire) {
            if self.turn(shared)? {
                self.idle.worked();
            } else if self.idle.poll() {
                std::hint::spin_loop();
            } else {
                shared.query.wait(&self.reactor, &mut events, || {
                    !self.jobs.is_empty()
                        || !self.free.is_empty()
                        || shared.cancel_pending.load(Acquire)
                        || shared.stopping.load(Acquire)
                })?;
            }
        }
        Ok(())
    }

    pub(super) fn finish(&mut self, buffers: usize) -> Result<()> {
        self.recycle();
        self.stats.allocated_buffers = self.reads.allocated();
        ensure!(
            self.jobs.is_empty()
                && self.held.is_empty()
                && self.reads.pending() == 0
                && self.reads.available() == buffers,
            "query work or buffers left at shutdown"
        );
        Ok(())
    }
}
