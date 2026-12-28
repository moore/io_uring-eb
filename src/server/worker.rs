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

use super::{BATCH, Frame, Job, Kind, Peer, Reply, Shared, deliver};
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
    pub max_queued: usize,
}

pub(super) struct Worker {
    pub reactor: Reactor,
    pub reads: Reads<Arc<Peer>>,
    pub index: HashMap<u64, Record>,
    pub jobs: Receiver<Job>,
    pub held: VecDeque<Job>,
    replies: Sender<Reply>,
    free: Receiver<Vec<u8>>,
    pub stats: Stats,
    pub io_errors: u64,
}

impl Worker {
    pub(super) fn new(
        index: HashMap<u64, Record>,
        reads: Reads<Arc<Peer>>,
        jobs: Receiver<Job>,
        replies: Sender<Reply>,
        free: Receiver<Vec<u8>>,
    ) -> Result<Self> {
        let reactor = Reactor::new()?;
        reactor.add(reads.fd(), 0)?;
        Ok(Self {
            reactor,
            reads,
            index,
            jobs,
            held: VecDeque::new(),
            replies,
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

    fn complete(&mut self) -> Result<bool> {
        let mut produced = false;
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
            deliver(&self.replies, Reply { peer, frame })?;
            produced = true;
        }
        Ok(produced)
    }

    fn cancel_closed(&mut self) -> Result<bool> {
        let mut produced = false;
        for _ in 0..self.held.len() {
            let job = self.held.pop_front().unwrap();
            if job.peer.closed.load(Acquire) {
                deliver(
                    &self.replies,
                    Reply {
                        peer: job.peer,
                        frame: Frame::Canceled,
                    },
                )?;
                produced = true;
            } else {
                self.held.push_back(job);
            }
        }
        Ok(produced)
    }

    pub(super) fn turn(&mut self, shared: &Shared) -> Result<bool> {
        self.recycle();
        let mut produced = self.reads.pending() != 0 && self.complete()?;
        if shared.cancel_pending.load(Acquire) && shared.cancel_pending.swap(false, AcqRel) {
            produced |= self.cancel_closed()?;
        }
        let waiting = self.jobs.len() + self.held.len();
        self.stats.max_queued = self.stats.max_queued.max(waiting);
        let mut active = produced;
        for _ in 0..waiting.min(BATCH) {
            // Keep GET order when the ring or buffer pool is full. Consume
            // refusals from the same FIFO even when every buffer is blocked.
            let next = if self.reads.can_start() {
                self.held.pop_front().or_else(|| self.jobs.try_recv().ok())
            } else {
                self.jobs.try_recv().ok()
            };
            let Some(job) = next else { break };
            active = true;
            let id = job.id;
            let frame = match job.kind {
                Kind::Reject => Frame::Rejected(wire::header(id, Status::Rejected, 0)),
                Kind::Get(_) if job.peer.closed.load(Acquire) => Frame::Canceled,
                Kind::Get(_) if !self.reads.can_start() => {
                    self.held.push_back(job);
                    continue;
                }
                Kind::Get(key) => {
                    let record = key.and_then(|k| self.index.get(&k).copied());
                    if let Some(record) = record
                        && record.len != 0
                    {
                        self.reads.start(job.peer, id, record)?;
                        self.stats.file_reads += 1;
                        self.stats.max_reads = self.stats.max_reads.max(self.reads.pending());
                        continue;
                    }
                    let status = if record.is_some() {
                        Status::Hit
                    } else {
                        Status::Miss
                    };
                    Frame::Empty(wire::header(id, status, 0))
                }
            };
            deliver(
                &self.replies,
                Reply {
                    peer: job.peer,
                    frame,
                },
            )?;
            produced = true;
        }
        if produced {
            shared.write.notify();
        }
        // A short or interrupted completion may also require resubmission.
        if self.reads.pending() != 0 {
            self.reads.flush()?;
        }
        Ok(active)
    }

    pub(super) fn run(&mut self, shared: &Shared) -> Result<()> {
        let mut events = Vec::with_capacity(2);
        let mut spins = 0;
        while !shared.stopping.load(Acquire) {
            if self.turn(shared)? {
                spins = super::CHANNEL_SPINS;
            } else if spins != 0 {
                spins -= 1;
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
