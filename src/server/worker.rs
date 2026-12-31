//! One owner for the index, in-flight traversals and file ring.
mod cache;
#[cfg(feature = "ebpf")]
mod ebpf;
mod fences;
mod mapped;
mod runs;
pub(super) use mapped::IndexMode;

use super::TablePolicy;
use runs::Runs;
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

pub(super) enum Index {
    Hash(HashMap<u64, Record>),
    Lsm(Box<Runs>),
    #[cfg(feature = "ebpf")]
    Cold(Box<ebpf::Runs>),
}

impl Index {
    pub(super) fn lsm(
        cfg: &super::Config,
        policy: TablePolicy,
    ) -> Result<(std::fs::File, lsm_reader::Header, Self)> {
        if policy == TablePolicy::Cold {
            #[cfg(not(feature = "ebpf"))]
            anyhow::bail!("--table-policy cold requires a server built with --features ebpf");
            #[cfg(feature = "ebpf")]
            {
                let (file, h) = crate::lsm::open(&cfg.dir)?;
                return Ok((file, h, Self::Cold(Box::new(ebpf::Runs::new(h)))));
            }
        }
        let (file, h, mapping) = mapped::Pages::open(
            &cfg.dir,
            policy,
            cfg.lsm_index.unwrap_or(IndexMode::Locked),
            cfg.index_pages,
            !cfg.no_lsm_fences,
        )?;
        Ok((file, h, Self::Lsm(Box::new(Runs::new(h, mapping)))))
    }

    pub(super) fn engine(&self) -> &'static str {
        match self {
            Self::Hash(_) => "hash",
            Self::Lsm(_) => "rust",
            #[cfg(feature = "ebpf")]
            Self::Cold(_) => "ebpf",
        }
    }

    pub(super) fn policy(&self) -> Option<TablePolicy> {
        match self {
            Self::Hash(_) => None,
            Self::Lsm(runs) => Some(runs.pages.policy),
            #[cfg(feature = "ebpf")]
            Self::Cold(_) => Some(TablePolicy::Cold),
        }
    }

    pub(super) fn info(&self) -> serde_json::Value {
        match self {
            Self::Hash(_) => serde_json::Value::Null,
            Self::Lsm(runs) => runs.pages.info(),
            #[cfg(feature = "ebpf")]
            Self::Cold(_) => {
                serde_json::json!({"mode":"buffered","locked_bytes":0,"records":"read"})
            }
        }
    }

    fn ready(&mut self) -> Option<&mut VecDeque<(Job, Payload)>> {
        match self {
            Self::Hash(_) => None,
            Self::Lsm(runs) => Some(&mut runs.ready),
            #[cfg(feature = "ebpf")]
            Self::Cold(runs) => Some(&mut runs.ready),
        }
    }
}

pub(super) enum Token {
    Value(Arc<Peer>),
    Lookup(usize),
    Advice(mapped::Advice),
    Record { slot: usize, row: usize },
}

/// Keep the value source with the result, including while all reply
/// credits are held by writers. A first read never refaults the mapping.
pub(super) enum Payload {
    #[cfg(feature = "ebpf")]
    Read(Record),
    Mapped(Record),
    Buffered {
        bytes: Vec<u8>,
        start: usize,
    },
}

enum End {
    Empty(Status),
    Disconnected,
    Failed,
}

#[derive(Debug, Default, Serialize)]
pub(super) struct Stats {
    // Preserve the legacy payload count independently of search I/O.
    pub file_reads: u64,
    #[serde(flatten)]
    pub io: crate::transfer::Counters,
    #[cfg(feature = "ebpf")]
    #[serde(flatten)]
    bpf: ebpf::Counters,
    pub searches: u64,
    pub max_searches: usize,
    pub tables_visited: u64,
    pub index_pages: u64,
    pub mapped_pages: u64,
    pub range_skips: u64,
    #[serde(flatten)]
    cache: cache::Counts,
    pub key_reads: u64,
    pub record_reads: u64,
    pub record_reuses: u64,
    pub direct_candidates: u64,
    pub mapped_values: u64,
    pub whole_values: u64,
    pub tombstones: u64,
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
    pub reads: Reads<Token>,
    pub depth: Width,
    pub turn_size: Width,
    pub index: Index,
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
        index: Index,
        reads: Reads<Token>,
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

    fn answer(&mut self, job: Job, outcome: End) -> Result<()> {
        let frame = match outcome {
            End::Failed => {
                self.io_errors += 1;
                job.peer.close();
                Frame::Canceled
            }
            End::Disconnected => Frame::Canceled,
            End::Empty(status) => Frame::Empty(wire::header(job.id, status, 0)),
        };
        self.publish(Reply {
            peer: job.peer,
            frame,
        })
    }

    pub(super) fn finish_record(
        &mut self,
        slot: usize,
        row: usize,
        bytes: Vec<u8>,
        result: std::io::Result<()>,
    ) -> Result<()> {
        let Index::Lsm(runs) = &mut self.index else {
            anyhow::bail!("unexpected record completion")
        };
        if let Some((job, outcome)) =
            runs.resume_record(slot, row, bytes, result, &mut self.reads, &mut self.stats)?
        {
            self.answer(job, outcome)?;
        }
        Ok(())
    }

    fn complete(&mut self) -> Result<()> {
        while let Some(done) = self.reads.reap()? {
            let peer = match done.conn {
                Token::Value(peer) => peer,
                Token::Record { slot, row } => {
                    self.finish_record(slot, row, done.frame, done.result)?;
                    continue;
                }
                Token::Advice(op) => {
                    let Index::Lsm(runs) = &mut self.index else {
                        anyhow::bail!("unexpected advice completion")
                    };
                    let finished =
                        runs.advised(op, done.result, &mut self.reads, &mut self.stats)?;
                    self.stats.max_reads = self.stats.max_reads.max(self.reads.pending());
                    for (job, outcome) in finished {
                        self.answer(job, outcome)?;
                    }
                    continue;
                }
                Token::Lookup(slot) => {
                    let Index::Lsm(runs) = &mut self.index else {
                        anyhow::bail!("unexpected index completion")
                    };
                    if let Some((job, outcome)) = runs.resume(
                        slot,
                        done.frame,
                        done.result,
                        &mut self.reads,
                        &mut self.stats,
                    )? {
                        self.answer(job, outcome)?;
                    }
                    continue;
                }
            };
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

    fn value(&mut self, job: Job, record: Record) -> Result<()> {
        self.reads.start(Token::Value(job.peer), job.id, record)?;
        self.stats.file_reads += 1;
        self.stats.max_buffers = self.stats.max_buffers.max(self.reads.in_use());
        self.stats.max_reads = self.stats.max_reads.max(self.reads.pending());
        Ok(())
    }

    fn start_ready(&mut self, cancel: bool) -> Result<()> {
        // If cancellation is pending, scan past blocked payloads exactly
        // once. Otherwise stop as soon as the response pool is empty.
        let mut skipped = 0;
        while let Some(ready) = self.index.ready() {
            if skipped == ready.len() {
                break;
            }
            let (job, payload) = ready.pop_front().unwrap();
            if job.peer.closed.load(Acquire) {
                if let Payload::Buffered { bytes, .. } = payload {
                    let Index::Lsm(runs) = &mut self.index else {
                        unreachable!()
                    };
                    runs.recycle_record(bytes);
                }
                self.publish(Reply {
                    peer: job.peer,
                    frame: Frame::Canceled,
                })?;
            } else if self.reads.available() != 0 {
                let frame = match payload {
                    #[cfg(feature = "ebpf")]
                    Payload::Read(record) => {
                        self.value(job, record)?;
                        continue;
                    }
                    Payload::Buffered { bytes, start } => {
                        let Index::Lsm(runs) = &mut self.index else {
                            unreachable!()
                        };
                        let frame = self.reads.copy_value(job.id, &bytes[start..]);
                        runs.recycle_record(bytes);
                        self.stats.whole_values += 1;
                        frame
                    }
                    Payload::Mapped(record) => {
                        let Index::Lsm(runs) = &self.index else {
                            unreachable!()
                        };
                        self.stats.mapped_values += 1;
                        self.reads
                            .copy_value(job.id, runs.pages.records.value(record)?)
                    }
                };
                self.stats.max_buffers = self.stats.max_buffers.max(self.reads.in_use());
                self.publish(Reply {
                    peer: job.peer,
                    frame: Frame::Value(frame),
                })?;
            } else if cancel {
                ready.push_back((job, payload));
                skipped += 1;
            } else {
                ready.push_front((job, payload));
                self.stats.buffer_stalls += 1;
                break;
            }
        }
        Ok(())
    }

    fn can_dispatch(&self) -> bool {
        match &self.index {
            Index::Hash(_) => self.reads.can_start(self.depth.limit),
            Index::Lsm(runs) => self.reads.pending() + runs.reserved() < self.depth.limit,
            #[cfg(feature = "ebpf")]
            Index::Cold(runs) => self.reads.pending() + runs.reserved() < self.depth.limit,
        }
    }

    pub(super) fn turn(&mut self, shared: &Shared) -> Result<bool> {
        self.recycle();
        if self.reads.pending() != 0 {
            self.complete()?;
        }
        let cancel =
            shared.cancel_pending.load(Acquire) && shared.cancel_pending.swap(false, AcqRel);
        if cancel {
            self.cancel_closed()?;
        }
        self.start_ready(cancel)?;
        let waiting = self.jobs.len() + self.held.len();
        self.stats.max_queued = self.stats.max_queued.max(waiting);
        let mut active = self.notify != 0;
        let before = self.stats.file_reads + self.stats.searches;
        if waiting != 0 && (self.held.is_empty() || self.can_dispatch()) {
            self.turn_size.observe(waiting);
        }
        for _ in 0..waiting.min(self.turn_size.limit) {
            // Preserve GET order when buffers run out, but keep consuming
            // closed peers' jobs so disconnects can return their credits.
            let room = self.can_dispatch();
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
                let record = match &mut self.index {
                    Index::Hash(index) => match job.key {
                        super::Key::Eight(k) => index.get(&u64::from_be_bytes(k)).copied(),
                        super::Key::Binary(_) => None,
                    },
                    Index::Lsm(runs) => {
                        if !room {
                            self.defer(job);
                            continue;
                        }
                        if let Some((job, outcome)) =
                            runs.start(job, &mut self.reads, &mut self.stats)?
                        {
                            self.answer(job, outcome)?;
                        } else if !runs.ready.is_empty() && self.reads.available() != 0 {
                            // A mapped record can complete inside start() without a CQE.
                            self.start_ready(false)?;
                        }
                        self.stats.max_reads = self.stats.max_reads.max(self.reads.pending());
                        continue;
                    }
                    #[cfg(feature = "ebpf")]
                    Index::Cold(runs) => {
                        if !room {
                            self.defer(job);
                            continue;
                        }
                        if runs.stage(job) {
                            self.flush_search()?;
                        }
                        continue;
                    }
                };
                if let Some(record) = record
                    && record.len != 0
                {
                    if !room {
                        self.defer(job);
                        continue;
                    }
                    self.value(job, record)?;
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
        #[cfg(feature = "ebpf")]
        self.flush_search()?;
        if self.stats.file_reads + self.stats.searches != before {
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
        if let Index::Lsm(runs) = &mut self.index {
            ensure!(runs.drained(), "search slots left at shutdown");
            if let Some(cache) = &mut runs.pages.cache {
                self.stats.cache = std::mem::take(&mut cache.counts);
            }
        }
        #[cfg(feature = "ebpf")]
        if let Index::Cold(runs) = &self.index {
            ensure!(runs.drained(), "eBPF searches left at shutdown");
        }
        self.stats.io = std::mem::take(&mut self.reads.counters);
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
