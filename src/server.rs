//! One receiver, independent query workers and one fixed writer per socket.
//! Only admitted GETs occupy queue slots. Each stays live until a writer
//! reports completion or cancellation to the receiver.
mod idle;
mod placement;
mod receive;
mod routing;
mod send;
mod tuning;
mod wake;
mod width;
mod worker;

use std::{
    io::{self, Write},
    net::{Shutdown, SocketAddr, TcpStream},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{
            AtomicBool, AtomicU64, AtomicUsize,
            Ordering::{AcqRel, Acquire},
        },
    },
    thread,
};

use anyhow::{Context, Result, ensure};
use clap::Args;
use crossbeam_channel::{Sender, bounded};
use serde::Serialize;

use crate::{
    admission::{self, Admission},
    fixture::Snapshot,
    net::MAX_CONNECTIONS,
    transfer::Reads,
    wire::HEADER,
};
use receive::Front;
use send::Writer;
use wake::Bell;
use worker::{Index, Worker};

const BATCH: usize = 64;
const READ_CAPACITY: usize = 4096;

/// Chosen when opening one logical table, including every run in the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
enum TablePolicy {
    /// Lock the entire snapshot before serving, then read directly through mmap.
    Mlock,
    /// Lock indexes and build a page directory by default. Read new records through io_uring and use mmap on repeats.
    Warm,
    /// Run the lookup in the io_uring eBPF program (requires the ebpf feature).
    Cold,
}

#[derive(Args, Debug)]
pub struct Config {
    /// Hash fixture directory or immutable LSM file.
    #[arg(value_name = "SNAPSHOT")]
    pub dir: PathBuf,
    /// Required for an LSM file. Applies to all runs. Omit for a hash fixture.
    #[arg(long, value_enum)]
    table_policy: Option<TablePolicy>,
    /// Warm tables only. Defaults to locked. Use buffered to avoid locking index pages.
    #[arg(long, value_enum)]
    lsm_index: Option<worker::IndexMode>,
    /// Warm advisory index only. Eligibility limit in 4 KiB pages.
    #[arg(long)]
    index_pages: Option<std::num::NonZeroUsize>,
    /// Warm tables only. Keep full boundary keys to select at most one index page per run (default).
    #[arg(long)]
    lsm_fences: bool,
    /// Warm tables only. Skip the page directory and search each run's index directly.
    #[arg(long, conflicts_with = "lsm_fences")]
    no_lsm_fences: bool,
    #[arg(long, default_value = "127.0.0.1:7070")]
    addr: SocketAddr,
    /// Exit once this many accepted connections have disconnected and drained.
    #[arg(long, default_value_t = 0)]
    clients: usize,
    /// Maximum simultaneous streams, including those draining a file read.
    #[arg(long, default_value_t = 4096)]
    max_connections: usize,
    #[command(flatten)]
    placement: placement::CpuOptions,
    #[command(flatten)]
    admission: admission::Options,
    #[cfg_attr(any(test, feature = "tuning-lab"), command(flatten))]
    #[cfg_attr(not(any(test, feature = "tuning-lab")), arg(skip))]
    fixed: Box<tuning::Fixed>,
    /// Memory budget in bytes for the pooled full response frames.
    #[arg(long, default_value_t = 67_108_864)]
    outbound: usize,
}

impl Config {
    fn has_index_options(&self) -> bool {
        self.lsm_index.is_some()
            || self.index_pages.is_some()
            || self.lsm_fences
            || self.no_lsm_fences
    }
}

struct Peer {
    id: usize,
    writer: usize,
    stream: TcpStream,
    closed: AtomicBool,
    blocked: AtomicBool,
}

impl Peer {
    fn close(&self) {
        if !self.closed.swap(true, AcqRel) {
            // Wake the other owner even if it is parked on a blocked socket.
            let _ = self.stream.shutdown(Shutdown::Both);
        }
    }
}

struct Job {
    peer: Arc<Peer>,
    id: u64,
    key: Key,
}

enum Key {
    Eight([u8; 8]),
    Binary(Box<[u8]>),
}

impl Key {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Eight(k) => k,
            Self::Binary(k) => k,
        }
    }
}

struct Reply {
    peer: Arc<Peer>,
    frame: Frame,
}

enum Frame {
    // Return each payload to the pool that issued it, even on cancellation.
    Value(Vec<u8>, usize),
    Empty([u8; HEADER]),
    Canceled,
}

struct Receipt {
    conn: usize,
    sent: bool,
}

// The bounded channels can hold every credit of their kind. A full channel
// would be an accounting error. Never wait for space in a cycle of queues.
fn deliver<T>(tx: &Sender<T>, item: T) -> Result<()> {
    ensure!(
        tx.try_send(item).is_ok(),
        "credit invariant failed for {}",
        std::any::type_name::<T>()
    );
    Ok(())
}

// One producer for the completion estimate. No shared per-GET read-modify-write.
#[repr(align(64))]
struct QuerySignal {
    bell: Bell,
    published: AtomicU64,
    cancel_pending: AtomicBool,
    blocked_buffers: AtomicUsize,
    buffers: usize,
}

struct Shared {
    useful: AtomicUsize,
    receive: Bell,
    queries: Vec<QuerySignal>,
    write: Vec<Bell>,
    stopping: AtomicBool,
    blocked_buffers: AtomicUsize,
    blocked_streams: AtomicUsize,
}

// A fatal error or panic must not leave a sibling parked in epoll_wait.
struct StopOnExit<'a>(&'a Shared);

impl Drop for StopOnExit<'_> {
    fn drop(&mut self) {
        if !self.0.stopping.swap(true, AcqRel) {
            self.0.receive.notify();
            for q in &self.0.queries {
                q.bell.notify();
            }
            for bell in &self.0.write {
                bell.notify();
            }
        }
    }
}

struct Server {
    front: Front,
    workers: Vec<Worker>,
    index_info: serde_json::Value,
    writers: Vec<Writer>,
    shared: Shared,
}

#[derive(Debug, Serialize)]
struct Stats {
    #[serde(flatten)]
    rx: receive::Stats,
    #[serde(flatten)]
    query: worker::Stats,
    #[serde(flatten)]
    tx: send::Stats,
    io_errors: u64,
}

pub fn serve(cfg: Config) -> Result<()> {
    Server::new(cfg)?.run()?;
    Ok(())
}

// Drop the sender before entering a service loop. A failed pin closes
// its sender without reporting ready, and join propagates the error.
fn started(ready: Sender<()>, cpu: Option<usize>) -> Result<()> {
    if let Some(cpu) = cpu {
        placement::pin(cpu)?;
    }
    ready.send(())?;
    Ok(())
}

impl Server {
    fn new(cfg: Config) -> Result<Self> {
        cfg.placement.prepare()?;
        let (data, index, largest, tables) = if cfg.dir.is_file() {
            let policy = cfg
                .table_policy
                .context("an LSM file requires --table-policy mlock, warm or cold")?;
            ensure!(
                policy == TablePolicy::Warm || !cfg.has_index_options(),
                "--lsm-index, --lsm-fences, --no-lsm-fences and --index-pages require --table-policy warm"
            );
            let (file, h, index) = Index::lsm(&cfg, policy)?;
            (file, index, h.max_value as usize, h.tables)
        } else {
            ensure!(
                cfg.table_policy.is_none() && !cfg.has_index_options(),
                "--table-policy and index options require an LSM file"
            );
            let Snapshot { data, index } = Snapshot::open(&cfg.dir)?;
            let largest = index.values().map(|r| r.len as usize).max().unwrap_or(0);
            (data, Index::Hash(Arc::new(index)), largest, 0)
        };
        let size = HEADER + largest;
        let mut plan =
            tuning::Plan::for_snapshot(&cfg, size, tuning::Calibration::measure(size), tables)?;
        let gets = plan.channel_capacity;
        let admission = Admission::new(&cfg.admission, plan.initial_limit, gets)?;
        #[cfg(any(test, feature = "tuning-lab"))]
        let admission = admission.fixed(cfg.fixed.fixed_limit.is_some());
        let index_info = index.info();
        let indexes = index.split(&data, plan.queries)?;
        let (file_rings, sockets) = plan.rings(&cfg.fixed)?;
        let (receipts, done) = bounded(gets);
        // A single socket can have replies from every query worker. Reserve
        // the whole admission window at each destination, not per edge.
        let mut ready = Vec::new();
        let mut replies = Vec::new();
        for _ in &sockets {
            let (tx, rx) = bounded(gets);
            replies.push(tx);
            ready.push(rx);
        }
        let mut jobs = Vec::new();
        let mut recycle = Vec::new();
        let mut workers = Vec::new();
        for (id, (index, ring)) in indexes.into_iter().zip(file_rings).enumerate() {
            let resources = plan.resources(id);
            let reads = Reads::new(
                data.try_clone()?,
                ring,
                resources.ring_depth,
                resources.buffers,
                resources.preallocate,
                size,
            )?;
            let (submit, work) = bounded(gets);
            jobs.push(submit);
            let (tx, free) = bounded(resources.buffers);
            recycle.push(tx);
            let channels = worker::Channels {
                jobs: work,
                replies: replies.clone(),
                free,
            };
            workers.push(Worker::new(index, reads, channels, resources, &cfg, &plan)?);
        }
        let mut writers = Vec::new();
        for (ring, rx) in sockets.into_iter().zip(ready) {
            writers.push(Writer::new(
                &plan,
                ring,
                rx,
                receipts.clone(),
                recycle.clone(),
            )?);
        }
        let front = Front::new(cfg, plan, admission, jobs, done)?;
        let shared = Shared {
            useful: AtomicUsize::new(front.admission.limit()),
            receive: Bell::new(&front.reactor)?,
            queries: workers
                .iter()
                .map(|w| {
                    Ok(QuerySignal {
                        bell: Bell::new(&w.reactor)?,
                        published: AtomicU64::new(0),
                        cancel_pending: AtomicBool::new(false),
                        blocked_buffers: AtomicUsize::new(0),
                        buffers: w.resources.buffers,
                    })
                })
                .collect::<Result<_>>()?,
            write: writers
                .iter()
                .map(|w| Bell::new(&w.reactor))
                .collect::<Result<_, _>>()?,
            stopping: AtomicBool::new(false),
            blocked_buffers: AtomicUsize::new(0),
            blocked_streams: AtomicUsize::new(0),
        };
        Ok(Self {
            front,
            workers,
            index_info,
            writers,
            shared,
        })
    }

    fn run(mut self) -> Result<Stats> {
        let shared = &self.shared;
        let index_info = self.index_info;
        let lookup = self.workers[0].index.engine();
        let policy = self.workers[0].index.policy();
        thread::scope(|scope| -> Result<()> {
            let stop = StopOnExit(shared);
            let count = self.writers.len() + self.workers.len();
            let (ready, reports) = bounded(count);
            let map = self.front.plan.cpu_map.as_ref();
            let mut handles = Vec::with_capacity(count);
            for (i, worker) in self.workers.iter_mut().enumerate() {
                let cpu = map.and_then(|m| m.queries.get(i).copied());
                let query_ready = ready.clone();
                let name = if i == 0 {
                    "kv-query".to_owned()
                } else {
                    format!("kv-query{}", i + 1)
                };
                handles.push(
                    thread::Builder::new()
                        .name(name)
                        .spawn_scoped(scope, move || {
                            let _stop = StopOnExit(shared);
                            if let Some(cpu) = cpu {
                                placement::pin(cpu).context("pin query worker")?;
                            }
                            #[cfg(feature = "ebpf")]
                            worker.attach().context("attach eBPF LSM reader")?;
                            query_ready.send(())?;
                            drop(query_ready);
                            worker.run(shared)
                        })?,
                );
            }
            for (i, writer) in self.writers.iter_mut().enumerate() {
                let name = if i == 0 {
                    "kv-write".to_owned()
                } else {
                    format!("kv-write{}", i + 1)
                };
                let writer_cpu = map.and_then(|m| m.writers.get(i).copied());
                let writer_ready = ready.clone();
                handles.push(
                    thread::Builder::new()
                        .name(name)
                        .spawn_scoped(scope, move || {
                            let _stop = StopOnExit(shared);
                            started(writer_ready, writer_cpu)
                                .with_context(|| format!("start writer {}", i + 1))?;
                            writer.run(shared, &shared.write[i])
                        })?,
                );
            }
            drop(ready);
            // Spawn all siblings before narrowing the receiver's inherited
            // mask. Publish readiness only after every role has confirmed.
            if let Some(cpu) = map.and_then(|m| m.receiver) {
                placement::pin(cpu).context("start receiver")?;
            }
            let result = if reports.iter().count() == count {
                let hello = serde_json::json!({
                    "listen": self.front.listener.local_addr()?,
                    "lookup": lookup,
                    "table_policy": policy,
                    "index": index_info,
                    "fixed_file": true,
                    "tuning": self.front.plan
                });
                writeln!(io::stdout(), "{hello}")?;
                io::stdout().flush()?;
                self.front.run(shared)
            } else {
                Err(anyhow::anyhow!("service thread failed to start"))
            };
            drop(stop);
            for handle in handles {
                handle.join().expect("service thread panicked")?;
            }
            result
        })?;

        let mut io_errors = 0;
        let mut queries = Vec::new();
        let mut query = worker::Stats::default();
        for (i, worker) in self.workers.iter_mut().enumerate() {
            worker.finish(worker.resources.buffers)?;
            let admitted = self.front.route.admitted[i];
            ensure!(
                worker.stats.published == admitted
                    && shared.queries[i].blocked_buffers.load(Acquire) == 0,
                "unreconciled credits for query worker {i}"
            );
            io_errors += worker.io_errors;
            queries.push(serde_json::json!({
                "resources":worker.resources, "admitted":admitted, "query":worker.stats,
                "read_depth":worker.depth, "query_idle":worker.idle,
                "query_turn":worker.turn_size, "index":worker.index.info(),
            }));
            query.merge(&worker.stats);
        }
        let mut tx = send::Stats::default();
        for writer in &self.writers {
            writer.finish()?;
            tx.merge(&writer.stats);
            io_errors += writer.io_errors;
        }
        ensure!(
            shared.blocked_buffers.load(Acquire) == 0 && shared.blocked_streams.load(Acquire) == 0,
            "blocked socket credits left at shutdown"
        );
        self.front.finish()?;
        ensure!(
            tx.sent_frames == self.front.stats.completed
                && tx.canceled_frames == self.front.stats.canceled
                && query.published == self.front.stats.admitted,
            "unreconciled reply totals"
        );
        let stats = Stats {
            rx: self.front.stats,
            query,
            tx,
            io_errors,
        };
        println!(
            "{}",
            serde_json::json!({
                "calibration": self.front.plan.calibration,
                "read_depth": self.workers[0].depth,
                "receiver_idle": self.front.idle,
                "event_turn": self.front.event_turn,
                "accept_turn": self.front.accept_turn,
                "receipt_turn": self.front.receipt_turn,
                "query_turn": self.workers[0].turn_size,
                "collect_turns": self.writers.iter().map(|w| &w.collect_turn).collect::<Vec<_>>(),
                "output_turns": self.writers.iter().map(|w| &w.output_turn).collect::<Vec<_>>(),
                "read_bytes": self.front.read_bytes,
                "query_idle": self.workers[0].idle,
                "writer_idle": self.writers.iter().map(|w| &w.idle).collect::<Vec<_>>(),
                "kind": "final", "threads": 1 + self.workers.len() + self.writers.len(), "queries": queries,
                "writers": self.writers.iter().map(|w| &w.stats).collect::<Vec<_>>(),
                "write_batch": self.front.plan.write_batch,
                "send_widths": self.writers.iter().map(|w| &w.sockets).collect::<Vec<_>>(),
                "admission": self.front.admission, "stats": stats
            })
        );
        Ok(stats)
    }
}

#[cfg(test)]
mod live;
