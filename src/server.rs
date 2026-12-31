//! One receiver, one query worker and a calibrated set of socket writers.
//! Only admitted GETs occupy queue slots. Each stays live until a writer
//! reports completion or cancellation to the receiver.
mod idle;
mod placement;
mod receive;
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
            AtomicBool, AtomicUsize,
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
    /// Pin threads to Linux CPU IDs in order. List 1-8 writers, or prefix
    /// the map with auto: to let calibration use a prefix of the writer list.
    #[arg(long, value_name = "RX,QUERY,WRITER[,...]")]
    cpu_map: Option<placement::CpuMap>,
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
    Value(Vec<u8>),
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

struct Shared {
    useful: AtomicUsize,
    receive: Bell,
    query: Bell,
    write: Vec<Bell>,
    stopping: AtomicBool,
    cancel_pending: AtomicBool,
    blocked_buffers: AtomicUsize,
    blocked_streams: AtomicUsize,
}

// A fatal error or panic must not leave a sibling parked in epoll_wait.
struct StopOnExit<'a>(&'a Shared);

impl Drop for StopOnExit<'_> {
    fn drop(&mut self) {
        if !self.0.stopping.swap(true, AcqRel) {
            self.0.receive.notify();
            self.0.query.notify();
            for bell in &self.0.write {
                bell.notify();
            }
        }
    }
}

struct Server {
    front: Front,
    worker: Worker,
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
        if let Some(map) = &cfg.cpu_map {
            map.prepare()?;
        }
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
            (data, Index::Hash(index), largest, 0)
        };
        let size = HEADER + largest;
        let mut plan =
            tuning::Plan::for_snapshot(&cfg, size, tuning::Calibration::measure(size), tables)?;
        let gets = plan.channel_capacity;
        let admission = Admission::new(&cfg.admission, plan.initial_limit, gets)?;
        #[cfg(any(test, feature = "tuning-lab"))]
        let admission = admission.fixed(cfg.fixed.fixed_limit.is_some());
        let (file_ring, sockets) = plan.rings(&cfg.fixed)?;
        let reads = Reads::new(
            data,
            file_ring,
            plan.ring_depth,
            plan.buffers,
            plan.preallocate,
            size,
        )?;
        let (jobs, work) = bounded(gets);
        let (receipts, done) = bounded(gets);
        let (recycle, free) = bounded(plan.buffers);

        let mut writers = Vec::with_capacity(plan.writers);
        let mut replies = Vec::with_capacity(plan.writers);
        for ring in sockets {
            // All outstanding GETs could belong to one writer.
            let (tx, ready) = bounded(gets);
            replies.push(tx);
            writers.push(Writer::new(
                &plan,
                ring,
                ready,
                receipts.clone(),
                recycle.clone(),
            )?);
        }

        let worker = Worker::new(index, reads, work, replies, free, &cfg, &plan)?;
        let front = Front::new(cfg, plan, admission, jobs, done)?;
        let shared = Shared {
            useful: AtomicUsize::new(front.admission.limit()),
            receive: Bell::new(&front.reactor)?,
            query: Bell::new(&worker.reactor)?,
            write: writers
                .iter()
                .map(|w| Bell::new(&w.reactor))
                .collect::<Result<_, _>>()?,
            stopping: AtomicBool::new(false),
            cancel_pending: AtomicBool::new(false),
            blocked_buffers: AtomicUsize::new(0),
            blocked_streams: AtomicUsize::new(0),
        };
        Ok(Self {
            front,
            worker,
            writers,
            shared,
        })
    }

    fn run(mut self) -> Result<Stats> {
        let shared = &self.shared;
        let index_info = self.worker.index.info();
        let lookup = self.worker.index.engine();
        let policy = self.worker.index.policy();
        thread::scope(|scope| -> Result<()> {
            let stop = StopOnExit(shared);
            let count = self.writers.len() + 1;
            let (ready, reports) = bounded(count);
            let map = self.front.plan.cpu_map.as_ref();
            let query_cpu = map.map(|m| m.query);
            let query_ready = ready.clone();
            let worker = &mut self.worker;
            let query = thread::Builder::new()
                .name("kv-query".into())
                .spawn_scoped(scope, move || {
                    let _stop = StopOnExit(shared);
                    if let Some(cpu) = query_cpu {
                        placement::pin(cpu).context("pin query worker")?;
                    }
                    #[cfg(feature = "ebpf")]
                    worker.attach().context("attach eBPF LSM reader")?;
                    query_ready.send(())?;
                    drop(query_ready);
                    worker.run(shared)
                })?;
            let mut handles = Vec::with_capacity(self.writers.len());
            for (i, writer) in self.writers.iter_mut().enumerate() {
                let name = if i == 0 {
                    "kv-write".to_owned()
                } else {
                    format!("kv-write{}", i + 1)
                };
                let writer_cpu = map.map(|m| m.writers[i]);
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
            if let Some(map) = map {
                placement::pin(map.receiver).context("start receiver")?;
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
            query.join().expect("query thread panicked")?;
            for handle in handles {
                handle.join().expect("writer thread panicked")?;
            }
            result
        })?;

        self.worker.finish(self.front.plan.buffers)?;
        let mut tx = send::Stats::default();
        let mut io_errors = self.worker.io_errors;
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
        let stats = Stats {
            rx: self.front.stats,
            query: self.worker.stats,
            tx,
            io_errors,
        };
        println!(
            "{}",
            serde_json::json!({
                "calibration": self.front.plan.calibration,
                "read_depth": self.worker.depth,
                "receiver_idle": self.front.idle,
                "event_turn": self.front.event_turn,
                "accept_turn": self.front.accept_turn,
                "receipt_turn": self.front.receipt_turn,
                "query_turn": self.worker.turn_size,
                "collect_turns": self.writers.iter().map(|w| &w.collect_turn).collect::<Vec<_>>(),
                "output_turns": self.writers.iter().map(|w| &w.output_turn).collect::<Vec<_>>(),
                "read_bytes": self.front.read_bytes,
                "query_idle": self.worker.idle,
                "writer_idle": self.writers.iter().map(|w| &w.idle).collect::<Vec<_>>(),
                "kind": "final", "threads": 2 + self.writers.len(),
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
