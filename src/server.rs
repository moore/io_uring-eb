//! One receiver, one query worker and one or two socket writers.
//! Only the receiver allocates or retires credits. A refusal follows the same
//! path as a GET, with its own bounded credits and no lookup.
mod receive;
mod send;
mod wake;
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

use anyhow::{Result, ensure};
use clap::Args;
use crossbeam_channel::{Sender, bounded};
use serde::Serialize;

use crate::{
    admission::{self, Admission},
    fixture::Snapshot,
    net::MAX_CONNECTIONS,
    transfer::Reads,
    wire::{self, HEADER},
};
use receive::Front;
use send::Writer;
use wake::Bell;
use worker::Worker;

const BATCH: usize = 64;
// Briefly poll the cross-thread channels after useful work. The receiver
// performs a syscall per poll, so it has a smaller spin budget.
const CHANNEL_SPINS: usize = 1024;
const RECEIVE_POLLS: usize = 32;
const READ_BYTES: usize = 1024;
const MIN_REQUEST: usize = wire::REQUEST + 1;
const NAK_SLOTS: usize = READ_BYTES.div_ceil(MIN_REQUEST);
// Global refusals between admission and writer pickup. Each stream also
// has NAK_SLOTS until the last byte is written or the frame is canceled.
const NAK_WINDOW: usize = 256;

#[derive(Args, Debug)]
pub struct Config {
    pub dir: PathBuf,
    #[arg(long, default_value = "127.0.0.1:7070")]
    addr: SocketAddr,
    /// Exit once this many accepted connections have disconnected and drained.
    #[arg(long, default_value_t = 0)]
    clients: usize,
    /// Maximum simultaneous streams, including those draining a file read.
    #[arg(long, default_value_t = 4096)]
    max_connections: usize,
    #[command(flatten)]
    admission: admission::Options,
    /// Maximum queued and active requests on each connection.
    #[arg(long, default_value_t = 16)]
    per_connection: usize,
    /// Maximum simultaneous io_uring file reads.
    #[arg(long, default_value_t = 32)]
    depth: usize,
    /// Socket writers (1 or 2). Each connection stays with one writer.
    #[arg(long, default_value_t = 2)]
    writers: usize,
    /// Ready sockets per send submission (1..64). Use 1 for direct writes.
    #[arg(long, default_value_t = 8)]
    write_batch: usize,
    /// Payload buffers held from read submission through socket completion.
    #[arg(long, default_value_t = 64)]
    buffers: usize,
    /// Memory budget in bytes for the preallocated response buffers.
    #[arg(long, default_value_t = 67_108_864)]
    outbound: usize,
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
    kind: Kind,
}

enum Kind {
    Get(Option<u64>),
    Reject,
}

struct Reply {
    peer: Arc<Peer>,
    frame: Frame,
}

enum Frame {
    Value(Vec<u8>),
    Empty([u8; HEADER]),
    Rejected([u8; HEADER]),
    Canceled,
}

struct Receipt {
    conn: usize,
    nak: bool,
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
    receive: Bell,
    query: Bell,
    write: Vec<Bell>,
    stopping: AtomicBool,
    cancel_pending: AtomicBool,
    blocked_buffers: AtomicUsize,
    blocked_streams: AtomicUsize,
    picked_up: AtomicU64,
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
    let server = Server::new(cfg)?;
    println!(
        "{}",
        serde_json::json!({"listen":server.front.listener.local_addr()?})
    );
    io::stdout().flush()?;
    server.run()?;
    Ok(())
}

impl Server {
    fn new(cfg: Config) -> Result<Self> {
        let admission = Admission::new(&cfg.admission)?;
        ensure!(matches!(cfg.writers, 1 | 2), "writers must be 1 or 2");
        ensure!(
            (1..=BATCH).contains(&cfg.write_batch),
            "write-batch must be 1..{BATCH}"
        );
        ensure!(
            (1..=MAX_CONNECTIONS).contains(&cfg.max_connections),
            "max-connections must be 1..{MAX_CONNECTIONS}"
        );
        ensure!((2..=2048).contains(&cfg.buffers), "buffers must be 2..2048");
        ensure!(
            (1..=cfg.buffers).contains(&cfg.depth),
            "depth must fit the buffer pool"
        );
        ensure!(
            (1..=cfg.buffers / 2).contains(&cfg.per_connection),
            "per-connection must be 1..buffers/2"
        );
        let Snapshot { data, index } = Snapshot::open(&cfg.dir)?;
        let largest = index.values().map(|r| r.len as usize).max().unwrap_or(0);
        let size = HEADER + largest;
        ensure!(
            size <= cfg.outbound / cfg.buffers,
            "response buffers require --outbound of at least {} bytes",
            size as u64 * cfg.buffers as u64
        );
        let reads = Reads::new(data, cfg.depth, cfg.buffers, size)?;
        let gets = cfg.admission.max_outstanding;
        let (jobs, work) = bounded(gets + NAK_WINDOW);
        let (receipts, done) = bounded(gets + cfg.max_connections * NAK_SLOTS);
        let (recycle, free) = bounded(cfg.buffers);

        let mut writers = Vec::with_capacity(cfg.writers);
        let mut replies = Vec::with_capacity(cfg.writers);
        for _ in 0..cfg.writers {
            // All outstanding GETs and NAKs could belong to one writer.
            let (tx, ready) = bounded(gets + NAK_WINDOW);
            replies.push(tx);
            writers.push(Writer::new(
                cfg.buffers,
                cfg.write_batch,
                ready,
                receipts.clone(),
                recycle.clone(),
            )?);
        }
        let worker = Worker::new(index, reads, work, replies, free)?;
        let front = Front::new(cfg, admission, jobs, done)?;
        let shared = Shared {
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
            picked_up: AtomicU64::new(0),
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
        thread::scope(|scope| -> Result<()> {
            let stop = StopOnExit(shared);
            let query = thread::Builder::new()
                .name("kv-query".into())
                .spawn_scoped(scope, || {
                    let _stop = StopOnExit(shared);
                    self.worker.run(shared)
                })?;
            let mut handles = Vec::with_capacity(self.writers.len());
            for (i, writer) in self.writers.iter_mut().enumerate() {
                let name = if i == 0 { "kv-write" } else { "kv-write2" };
                handles.push(thread::Builder::new().name(name.into()).spawn_scoped(
                    scope,
                    move || {
                        let _stop = StopOnExit(shared);
                        writer.run(shared, &shared.write[i])
                    },
                )?);
            }
            let result = self.front.run(shared);
            drop(stop);
            query.join().expect("query thread panicked")?;
            for handle in handles {
                handle.join().expect("writer thread panicked")?;
            }
            result
        })?;

        self.worker.finish(self.front.cfg.buffers)?;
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
        self.front.finish(shared.picked_up.load(Acquire))?;
        let stats = Stats {
            rx: self.front.stats,
            query: self.worker.stats,
            tx,
            io_errors,
        };
        println!(
            "{}",
            serde_json::json!({
                "kind": "final", "threads": 2 + self.writers.len(),
                "writers": self.writers.iter().map(|w| &w.stats).collect::<Vec<_>>(),
                "write_batch": self.front.cfg.write_batch,
                "admission": self.front.admission, "stats": stats
            })
        );
        Ok(stats)
    }
}

#[cfg(test)]
mod live;
