//! Three owners: reception and admission, lookup and file I/O, socket output.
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
            AtomicBool, AtomicU64,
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
    /// Payload buffers held from read submission through socket completion.
    #[arg(long, default_value_t = 64)]
    buffers: usize,
    /// Memory budget in bytes for the preallocated response buffers.
    #[arg(long, default_value_t = 67_108_864)]
    outbound: usize,
}

struct Peer {
    id: usize,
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
    write: Bell,
    stopping: AtomicBool,
    cancel_pending: AtomicBool,
    buffers_stalled: AtomicBool,
    picked_up: AtomicU64,
}

// A fatal error or panic must not leave a sibling parked in epoll_wait.
struct StopOnExit<'a>(&'a Shared);

impl Drop for StopOnExit<'_> {
    fn drop(&mut self) {
        if !self.0.stopping.swap(true, AcqRel) {
            self.0.receive.notify();
            self.0.query.notify();
            self.0.write.notify();
        }
    }
}

struct Server {
    front: Front,
    worker: Worker,
    writer: Writer,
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
        let (replies, ready) = bounded(gets + NAK_WINDOW);
        let (receipts, done) = bounded(gets + cfg.max_connections * NAK_SLOTS);
        let (recycle, free) = bounded(cfg.buffers);

        let worker = Worker::new(index, reads, work, replies, free)?;
        let writer = Writer::new(cfg.buffers, ready, receipts, recycle)?;
        let front = Front::new(cfg, admission, jobs, done)?;
        let shared = Shared {
            receive: Bell::new(&front.reactor)?,
            query: Bell::new(&worker.reactor)?,
            write: Bell::new(&writer.reactor)?,
            stopping: AtomicBool::new(false),
            cancel_pending: AtomicBool::new(false),
            buffers_stalled: AtomicBool::new(false),
            picked_up: AtomicU64::new(0),
        };
        Ok(Self {
            front,
            worker,
            writer,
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
            let writer = thread::Builder::new()
                .name("kv-write".into())
                .spawn_scoped(scope, || {
                    let _stop = StopOnExit(shared);
                    self.writer.run(shared)
                })?;
            let result = self.front.run(shared);
            drop(stop);
            query.join().expect("query thread panicked")?;
            writer.join().expect("writer thread panicked")?;
            result
        })?;

        self.worker.finish(self.front.cfg.buffers)?;
        self.writer.finish()?;
        self.front.finish(shared.picked_up.load(Acquire))?;
        let stats = Stats {
            rx: self.front.stats,
            query: self.worker.stats,
            tx: self.writer.stats,
            io_errors: self.worker.io_errors + self.writer.io_errors,
        };
        println!(
            "{}",
            serde_json::json!({
                "kind": "final", "threads": 3, "admission": self.front.admission, "stats": stats
            })
        );
        Ok(stats)
    }
}

#[cfg(test)]
mod live;
