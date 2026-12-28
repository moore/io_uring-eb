//! A single reactor. Only admission can shed a GET for load or budget.
//! Queued, reading and writing GETs all count against the same limit.
use std::{
    collections::{HashMap, VecDeque},
    io::{self, Read, Write},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    os::fd::AsRawFd,
    path::PathBuf,
};

use anyhow::{Result, ensure};
use clap::Args;
use serde::Serialize;
use slab::Slab;

use crate::{
    admission::{self, Admission},
    fixture::{Record, Snapshot},
    net::{interest, wait},
    transfer::Reads,
    wire::{self, HEADER, Request, Status},
};

const MAX_CONNECTIONS: usize = 128;
const MAX_WRITE: usize = 32;
const READ_BYTES: usize = 1024;
// Even a one-byte key needs a header. Leave room to refuse every GET in
// one read, independently of the slots used by admitted work.
const MIN_REQUEST: usize = wire::REQUEST + 1;
const NAK_SLOTS: usize = READ_BYTES.div_ceil(MIN_REQUEST);

#[derive(Args, Debug)]
pub struct Config {
    pub dir: PathBuf,
    #[arg(long, default_value = "127.0.0.1:7070")]
    addr: SocketAddr,
    /// Exit once this many accepted connections have disconnected and drained.
    #[arg(long, default_value_t = 0)]
    clients: usize,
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

#[derive(Default, Debug, Serialize)]
struct Stats {
    received: u64,
    admitted: u64,
    expired_on_arrival: u64,
    rejected_full: u64,
    naks_sent: u64,
    naks_canceled: u64,
    max_pending_naks: usize,
    completed: u64,
    canceled: u64,
    file_reads: u64,
    output_calls: u64,
    grouped_calls: u64,
    io_errors: u64,
    framing_errors: u64,
    max_queued: usize,
    max_outstanding: usize,
    max_reads: usize,
}

struct Waiting {
    conn: usize,
    id: u64,
    key: Option<u64>,
}

enum Frame {
    Value(Vec<u8>),
    Empty([u8; HEADER]),
    Rejected([u8; HEADER]),
}

impl Frame {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Value(data) => data,
            Self::Empty(header) | Self::Rejected(header) => header,
        }
    }
}

struct Connection {
    stream: TcpStream,
    input: Vec<u8>,
    closed: bool,
    outstanding: usize,
    pending_naks: usize,
    ready: VecDeque<Frame>,
    // Only the front frame may have been partially sent.
    sent: usize,
    blocked: bool,
}

impl Connection {
    fn read_size(&self) -> usize {
        // Input holds at most one partial GET. Its last byte could complete
        // one request, then each extra request needs at least MIN_REQUEST.
        ((NAK_SLOTS - self.pending_naks) * MIN_REQUEST).min(READ_BYTES)
    }

    fn events(&self) -> i16 {
        let mut events = if self.blocked { libc::POLLOUT } else { 0 };
        if self.pending_naks < NAK_SLOTS {
            events |= libc::POLLIN;
        }
        events
    }
}

struct Server {
    cfg: Config,
    listener: TcpListener,
    index: HashMap<u64, Record>,
    reads: Reads,
    accepted: usize,
    conns: Slab<Connection>,
    queue: VecDeque<Waiting>,
    admission: Admission,
    stats: Stats,
}

pub fn serve(cfg: Config) -> Result<()> {
    let server = Server::new(cfg)?;
    println!(
        "{}",
        serde_json::json!({"listen":server.listener.local_addr()?})
    );
    io::stdout().flush()?;
    server.run()?;
    Ok(())
}

impl Server {
    fn new(cfg: Config) -> Result<Self> {
        let admission = Admission::new(&cfg.admission)?;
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
        let listener = TcpListener::bind(cfg.addr)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            listener,
            index,
            reads,
            admission,
            accepted: 0,
            conns: Slab::with_capacity(MAX_CONNECTIONS),
            queue: VecDeque::with_capacity(cfg.admission.max_outstanding),
            stats: Stats::default(),
            cfg,
        })
    }

    fn accepting(&self) -> bool {
        self.conns.len() < MAX_CONNECTIONS
            && (self.cfg.clients == 0 || self.accepted < self.cfg.clients)
    }

    fn accept(&mut self) -> Result<()> {
        while self.accepting() {
            let stream = match self.listener.accept() {
                Ok((stream, _)) => stream,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            };
            stream.set_nonblocking(true)?;
            stream.set_nodelay(true)?;
            self.accepted += 1;
            self.conns.insert(Connection {
                stream,
                input: Vec::with_capacity(2048),
                closed: false,
                outstanding: 0,
                pending_naks: 0,
                ready: VecDeque::with_capacity(self.cfg.per_connection + NAK_SLOTS),
                sent: 0,
                blocked: false,
            });
        }
        Ok(())
    }

    fn receive(&mut self, conn: usize) {
        // Bound per-turn parsing work even on a stream with a continuous sender.
        let mut buf = [0; READ_BYTES];
        let c = &mut self.conns[conn];
        let size = c.read_size();
        debug_assert!(size > 0);
        match c.stream.read(&mut buf[..size]) {
            Ok(0) => return self.disconnect(conn),
            Ok(n) => c.input.extend_from_slice(&buf[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                return;
            }
            Err(_) => return self.disconnect(conn),
        }
        let mut pos = 0;
        loop {
            match wire::request(&self.conns[conn].input[pos..]) {
                Ok(Some((req, n))) => {
                    self.admit(conn, req);
                    pos += n;
                }
                Ok(None) => break,
                Err(_) => {
                    self.stats.framing_errors += 1;
                    return self.disconnect(conn);
                }
            }
        }
        self.conns[conn].input.drain(..pos);
    }

    fn admit(&mut self, conn: usize, req: Request) {
        self.stats.received += 1;
        let c = &mut self.conns[conn];
        // Leave one slot for a different stream when the ceiling allows it.
        let peer_limit = self.cfg.admission.max_outstanding.saturating_sub(1).max(1);
        let room = c.outstanding < peer_limit.min(self.cfg.per_connection);
        if req.budget == 0 || !self.admission.admit(room) {
            if req.budget == 0 {
                self.stats.expired_on_arrival += 1;
            } else {
                self.stats.rejected_full += 1;
            }
            debug_assert!(c.pending_naks < NAK_SLOTS);
            c.ready
                .push_back(Frame::Rejected(wire::header(req.id, Status::Rejected, 0)));
            c.pending_naks += 1;
            self.stats.max_pending_naks = self.stats.max_pending_naks.max(c.pending_naks);
            return;
        }
        c.outstanding += 1;
        self.queue.push_back(Waiting {
            conn,
            id: req.id,
            key: req.key,
        });
        self.stats.admitted += 1;
        self.stats.max_queued = self.stats.max_queued.max(self.queue.len());
        self.stats.max_outstanding = self.stats.max_outstanding.max(self.admission.outstanding());
    }

    fn dispatch(&mut self) -> Result<()> {
        while self.reads.can_start() {
            let Some(work) = self.queue.pop_front() else {
                break;
            };
            let record = work.key.and_then(|k| self.index.get(&k).copied());
            if let Some(record) = record
                && record.len != 0
            {
                self.reads.start(work.conn, work.id, record)?;
                self.stats.file_reads += 1;
                self.stats.max_reads = self.stats.max_reads.max(self.reads.pending());
            } else {
                let status = if record.is_some() {
                    Status::Hit
                } else {
                    Status::Miss
                };
                self.conns[work.conn]
                    .ready
                    .push_back(Frame::Empty(wire::header(work.id, status, 0)));
            }
        }
        self.reads.flush()
    }

    fn complete(&mut self) -> Result<()> {
        while let Some(done) = self.reads.reap()? {
            let id = done.conn;
            if let Err(e) = done.result {
                self.stats.io_errors += 1;
                eprintln!("file read failed on connection {id}: {e}");
                self.disconnect(id);
            }
            if self.conns[id].closed {
                self.reads.recycle(done.frame);
                self.retire(id, false);
            } else {
                self.conns[id].ready.push_back(Frame::Value(done.frame));
            }
        }
        Ok(())
    }

    fn write_replies(&mut self, order: &[usize]) -> Result<()> {
        // Cached reads can finish during submission. Pick up those hits
        // before writing misses and NAKs, without waiting for slower reads.
        if self.reads.pending() != 0 {
            self.complete()?;
            // A short or interrupted read may need another submission
            // before the reactor can safely sleep in poll.
            self.reads.flush()?;
        }
        for &conn in order {
            self.write_ready(conn);
        }
        Ok(())
    }

    // One nonblocking vectored write per stream per turn. Only already-ready
    // frames are included, in the order in which they became available.
    fn write_ready(&mut self, conn: usize) {
        let c = &mut self.conns[conn];
        if c.ready.is_empty() || c.blocked {
            return;
        }
        let mut slices = [io::IoSlice::new(&[]); MAX_WRITE];
        let count = c.ready.len().min(MAX_WRITE);
        for (i, frame) in c.ready.iter().take(count).enumerate() {
            let start = if i == 0 { c.sent } else { 0 };
            slices[i] = io::IoSlice::new(&frame.bytes()[start..]);
        }
        self.stats.output_calls += 1;
        self.stats.grouped_calls += u64::from(count > 1);
        let result = loop {
            match c.stream.write_vectored(&slices[..count]) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                r => break r,
            }
        };
        match result {
            Ok(n) if n > 0 => self.written(conn, n),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => c.blocked = true,
            _ => {
                self.stats.io_errors += 1;
                self.disconnect(conn);
            }
        }
    }

    fn written(&mut self, conn: usize, mut bytes: usize) {
        while bytes != 0 {
            let c = &mut self.conns[conn];
            let left = c.ready.front().unwrap().bytes().len() - c.sent;
            if bytes < left {
                c.sent += bytes;
                return;
            }
            bytes -= left;
            c.sent = 0;
            let frame = c.ready.pop_front().unwrap();
            self.release(conn, frame, true);
        }
    }

    fn release(&mut self, conn: usize, frame: Frame, sent: bool) {
        match frame {
            Frame::Rejected(_) => {
                self.conns[conn].pending_naks -= 1;
                if sent {
                    self.stats.naks_sent += 1;
                } else {
                    self.stats.naks_canceled += 1;
                }
                return;
            }
            Frame::Value(data) => self.reads.recycle(data),
            Frame::Empty(_) => (),
        }
        self.retire(conn, sent);
    }

    fn retire(&mut self, conn: usize, sent: bool) {
        self.conns[conn].outstanding -= 1;
        self.admission.retire();
        if sent {
            self.stats.completed += 1;
        } else {
            self.stats.canceled += 1;
        }
    }

    fn disconnect(&mut self, conn: usize) {
        let c = &mut self.conns[conn];
        if c.closed {
            return;
        }
        c.closed = true;
        let _ = c.stream.shutdown(Shutdown::Both);
        let before = self.queue.len();
        self.queue.retain(|work| work.conn != conn);
        for _ in self.queue.len()..before {
            self.retire(conn, false);
        }
        while let Some(frame) = self.conns[conn].ready.pop_front() {
            self.release(conn, frame, false);
        }
        // Reads owned by the kernel retain the connection ID until reaped.
    }

    fn run(mut self) -> Result<Stats> {
        let mut fds = Vec::with_capacity(MAX_CONNECTIONS + 2);
        let mut order = Vec::with_capacity(MAX_CONNECTIONS);
        let mut first = 0;
        loop {
            fds.clear();
            order.clear();
            let listener = if self.accepting() {
                self.listener.as_raw_fd()
            } else {
                -1
            };
            fds.push(interest(listener, libc::POLLIN));
            fds.push(interest(self.reads.fd(), libc::POLLIN));
            let mut runnable = !self.queue.is_empty() && self.reads.can_start();
            for (id, c) in &self.conns {
                if c.closed {
                    continue;
                }
                runnable |= !c.blocked && !c.ready.is_empty();
                fds.push(interest(c.stream.as_raw_fd(), c.events()));
                order.push(id);
            }
            // With no runnable work, sleep until a socket or the ring is ready.
            wait(&mut fds, if runnable { 0 } else { -1 })?;
            self.complete()?;
            // Rotate first access to admission capacity across streams.
            first = (first + 1) % order.len().max(1);
            for i in (first..order.len()).chain(0..first) {
                let id = order[i];
                let fd = &fds[2 + i];
                if self.conns[id].closed {
                    continue;
                }
                if fd.revents & libc::POLLOUT != 0 {
                    self.conns[id].blocked = false;
                }
                if fd.revents & libc::POLLIN != 0 {
                    self.receive(id);
                } else if fd.revents & (libc::POLLERR | libc::POLLHUP) != 0 {
                    self.disconnect(id);
                }
            }
            if fds[0].revents != 0 {
                self.accept()?;
            }
            self.dispatch()?;
            self.write_replies(&order)?;
            self.conns.retain(|_, c| !c.closed || c.outstanding > 0);
            if self.cfg.clients != 0 && self.accepted == self.cfg.clients && self.conns.is_empty() {
                ensure!(
                    self.queue.is_empty()
                        && self.reads.pending() == 0
                        && self.reads.available() == self.cfg.buffers
                        && self.admission.outstanding() == 0
                        && self.stats.admitted == self.stats.completed + self.stats.canceled
                        && self.stats.received
                            == self.stats.admitted
                                + self.stats.rejected_full
                                + self.stats.expired_on_arrival
                        && self.stats.rejected_full + self.stats.expired_on_arrival
                            == self.stats.naks_sent + self.stats.naks_canceled,
                    "resource leak at shutdown"
                );
                println!(
                    "{}",
                    serde_json::json!({
                        "kind": "final", "admission": self.admission, "stats": self.stats
                    })
                );
                return Ok(self.stats);
            }
        }
    }
}

#[cfg(test)]
mod live;
