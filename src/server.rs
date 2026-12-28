//! A single reactor. Only admission can shed a GET for load or budget.
//! Queued, reading and writing GETs all count against the same limit.
use std::{
    collections::{HashMap, VecDeque},
    io::{self, Read, Write},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
};

use anyhow::{Result, ensure};
use clap::Args;
use serde::Serialize;
use slab::Slab;

use crate::{
    admission::{self, Admission},
    fixture::{Record, Snapshot},
    net::{Interest, MAX_CONNECTIONS, Reactor},
    transfer::Reads,
    wire::{self, HEADER, Request, Status},
};

const LISTENER: usize = usize::MAX;
const COMPLETIONS: usize = usize::MAX - 1;
const ACCEPT_BURST: usize = 64;
// Alternate small groups of ready sockets with dispatch and retirement.
// A large set of arrivals can otherwise consume every credit before any
// completed reply gets a turn to return one.
const EVENT_BURST: usize = 4;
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

#[derive(Default, Debug, Serialize)]
struct Stats {
    received: u64,
    admitted: u64,
    expired_on_arrival: u64,
    rejected_full: u64,
    rejected_blocked: u64,
    naks_sent: u64,
    naks_before_dispatch: u64,
    naks_canceled: u64,
    max_pending_naks: usize,
    max_connections: usize,
    fd_limit_pauses: u64,
    completed: u64,
    canceled: u64,
    file_reads: u64,
    output_calls: u64,
    grouped_calls: u64,
    blocked_writes: u64,
    max_blocked_streams: usize,
    max_blocked_buffers: usize,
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
    scheduled: bool,
    registered: Option<Interest>,
}

impl Connection {
    fn read_size(&self) -> usize {
        // Input holds at most one partial GET. Its last byte could complete
        // one request, then each extra request needs at least MIN_REQUEST.
        ((NAK_SLOTS - self.pending_naks) * MIN_REQUEST).min(READ_BYTES)
    }

    // Only needed on write-block transitions. Headers use no file buffer.
    fn held_buffers(&self) -> usize {
        self.ready
            .iter()
            .filter(|frame| matches!(frame, Frame::Value(_)))
            .count()
    }

    fn events(&self) -> Interest {
        let mut flags = Interest::empty();
        if self.blocked {
            flags |= Interest::OUT;
        }
        if self.pending_naks < NAK_SLOTS {
            flags |= Interest::IN;
        }
        flags
    }
}

struct Server {
    cfg: Config,
    listener: TcpListener,
    listening: bool,
    waiting_for_fd: bool,
    reactor: Reactor,
    writers: VecDeque<usize>,
    blocked_streams: usize,
    blocked_buffers: usize,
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
        let listener = TcpListener::bind(cfg.addr)?;
        listener.set_nonblocking(true)?;
        let reactor = Reactor::new()?;
        reactor.add(&listener, LISTENER)?;
        reactor.add(reads.fd(), COMPLETIONS)?;
        Ok(Self {
            listener,
            listening: true,
            waiting_for_fd: false,
            reactor,
            writers: VecDeque::new(),
            blocked_streams: 0,
            blocked_buffers: 0,
            index,
            reads,
            admission,
            accepted: 0,
            conns: Slab::new(),
            queue: VecDeque::with_capacity(cfg.admission.max_outstanding),
            stats: Stats::default(),
            cfg,
        })
    }

    fn accepting(&self) -> bool {
        !self.waiting_for_fd
            && self.conns.len() < self.cfg.max_connections
            && (self.cfg.clients == 0 || self.accepted < self.cfg.clients)
    }

    fn accept(&mut self) -> Result<()> {
        for _ in 0..ACCEPT_BURST {
            if !self.accepting() {
                break;
            }
            let stream = match self.listener.accept() {
                Ok((stream, _)) => stream,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted
                    ) =>
                {
                    continue;
                }
                // A user's descriptor limit can be lower than --max-connections.
                // Pause the listener until an accepted socket actually closes.
                Err(e) if e.raw_os_error() == Some(libc::EMFILE) && !self.conns.is_empty() => {
                    self.waiting_for_fd = true;
                    self.stats.fd_limit_pauses += 1;
                    break;
                }
                Err(e) => return Err(e.into()),
            };
            stream.set_nonblocking(true)?;
            stream.set_nodelay(true)?;
            let entry = self.conns.vacant_entry();
            self.reactor.add(&stream, entry.key())?;
            entry.insert(Connection {
                stream,
                input: Vec::new(),
                closed: false,
                outstanding: 0,
                pending_naks: 0,
                ready: VecDeque::new(),
                sent: 0,
                blocked: false,
                scheduled: false,
                registered: Some(Interest::IN),
            });
            self.accepted += 1;
            self.stats.max_connections = self.stats.max_connections.max(self.conns.len());
        }
        Ok(())
    }

    fn read_ready(&mut self, conn: usize) {
        self.receive(conn);
        let c = &self.conns[conn];
        if c.pending_naks > 0 && !c.blocked {
            // Send this read's refusals together, before reading another
            // stream or submitting file work. Resume any partial frame first.
            let before = self.stats.naks_sent;
            self.write_ready(conn);
            self.stats.naks_before_dispatch += self.stats.naks_sent - before;
        }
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
        // Dispatch requires a free file buffer even to start the next
        // lookup. If every buffer is stuck behind TCP backpressure, a
        // larger admission window cannot make that FIFO move.
        let blocked = c.blocked || self.blocked_buffers == self.cfg.buffers;
        let room = !blocked && c.outstanding < peer_limit.min(self.cfg.per_connection);
        if req.budget == 0 || !self.admission.admit(room) {
            if req.budget == 0 {
                self.stats.expired_on_arrival += 1;
            } else {
                self.stats.rejected_full += 1;
                self.stats.rejected_blocked += u64::from(blocked);
            }
            debug_assert!(c.pending_naks < NAK_SLOTS);
            c.pending_naks += 1;
            self.stats.max_pending_naks = self.stats.max_pending_naks.max(c.pending_naks);
            self.reply(
                conn,
                Frame::Rejected(wire::header(req.id, Status::Rejected, 0)),
            );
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
                self.reply(work.conn, Frame::Empty(wire::header(work.id, status, 0)));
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
                if self.conns[id].outstanding == 0 {
                    self.schedule(id);
                }
            } else {
                self.reply(id, Frame::Value(done.frame));
            }
        }
        Ok(())
    }

    // Keep at most one entry per stream for the normal write pass and
    // interest updates. Closed slots use the same list.
    fn schedule(&mut self, id: usize) {
        if !self.conns[id].scheduled {
            self.conns[id].scheduled = true;
            self.writers.push_back(id);
        }
    }

    fn reply(&mut self, id: usize, frame: Frame) {
        if self.conns[id].blocked && matches!(frame, Frame::Value(_)) {
            self.hold_buffers(1);
        }
        self.conns[id].ready.push_back(frame);
        self.schedule(id);
    }

    fn write_replies(&mut self) -> Result<()> {
        // Cached reads can finish during submission. Pick up those hits
        // before writing misses and NAKs, without waiting for slower reads.
        if self.reads.pending() != 0 {
            self.complete()?;
            // A short or interrupted read may need another submission
            // before the reactor can safely wait for more events.
            self.reads.flush()?;
        }
        // Process only the snapshot at entry. A partial write can be
        // retried next turn without starving the other ready streams.
        for _ in 0..self.writers.len() {
            let id = self.writers.pop_front().unwrap();
            self.write_ready(id);
            let c = &mut self.conns[id];
            c.scheduled = false;
            if c.closed {
                if c.registered.take().is_some() {
                    self.reactor.remove(&c.stream)?;
                }
                // The ID remains reserved until the last read completes.
                if c.outstanding == 0 {
                    self.conns.remove(id);
                    self.waiting_for_fd = false;
                }
                continue;
            }
            let flags = c.events();
            if c.registered != Some(flags) {
                self.reactor.change(&c.stream, id, flags)?;
                c.registered = Some(flags);
            }
            if !c.ready.is_empty() && !c.blocked {
                self.schedule(id);
            }
        }
        Ok(())
    }

    fn hold_buffers(&mut self, count: usize) {
        self.blocked_buffers += count;
        debug_assert!(self.blocked_buffers <= self.cfg.buffers);
        self.stats.max_blocked_buffers = self.stats.max_blocked_buffers.max(self.blocked_buffers);
    }

    fn block_writer(&mut self, id: usize) {
        debug_assert!(!self.conns[id].blocked);
        self.conns[id].blocked = true;
        self.blocked_streams += 1;
        self.hold_buffers(self.conns[id].held_buffers());
        self.stats.blocked_writes += 1;
        self.stats.max_blocked_streams = self.stats.max_blocked_streams.max(self.blocked_streams);
    }

    fn unblock_writer(&mut self, id: usize) {
        debug_assert!(self.conns[id].blocked);
        self.conns[id].blocked = false;
        self.blocked_streams -= 1;
        self.blocked_buffers -= self.conns[id].held_buffers();
    }

    // One vectored write per call, in order of readiness. A stream can
    // get an early write for NAKs and a second write after dispatch.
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
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => self.block_writer(conn),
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
        if c.blocked {
            self.unblock_writer(conn);
        }
        let before = self.queue.len();
        self.queue.retain(|work| work.conn != conn);
        for _ in self.queue.len()..before {
            self.retire(conn, false);
        }
        while let Some(frame) = self.conns[conn].ready.pop_front() {
            self.release(conn, frame, false);
        }
        self.schedule(conn);
    }

    fn run(self) -> Result<Stats> {
        tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()?
            .block_on(self.serve_async())
    }

    async fn serve_async(mut self) -> Result<Stats> {
        let mut batch = self.reactor.subscribe(EVENT_BURST)?;
        let mut first = 0;
        loop {
            let runnable =
                !self.writers.is_empty() || (!self.queue.is_empty() && self.reads.can_start());
            let events = batch.next(runnable).await?;
            self.complete()?;
            // Reorder only the ready batch. Slab slots cannot be reused
            // until every event from this batch has been consumed.
            first = (first + 1) % events.len().max(1);
            for event in events[first..].iter().chain(&events[..first]) {
                let id = event.data.u64() as usize;
                let flags = event.flags;
                match id {
                    LISTENER => self.accept()?,
                    COMPLETIONS => (),
                    _ if self.conns[id].closed => (),
                    _ => {
                        if flags.contains(Interest::OUT) {
                            self.unblock_writer(id);
                            self.schedule(id);
                        }
                        if flags.contains(Interest::IN) {
                            self.read_ready(id);
                        } else if flags.intersects(Interest::ERR | Interest::HUP) {
                            self.disconnect(id);
                        }
                    }
                }
            }
            self.dispatch()?;
            self.write_replies()?;
            if self.listening != self.accepting() {
                self.listening = self.accepting();
                if self.listening {
                    self.reactor.add(&self.listener, LISTENER)?;
                } else {
                    self.reactor.remove(&self.listener)?;
                }
            }
            if self.cfg.clients != 0 && self.accepted == self.cfg.clients && self.conns.is_empty() {
                ensure!(
                    self.queue.is_empty()
                        && self.blocked_streams == 0
                        && self.blocked_buffers == 0
                        && self.writers.is_empty()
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
