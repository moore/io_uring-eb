//! The main thread owns the connection table, input framing and admission.
use std::{
    io::{self, Read},
    net::TcpListener,
    sync::{
        Arc,
        atomic::Ordering::{Acquire, Release},
    },
};

use anyhow::{Result, ensure};
use crossbeam_channel::{Receiver, Sender};
use rustix::event::Timespec;
use serde::Serialize;
use slab::Slab;

use super::{
    BATCH, Config, Job, Kind, MIN_REQUEST, NAK_SLOTS, NAK_WINDOW, Peer, READ_BYTES, Receipt,
    Shared, deliver,
};
use crate::{
    admission::Admission,
    net::{Interest, Reactor},
    wire::{self, Request},
};

const LISTENER: usize = usize::MAX;
const ACCEPT_BURST: usize = 64;
pub(super) const EVENT_BURST: usize = 4;

#[derive(Debug, Default, Serialize)]
pub(super) struct Stats {
    pub received: u64,
    pub admitted: u64,
    pub expired_on_arrival: u64,
    pub rejected_full: u64,
    pub rejected_blocked: u64,
    pub naks_sent: u64,
    pub naks_canceled: u64,
    pub max_pending_naks: usize,
    pub max_naks_to_writer: usize,
    pub nak_window_stalls: u64,
    pub max_connections: usize,
    pub fd_limit_pauses: u64,
    pub completed: u64,
    pub canceled: u64,
    pub framing_errors: u64,
    pub max_outstanding: usize,
}

pub(super) struct Connection {
    pub peer: Arc<Peer>,
    pub input: Vec<u8>,
    disconnected: bool,
    pub outstanding: usize,
    pub pending_naks: usize,
}

impl Connection {
    pub(super) fn read_size(&self) -> usize {
        // The first byte may finish an earlier GET. Every subsequent GET
        // needs at least MIN_REQUEST bytes, even with a one-byte key.
        ((NAK_SLOTS - self.pending_naks) * MIN_REQUEST).min(READ_BYTES)
    }

    fn drained(&self) -> bool {
        self.pending_naks == 0 && self.outstanding == 0
    }
}

pub(super) struct Front {
    pub cfg: Config,
    pub listener: TcpListener,
    pub reactor: Reactor,
    listening: bool,
    waiting_for_fd: bool,
    accepted: usize,
    pub conns: Slab<Connection>,
    per_stream: usize,
    jobs: Sender<Job>,
    receipts: Receiver<Receipt>,
    pub admission: Admission,
    pub stats: Stats,
}

impl Front {
    pub(super) fn new(
        cfg: Config,
        admission: Admission,
        jobs: Sender<Job>,
        receipts: Receiver<Receipt>,
    ) -> Result<Self> {
        let listener = TcpListener::bind(cfg.addr)?;
        listener.set_nonblocking(true)?;
        let reactor = Reactor::new()?;
        reactor.add(&listener, LISTENER)?;
        // Reserve a slot for another connection if the ceiling allows it.
        let per_stream = cfg
            .admission
            .max_outstanding
            .saturating_sub(1)
            .clamp(1, cfg.per_connection);
        Ok(Self {
            cfg,
            listener,
            reactor,
            listening: true,
            waiting_for_fd: false,
            accepted: 0,
            conns: Slab::new(),
            per_stream,
            jobs,
            receipts,
            admission,
            stats: Stats::default(),
        })
    }

    fn accepting(&self) -> bool {
        !self.waiting_for_fd
            && self.conns.len() < self.cfg.max_connections
            && (self.cfg.clients == 0 || self.accepted < self.cfg.clients)
    }

    pub(super) fn accept(&mut self) -> Result<()> {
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
            let id = entry.key();
            entry.insert(Connection {
                peer: Arc::new(Peer {
                    stream,
                    id,
                    writer: id % self.cfg.writers,
                    closed: false.into(),
                    blocked: false.into(),
                }),
                input: Vec::new(),
                disconnected: false,
                outstanding: 0,
                pending_naks: 0,
            });
            self.accepted += 1;
            self.stats.max_connections = self.stats.max_connections.max(self.conns.len());
        }
        Ok(())
    }

    pub(super) fn disconnect(&mut self, conn: usize, shared: &Shared) -> Result<()> {
        let Some(c) = self.conns.get_mut(conn) else {
            return Ok(());
        };
        if c.disconnected {
            return Ok(());
        }
        if c.pending_naks < NAK_SLOTS {
            self.reactor.remove(&c.peer.stream)?;
        }
        c.disconnected = true;
        c.peer.close();
        if c.drained() {
            self.conns.remove(conn);
            self.waiting_for_fd = false;
        } else if c.outstanding != 0 {
            // A closed GET may be waiting behind a completely stalled pool.
            shared.cancel_pending.store(true, Release);
            shared.query.notify();
        }
        Ok(())
    }

    pub(super) fn retire(&mut self, shared: &Shared) -> Result<()> {
        for _ in 0..BATCH * 4 {
            let Ok(Receipt { conn, nak, sent }) = self.receipts.try_recv() else {
                break;
            };
            if !sent {
                self.disconnect(conn, shared)?;
            }
            let c = &mut self.conns[conn];
            if nak {
                if c.pending_naks == NAK_SLOTS && !c.disconnected {
                    self.reactor.add(&c.peer.stream, conn)?;
                }
                c.pending_naks -= 1;
                if sent {
                    self.stats.naks_sent += 1;
                } else {
                    self.stats.naks_canceled += 1;
                }
            } else {
                c.outstanding -= 1;
                self.admission.retire();
                if sent {
                    self.stats.completed += 1;
                } else {
                    self.stats.canceled += 1;
                }
            }
            // The ID is safe to reuse only after the writer has given back
            // every credit, including any outstanding file read and NAK.
            if c.disconnected && c.drained() {
                self.conns.remove(conn);
                self.waiting_for_fd = false;
            }
        }
        Ok(())
    }

    pub(super) fn admit(&mut self, conn: usize, req: Request, shared: &Shared) -> Result<()> {
        self.stats.received += 1;
        let c = &mut self.conns[conn];
        let blocked = c.peer.blocked.load(Acquire)
            || shared.blocked_buffers.load(Acquire) >= self.cfg.buffers;
        let room = !blocked && c.outstanding < self.per_stream;
        let kind = if req.budget != 0 && self.admission.admit(room) {
            c.outstanding += 1;
            self.stats.admitted += 1;
            self.stats.max_outstanding =
                self.stats.max_outstanding.max(self.admission.outstanding());
            Kind::Get(req.key)
        } else {
            if req.budget == 0 {
                self.stats.expired_on_arrival += 1;
            } else {
                self.stats.rejected_full += 1;
                self.stats.rejected_blocked += u64::from(blocked);
            }
            debug_assert!(c.pending_naks < NAK_SLOTS);
            c.pending_naks += 1;
            self.stats.max_pending_naks = self.stats.max_pending_naks.max(c.pending_naks);
            if c.pending_naks == NAK_SLOTS {
                self.reactor.remove(&c.peer.stream)?;
            }
            Kind::Reject
        };
        deliver(
            &self.jobs,
            Job {
                peer: Arc::clone(&c.peer),
                id: req.id,
                kind,
            },
        )
    }

    fn refusals(&self) -> u64 {
        self.stats.rejected_full + self.stats.expired_on_arrival
    }

    pub(super) fn receive(&mut self, conn: usize, shared: &Shared) -> Result<()> {
        // Reserve enough global refusal credits even if this entire read
        // has to be rejected. Level-triggered epoll will report it again.
        let before = self.refusals();
        let pending = (before - shared.picked_up.load(Acquire)) as usize;
        if pending + NAK_SLOTS > NAK_WINDOW {
            self.stats.nak_window_stalls += 1;
            return Ok(());
        }
        let mut buf = [0; READ_BYTES];
        let c = &mut self.conns[conn];
        let size = c.read_size();
        debug_assert!(size > 0);
        match (&c.peer.stream).read(&mut buf[..size]) {
            Ok(0) => return self.disconnect(conn, shared),
            Ok(n) => c.input.extend_from_slice(&buf[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                return Ok(());
            }
            Err(_) => return self.disconnect(conn, shared),
        }
        let mut pos = 0;
        loop {
            match wire::request(&self.conns[conn].input[pos..]) {
                Ok(Some((req, n))) => {
                    self.admit(conn, req, shared)?;
                    pos += n;
                }
                Ok(None) => break,
                Err(_) => {
                    self.stats.framing_errors += 1;
                    return self.disconnect(conn, shared);
                }
            }
        }
        self.conns[conn].input.drain(..pos);
        let added = (self.refusals() - before) as usize;
        self.stats.max_naks_to_writer = self.stats.max_naks_to_writer.max(pending + added);
        Ok(())
    }

    pub(super) fn run(&mut self, shared: &Shared) -> Result<()> {
        let mut events = Vec::with_capacity(EVENT_BURST);
        let mut spins = 0;
        while !shared.stopping.load(Acquire) {
            self.retire(shared)?;
            if self.cfg.clients != 0 && self.accepted == self.cfg.clients && self.conns.is_empty() {
                break;
            }
            if self.listening != self.accepting() {
                self.listening = self.accepting();
                if self.listening {
                    self.reactor.add(&self.listener, LISTENER)?;
                } else {
                    self.reactor.remove(&self.listener)?;
                }
            }

            if spins != 0 {
                spins -= 1;
                shared
                    .receive
                    .poll(&self.reactor, &mut events, Some(&Timespec::default()))?;
            } else {
                shared.receive.wait(&self.reactor, &mut events, || {
                    !self.receipts.is_empty() || shared.stopping.load(Acquire)
                })?;
            }
            let before = self.stats.received;
            for event in &events {
                let id = event.data.u64() as usize;
                let flags = event.flags;
                if id == LISTENER {
                    self.accept()?;
                } else if flags.contains(Interest::IN) {
                    self.receive(id, shared)?;
                } else if flags.intersects(Interest::ERR | Interest::HUP) {
                    self.disconnect(id, shared)?;
                }
            }
            if self.stats.received != before {
                shared.query.notify();
                spins = super::RECEIVE_POLLS;
            }
        }
        Ok(())
    }

    pub(super) fn finish(&self, picked_up: u64) -> Result<()> {
        ensure!(
            self.conns.is_empty()
                && self.receipts.is_empty()
                && self.admission.outstanding() == 0
                && self.stats.admitted == self.stats.completed + self.stats.canceled
                && self.stats.received == self.stats.admitted + self.refusals()
                && self.refusals() == self.stats.naks_sent + self.stats.naks_canceled
                && self.refusals() == picked_up,
            "unreconciled receiver credits"
        );
        Ok(())
    }
}
