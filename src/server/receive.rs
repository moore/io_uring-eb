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

use super::{BATCH, Config, Job, Peer, READ_CAPACITY, Receipt, Shared, deliver};
use crate::{
    admission::Admission,
    net::{Interest, Reactor},
    wire::{self, Request},
};

const LISTENER: usize = usize::MAX;

#[derive(Debug, Default, Serialize)]
pub(super) struct Stats {
    pub received: u64,
    pub socket_reads: u64,
    pub ready_groups: u64,
    pub max_read_bytes: usize,
    pub max_ready_events: usize,
    pub max_receipts_per_turn: usize,
    pub admitted: u64,
    pub expired_on_arrival: u64,
    pub rejected_full: u64,
    pub rejected_blocked: u64,
    pub rejected_stream: u64,
    pub rejected_global: u64,
    pub max_connections: usize,
    pub max_active_streams: usize,
    pub max_stream_outstanding: usize,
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
}

pub(super) struct Front {
    pub cfg: Config,
    pub plan: super::tuning::Plan,
    pub accept_turn: super::width::Width,
    pub receipt_turn: super::width::Width,
    pub event_turn: super::width::Width,
    pub read_bytes: super::width::Width,
    scratch: Box<[u8; READ_CAPACITY]>,
    pub idle: super::idle::Idle,
    pub listener: TcpListener,
    pub reactor: Reactor,
    listening: bool,
    waiting_for_fd: bool,
    accepted: usize,
    pub conns: Slab<Connection>,
    per_stream: usize,
    active_streams: usize,
    jobs: Vec<Sender<Job>>,
    pub route: super::routing::Router,
    notify: u8,
    receipts: Receiver<Receipt>,
    pub admission: Admission,
    pub stats: Stats,
}

impl Front {
    pub(super) fn new(
        cfg: Config,
        plan: super::tuning::Plan,
        admission: Admission,
        jobs: Vec<Sender<Job>>,
        receipts: Receiver<Receipt>,
    ) -> Result<Self> {
        let listener = TcpListener::bind(cfg.addr)?;
        listener.set_nonblocking(true)?;
        let reactor = Reactor::new()?;
        reactor.add(&listener, LISTENER)?;
        let per_stream = if cfg.fixed.per_connection.is_some() || cfg.max_connections == 1 {
            plan.per_connection.min(admission.ceiling())
        } else {
            admission
                .ceiling()
                .saturating_sub(1)
                .clamp(1, plan.per_connection)
        };
        Ok(Self {
            accept_turn: plan.accept_burst,
            receipt_turn: plan.receipt_burst,
            event_turn: super::width::Width::new(
                plan.event_burst,
                plan.event_burst,
                cfg.fixed.event_burst.is_some(),
            ),
            read_bytes: super::width::Width::new(
                plan.read_bytes,
                READ_CAPACITY,
                cfg.fixed.read_bytes.is_some(),
            ),
            scratch: Box::new([0; READ_CAPACITY]),
            idle: super::idle::Idle::new(plan.receive_polls, cfg.fixed.receive_polls.is_some()),
            route: super::routing::Router::new(plan.queries, plan.writers),
            notify: 0,
            cfg,
            plan,
            listener,
            reactor,
            listening: true,
            waiting_for_fd: false,
            accepted: 0,
            conns: Slab::new(),
            per_stream,
            active_streams: 0,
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
        let before = self.accepted;
        for _ in 0..self.accept_turn.limit {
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
                    writer: self.route.connect(id),
                    closed: false.into(),
                    blocked: false.into(),
                }),
                input: Vec::new(),
                disconnected: false,
                outstanding: 0,
            });
            self.accepted += 1;
            self.stats.max_connections = self.stats.max_connections.max(self.conns.len());
        }
        self.accept_turn.completed(self.accepted - before);
        Ok(())
    }

    pub(super) fn disconnect(&mut self, conn: usize, shared: &Shared) -> Result<()> {
        let Some(c) = self.conns.get_mut(conn) else {
            return Ok(());
        };
        if c.disconnected {
            return Ok(());
        }
        self.reactor.remove(&c.peer.stream)?;
        c.disconnected = true;
        self.route.disconnect(c.peer.writer);
        c.peer.close();
        if c.outstanding == 0 {
            self.conns.remove(conn);
            self.waiting_for_fd = false;
        } else {
            // A closed GET may be waiting behind a completely stalled pool.
            // A single connection can have work on every query worker.
            for q in &shared.queries {
                q.cancel_pending.store(true, Release);
                q.bell.notify();
            }
        }
        Ok(())
    }

    pub(super) fn retire(&mut self, shared: &Shared) -> Result<()> {
        let previous = self.admission.limit();
        let before = self.admission.outstanding();
        for _ in 0..self.receipt_turn.limit {
            let Ok(Receipt { conn, sent }) = self.receipts.try_recv() else {
                break;
            };
            if !sent {
                self.disconnect(conn, shared)?;
            }
            let c = &mut self.conns[conn];
            c.outstanding -= 1;
            self.route.retire(c.peer.writer);
            if c.outstanding == 0 {
                self.active_streams -= 1;
            }
            self.admission.retire(sent);
            if sent {
                self.stats.completed += 1;
            } else {
                self.stats.canceled += 1;
            }
            // A disconnected ID cannot be reused while a GET still owns it.
            if c.disconnected && c.outstanding == 0 {
                self.conns.remove(conn);
                self.waiting_for_fd = false;
            }
        }
        if previous != self.admission.limit() {
            // A scalar performance hint. Job and receipt channels
            // continue to synchronize ownership and memory.
            shared
                .useful
                .store(self.admission.limit(), std::sync::atomic::Ordering::Relaxed);
        }
        let retired = before - self.admission.outstanding();
        self.receipt_turn.completed(retired);
        self.stats.max_receipts_per_turn = self.stats.max_receipts_per_turn.max(retired);
        Ok(())
    }

    fn stream_full(&self, used: usize) -> bool {
        if used == 0 {
            return false;
        }
        if used >= self.per_stream {
            return true;
        }
        if self.cfg.fixed.per_connection.is_some() {
            return false;
        }
        let limit = self.admission.limit();
        let free = limit.saturating_sub(self.admission.outstanding());
        // Do not let a single stream take the last credit if a neighbor
        // is connected. Idle peers otherwise contribute no demand.
        if self.active_streams == 1 {
            return self.conns.len() > 1 && limit > 1 && free <= 1;
        }
        // Every active peer already holds a credit. Reserving another
        // full round can split a burst before we see global pressure.
        // Protect the last slot from streams above their share. At
        // equality, a full queue still signals eligible demand.
        free <= 1 && used * self.active_streams > limit
    }

    pub(super) fn admit(
        &mut self,
        conn: usize,
        req: Request,
        key_range: std::ops::Range<usize>,
        shared: &Shared,
    ) -> Result<()> {
        self.stats.received += 1;
        // A refusal consumes the input frame but creates no job, receipt
        // or socket write. Continue parsing later frames on this connection.
        if req.budget == 0 {
            self.stats.expired_on_arrival += 1;
            return Ok(());
        }
        let stream_full = self.stream_full(self.conns[conn].outstanding);
        let c = &mut self.conns[conn];
        let query = if c.peer.blocked.load(Acquire)
            || shared.blocked_buffers.load(Acquire) >= self.plan.buffers
        {
            None
        } else {
            self.route.query(&shared.queries)
        };
        let blocked = query.is_none();
        if !self.admission.admit(!blocked && !stream_full) {
            self.stats.rejected_full += 1;
            if blocked {
                self.stats.rejected_blocked += 1;
            } else if stream_full {
                self.stats.rejected_stream += 1;
            } else {
                self.stats.rejected_global += 1;
            }
            return Ok(());
        }
        if c.outstanding == 0 {
            self.active_streams += 1;
            self.stats.max_active_streams = self.stats.max_active_streams.max(self.active_streams);
        }
        c.outstanding += 1;
        self.stats.max_stream_outstanding = self.stats.max_stream_outstanding.max(c.outstanding);
        self.stats.admitted += 1;
        self.stats.max_outstanding = self.stats.max_outstanding.max(self.admission.outstanding());
        let query = query.expect("only eligible jobs are admitted");
        self.route.dispatch(query, c.peer.writer);
        self.notify |= 1 << query;
        deliver(
            &self.jobs[query],
            Job {
                peer: Arc::clone(&c.peer),
                id: req.id,
                // Copy arbitrary key bytes only after admission, before
                // draining the stream. Numeric GETs remain allocation free.
                key: match req.key {
                    Some(k) => super::Key::Eight(k.to_be_bytes()),
                    None if self.plan.lsm_tables > 0 => {
                        super::Key::Binary(c.input[key_range].into())
                    }
                    None => super::Key::Binary(Box::default()),
                },
            },
        )
    }

    #[cfg(test)]
    pub(super) fn receive(&mut self, conn: usize, shared: &Shared) -> Result<()> {
        self.read_ready(conn, shared, self.read_bytes.limit)
    }

    fn read_ready(&mut self, conn: usize, shared: &Shared, bytes: usize) -> Result<()> {
        let buf = &mut self.scratch[..bytes];
        let c = &mut self.conns[conn];
        match (&c.peer.stream).read(buf) {
            Ok(0) => return self.disconnect(conn, shared),
            Ok(n) => {
                self.stats.socket_reads += 1;
                self.stats.max_read_bytes = self.stats.max_read_bytes.max(n);
                c.input.extend_from_slice(&buf[..n]);
                // Always make room for a maximum-length legal GET. A
                // full read suggests that bytes might still be waiting.
                self.read_bytes
                    .observe((n + usize::from(n == buf.len())).max(wire::REQUEST + wire::MAX_KEY));
            }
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
                    self.admit(conn, req, pos + wire::REQUEST..pos + n, shared)?;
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
        Ok(())
    }

    pub(super) fn run(&mut self, shared: &Shared) -> Result<()> {
        // epoll takes its maximum from the vector's spare capacity.
        // Reuse one buffer per possible size. Never discard ready events
        // to enforce a reduced turn size after a wait.
        const LEVELS: usize = BATCH.ilog2() as usize + 1;
        let mut buffers: [Vec<_>; LEVELS] =
            std::array::from_fn(|i| Vec::with_capacity((1 << i).min(self.event_turn.bound)));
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

            let level = self.event_turn.limit.next_power_of_two().ilog2() as usize;
            let events = &mut buffers[level];
            debug_assert_eq!(events.capacity(), self.event_turn.limit);
            if self.idle.poll() {
                shared
                    .receive
                    .poll(&self.reactor, events, Some(&Timespec::default()))?;
            } else {
                shared.receive.wait(&self.reactor, events, || {
                    !self.receipts.is_empty() || shared.stopping.load(Acquire)
                })?;
            }
            let before = self.stats.admitted;
            if !events.is_empty() {
                self.stats.ready_groups += 1;
                self.stats.max_ready_events = self.stats.max_ready_events.max(events.len());
                // Keep one entry of headroom so repeated single events
                // do not force a growth probe on every second turn.
                self.event_turn.observe(events.len() + 1);
            }
            let bytes = read_share(
                self.read_bytes.limit,
                events.len(),
                self.cfg.fixed.read_bytes.is_some(),
            );
            for event in events.iter() {
                let id = event.data.u64() as usize;
                let flags = event.flags;
                if id == LISTENER {
                    self.accept()?;
                } else if flags.contains(Interest::IN) {
                    self.read_ready(id, shared, bytes)?;
                } else if flags.intersects(Interest::ERR | Interest::HUP) {
                    self.disconnect(id, shared)?;
                }
            }
            if self.stats.admitted != before {
                while self.notify != 0 {
                    let i = self.notify.trailing_zeros() as usize;
                    self.notify &= self.notify - 1;
                    shared.queries[i].bell.notify();
                }
                self.idle.worked();
            }
        }
        Ok(())
    }

    pub(super) fn finish(&self) -> Result<()> {
        ensure!(
            self.conns.is_empty()
                && self.route.drained()
                && self.receipts.is_empty()
                && self.active_streams == 0
                && self.admission.outstanding() == 0
                && self.admission.limit() <= self.plan.channel_capacity
                && self.stats.rejected_full
                    == self.stats.rejected_blocked
                        + self.stats.rejected_stream
                        + self.stats.rejected_global
                && self.stats.admitted == self.stats.completed + self.stats.canceled
                && self.stats.received
                    == self.stats.admitted
                        + self.stats.rejected_full
                        + self.stats.expired_on_arrival,
            "unreconciled receiver credits"
        );
        Ok(())
    }
}

// A busy peer gets at most its share of one scratch buffer this
// round, subject to being able to read one full legal request.
fn read_share(limit: usize, ready: usize, fixed: bool) -> usize {
    if fixed || ready <= 1 {
        return limit;
    }
    limit.min((READ_CAPACITY / ready).max(wire::REQUEST + wire::MAX_KEY))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn competition_bounds_the_read_without_blocking_a_maximum_get() {
        let whole = wire::REQUEST + wire::MAX_KEY;
        assert_eq!(read_share(READ_CAPACITY, 1, false), READ_CAPACITY);
        assert_eq!(read_share(READ_CAPACITY, 4, false), READ_CAPACITY / 4);
        assert_eq!(read_share(READ_CAPACITY, BATCH, false), whole);
        assert_eq!(read_share(1350, BATCH, true), 1350);
        assert_eq!(read_share(1, BATCH, true), 1);
    }
}
