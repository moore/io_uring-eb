//! One bounded reactor. The default path uses io_uring for storage I/O and
//! all response transfers. Connection and job slots outlive their CQEs.
use std::{
    cell::Cell,
    collections::VecDeque,
    io::{self, Read, Write},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    os::fd::AsRawFd,
    path::PathBuf,
    time::Instant,
};

use anyhow::{Result, ensure};
use clap::{Args, ValueEnum};
use serde::Serialize;
use slab::Slab;

mod groups;
use groups::{Groups, ServerBatch};

use crate::{
    admission::{self, Controller},
    fixture::{Record, Snapshot},
    net::{interest, wait},
    policy::{Deadline, Decision},
    transfer::{Batch, Options, Pipe, Progress, Ring, Transfer},
    wire::{self, HEADER, Request, Status},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
enum Writes {
    #[default]
    Single,
    /// Issue consecutive direct writes on a stream before rotating.
    Drain,
    /// Combine complete ready frames on a stream in a direct writev.
    Batch,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
enum Clock {
    /// Fresh monotonic time at each decision and service-time measurement.
    #[default]
    Precise,
    /// Keep all policy checks, omit the two accounting-only timestamps.
    Policy,
    /// Share one arrival timestamp within a single receive, keep fresh expiry checks.
    Receive,
    /// Use the last background tick for arrival only. Can shed early.
    Sampled,
    /// Only the 100 ms admission thread reads time. No per-GET expiry checks.
    Admission,
    /// 100 ms admission control with sparse residence measurements under light load.
    Hybrid,
    /// Update admission every 10,000 retirements or on a full drain. No helper thread.
    Retire,
    /// Diagnostic only. Time can go stale between polls, including across I/O.
    Turn,
}

impl Clock {
    fn service_timed(self) -> bool {
        matches!(self, Self::Precise | Self::Turn)
    }

    fn admission_only(self) -> bool {
        matches!(self, Self::Admission | Self::Hybrid | Self::Retire)
    }
}

#[derive(Args, Debug)]
#[command(group(clap::ArgGroup::new("feedback").args(["preset", "target_us"]).multiple(true)))]
pub struct Config {
    pub dir: PathBuf,
    /// Buffered ring reads, grouped direct writes, retirement feedback (700 µs, 32 to 128 GETs).
    #[arg(
        long,
        value_enum,
        conflicts_with_all = ["clock", "transfer", "read_mode", "write_mode", "writes", "linked"]
    )]
    preset: Option<crate::Preset>,
    #[arg(long, default_value = "127.0.0.1:7070")]
    addr: SocketAddr,
    /// Exit after this many accepted connections have disconnected and drained.
    #[arg(long, default_value_t = 0)]
    clients: usize,
    /// Enable the full chain for a client with one outstanding GET per stream.
    #[arg(long)]
    linked: bool,
    #[command(flatten)]
    transfer: Options,
    /// Experimental scheduling control for direct writes.
    #[arg(
        long,
        value_enum,
        default_value = "single",
        default_value_if("preset", "retire", "batch")
    )]
    writes: Writes,
    /// Omit FIONREAD on a resource token that never carries data.
    #[arg(long, default_value_if("preset", "retire", "true"))]
    no_pipe_probe: bool,
    /// Instrument reactor operations with a monotonic clock.
    #[arg(long)]
    profile: bool,
    /// Timestamp control. Admission, hybrid, retire and turn can process expired work.
    #[arg(
        long,
        value_enum,
        default_value = "precise",
        default_value_if("preset", "retire", "retire")
    )]
    clock: Clock,
    /// Diagnostic for hybrid or retire. Time all admitted GETs for calibration.
    #[arg(long)]
    residence_audit: bool,
    /// On --clock retire, independently time one GET per 256 for validation.
    #[arg(long, conflicts_with = "residence_audit")]
    sample_audit: bool,
    /// Group independent GETs from a receive on the buffered, grouped-write path.
    #[arg(long, value_enum, default_value = "off")]
    server_batch: ServerBatch,
    /// Maximum GETs per server group. Never wait for a group to fill.
    #[arg(long, default_value_t = 16, value_parser = clap::value_parser!(u8).range(1..=16))]
    server_batch_size: u8,
    /// Check for expirations during shared read preparation. Adds a diagnostic clock read.
    #[arg(long)]
    batch_audit: bool,
    #[arg(long, default_value_t = 128)]
    queue: usize,
    #[arg(long, default_value_t = 32)]
    depth: usize,
    #[arg(long, default_value_t = 64)]
    pipes: usize,
    /// Maximum queued + active requests per connection.
    #[arg(long, default_value_t = 16)]
    per_connection: usize,
    #[command(flatten)]
    admission: admission::AdmissionOptions,
    /// Total response bytes reserved, including headers.
    #[arg(long, default_value_t = 67_108_864)]
    outbound: usize,
    /// Estimated wait before dispatch.
    #[arg(long, default_value_t = 5)]
    wait_us: u64,
    /// Estimated time for lookup, file I/O and reply.
    #[arg(long, default_value_t = 30)]
    service_us: u64,
    /// Emit cumulative samples to stdout, measured from first accept.
    #[arg(long, default_value_t = 0)]
    trace_ms: u64,
}

#[derive(Default, Debug, Serialize)]
pub struct Stats {
    polls: u64,
    recv_calls: u64,
    output_calls: u64,
    grouped_calls: u64,
    grouped_frames: u64,
    poll_ns: u64,
    recv_ns: u64,
    fill_ns: u64,
    output_ns: u64,
    probe_ns: u64,
    submit_ns: u64,
    received: u64,
    admitted: u64,
    expired_on_arrival: u64,
    dropped_full: u64,
    limited: u64,
    untimed_drops: u64,
    overload_replies: u64,
    max_outstanding: usize,
    infeasible: u64,
    dropped_dispatch: u64,
    dropped_output: u64,
    rejected: u64,
    file_reads: u64,
    full_chains: u64,
    completed: u64,
    completed_late: u64,
    io_errors: u64,
    framing_errors: u64,
    discarded_pipes: u64,
    dequeued: u64,
    queue_us: u64,
    max_queue_us: u64,
    hit_service_us: u64,
    hit_completions: u64,
    residence_us: u64,
    max_queued: usize,
    max_active: usize,
    max_reads: usize,
    max_pipes: usize,
    max_outbound: usize,
    probe_starts: u64,
    probe_exits: u64,
    probe_us: u64,
    audit_exits: u64,
    audit_us: u64,
    drains: u64,
}

struct Connection {
    stream: TcpStream,
    input: Vec<u8>,
    closed: bool,
    outstanding: usize,
    rejections: usize,
    bytes: usize,
    ready: VecDeque<usize>,
    writer: Option<usize>,
    blocked: bool,
}

#[derive(Clone, Copy)]
struct Waiting {
    conn: usize,
    req: Request,
    arrived: u64,
    end: Deadline,
    sampled: bool,
}

struct Job {
    conn: usize,
    group: Option<usize>,
    end: Deadline,
    arrived: u64,
    sampled: bool,
    dispatched: u64,
    status: Status,
    record: Record,
    progress: Progress,
    pipe: Option<Pipe>,
}

impl Job {
    fn finished(&self) -> bool {
        self.progress.header == HEADER as u32 && self.progress.sent == self.record.len
    }
}

const MAX_CONNECTIONS: usize = 128;

struct Server {
    cfg: Config,
    ring: Ring,
    listener: TcpListener,
    snapshot: Snapshot,
    start: Option<Instant>,
    turn_us: Cell<Option<u64>>,
    clock_reads: Cell<u64>,
    accepted: usize,
    conns: Slab<Connection>,
    queue: VecDeque<Waiting>,
    groups: Groups,
    jobs: Slab<Job>,
    rejections: usize,
    controller: Option<Controller>,
    retirement: Option<Box<admission::Retirement>>,
    contenders: usize,
    free: Vec<Pipe>,
    reads: usize,
    outbound: usize,
    stats: Stats,
}

pub fn serve(cfg: Config) -> Result<()> {
    let server = Server::new(cfg)?;
    println!(
        "{}",
        serde_json::json!({
            "listen": server.listener.local_addr()?,
            "pipe_bytes": server.free[0].capacity,
        })
    );
    io::stdout().flush()?;
    server.run()?;
    Ok(())
}

impl Server {
    fn new(cfg: Config) -> Result<Self> {
        ensure!(
            !cfg.admission.predict_budget || cfg.clock.admission_only(),
            "--predict-budget needs --clock admission, hybrid or retire"
        );
        ensure!(
            cfg.admission.idle_reset_us.is_none()
                || (cfg.clock == Clock::Retire && cfg.admission.predict_budget),
            "--idle-reset-us needs --clock retire --predict-budget"
        );
        ensure!(
            !cfg.admission.retire_midpoint || cfg.clock == Clock::Retire,
            "--retire-midpoint needs --clock retire"
        );
        ensure!(
            !cfg.residence_audit || matches!(cfg.clock, Clock::Hybrid | Clock::Retire),
            "--residence-audit needs --clock hybrid or retire"
        );
        ensure!(
            !cfg.sample_audit || (cfg.clock == Clock::Retire && !cfg.residence_audit),
            "--sample-audit needs --clock retire without --residence-audit"
        );
        if cfg.clock.admission_only() {
            ensure!(
                cfg.admission.target_us.is_some(),
                "--clock admission, hybrid or retire requires --target-us"
            );
            ensure!(
                cfg.admission.control_us.is_none_or(|us| {
                    cfg.clock != Clock::Retire && us == admission::ADMISSION_TICK_US
                }),
                "--clock admission and hybrid use a 100000 µs interval, retire does not use --control-us"
            );
            ensure!(
                !cfg.profile && cfg.trace_ms == 0 && !cfg.batch_audit,
                "--clock admission, hybrid and retire cannot use --profile, --trace-ms or --batch-audit"
            );
            ensure!(
                cfg.server_batch != ServerBatch::Clock,
                "--server-batch clock has no effect with --clock admission, hybrid or retire, use queue or full"
            );
        }
        cfg.transfer.check_output(
            cfg.writes != Writes::Single,
            cfg.writes == Writes::Batch,
            cfg.no_pipe_probe,
        )?;
        ensure!(
            cfg.server_batch == ServerBatch::Off
                || ((cfg.clock == Clock::Receive || cfg.clock.admission_only())
                    && cfg.writes == Writes::Batch
                    && cfg.transfer.buffered_ring_reads()
                    && !cfg.linked),
            "server batching needs --clock receive, admission, hybrid or retire, --transfer buffer --read-mode ring \
             --write-mode direct --writes batch without --linked"
        );
        ensure!(
            !cfg.batch_audit || matches!(cfg.server_batch, ServerBatch::Clock | ServerBatch::Full),
            "--batch-audit needs --server-batch clock or full"
        );
        ensure!(
            cfg.server_batch != ServerBatch::Off || cfg.server_batch_size == 16,
            "--server-batch-size needs an enabled --server-batch mode"
        );
        ensure!(
            (2..=2048).contains(&cfg.pipes) && (1..=2048).contains(&cfg.queue),
            "pipes must be 2..2048 and queue 1..2048"
        );
        ensure!(
            (1..=cfg.pipes).contains(&cfg.depth)
                && (1..=cfg.pipes / 2).contains(&cfg.per_connection),
            "depth must fit the pipe pool and per-connection must be 1..pipes/2"
        );
        let snapshot = Snapshot::open(&cfg.dir)?;
        ensure!(
            snapshot
                .index
                .values()
                .all(|r| r.len as usize + HEADER <= cfg.outbound / 2),
            "every response must fit in half the outbound budget"
        );
        let slots = cfg.pipes + cfg.queue;
        cfg.admission.validate(slots)?;
        ensure!(
            cfg.admission.target_us.is_none() || cfg.clock != Clock::Turn,
            "--clock turn is incompatible with adaptive admission"
        );
        ensure!(
            cfg.clock != Clock::Sampled || cfg.admission.target_us.is_some(),
            "--clock sampled requires --target-us"
        );
        let ring = Ring::new(slots, cfg.transfer, &snapshot, cfg.outbound, cfg.linked)?;
        let listener = TcpListener::bind(cfg.addr)?;
        listener.set_nonblocking(true)?;
        let free = (0..cfg.pipes)
            .map(|_| Pipe::new())
            .collect::<io::Result<Vec<_>>>()?;
        Ok(Self {
            ring,
            listener,
            snapshot,
            start: None,
            turn_us: Cell::new(None),
            clock_reads: Cell::new(0),
            accepted: 0,
            conns: Slab::with_capacity(MAX_CONNECTIONS),
            queue: VecDeque::with_capacity(if cfg.server_batch == ServerBatch::Off {
                cfg.queue
            } else {
                0
            }),
            groups: Groups::new(&cfg, slots),
            jobs: Slab::with_capacity(slots),
            rejections: 0,
            controller: None,
            retirement: (cfg.clock == Clock::Retire).then(|| {
                Box::new(admission::Retirement::new(
                    &cfg.admission,
                    slots,
                    cfg.residence_audit,
                    cfg.sample_audit,
                ))
            }),
            contenders: 1,
            free,
            reads: 0,
            outbound: 0,
            stats: Stats::default(),
            cfg,
        })
    }

    fn now(&self) -> u64 {
        if self.cfg.clock == Clock::Turn
            && let Some(t) = self.turn_us.get()
        {
            return t;
        }
        let t = self
            .start
            .expect("reactor clock disabled")
            .elapsed()
            .as_micros() as u64;
        self.clock_reads.set(self.clock_reads.get() + 1);
        if self.cfg.clock == Clock::Turn {
            self.turn_us.set(Some(t));
        }
        t
    }

    fn deadline_time(&self) -> Option<u64> {
        (!self.cfg.clock.admission_only()).then(|| self.now())
    }

    fn timer(&self) -> Option<Instant> {
        self.cfg.profile.then(Instant::now)
    }

    fn elapsed(timer: Option<Instant>) -> u64 {
        timer.map_or(0, |t| t.elapsed().as_nanos() as u64)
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
                Err(e) => return Err(e.into()),
            };
            stream.set_nonblocking(true)?;
            stream.set_nodelay(true)?;
            if self.accepted == 0 {
                self.start = (self.cfg.clock != Clock::Admission).then(Instant::now);
                if self.retirement.is_none() {
                    let schedule = match self.cfg.clock {
                        Clock::Admission => admission::Schedule::Admission,
                        Clock::Hybrid => admission::Schedule::Hybrid {
                            audit: self.cfg.residence_audit,
                        },
                        _ => admission::Schedule::Deadlines(self.start.unwrap()),
                    };
                    self.controller = Controller::start(
                        &self.cfg.admission,
                        self.cfg.pipes + self.cfg.queue,
                        schedule,
                    )?;
                }
            }
            self.accepted += 1;
            self.conns.insert(Connection {
                stream,
                input: Vec::with_capacity(2048),
                closed: false,
                outstanding: 0,
                rejections: 0,
                bytes: 0,
                ready: VecDeque::with_capacity(self.cfg.per_connection),
                writer: None,
                blocked: false,
            });
        }
        Ok(())
    }

    fn receive(&mut self, conn: usize) -> Result<()> {
        // One bounded read per ready stream per iteration, including under flood.
        let mut buf = [0; 1024];
        let timer = self.timer();
        let c = &mut self.conns[conn];
        let read = c.stream.read(&mut buf);
        self.stats.recv_ns += Self::elapsed(timer);
        self.stats.recv_calls += 1;
        match read {
            Ok(0) => return self.disconnect(conn),
            Ok(n) => c.input.extend_from_slice(&buf[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                return Ok(());
            }
            Err(_) => return self.disconnect(conn),
        }
        self.parse_input(conn)
    }

    fn parse_input(&mut self, conn: usize) -> Result<()> {
        let mut pos = 0;
        let mut received = None;
        let mut incoming = groups::Incoming::default();
        loop {
            match wire::request(&self.conns[conn].input[pos..]) {
                Ok(Some((req, n))) => {
                    if self.cfg.server_batch == ServerBatch::Off {
                        self.admit_frame(conn, req, &mut received)?;
                    } else {
                        self.collect(conn, req, &mut received, &mut incoming)?;
                    }
                    if self.conns[conn].closed {
                        return Ok(());
                    }
                    pos += n;
                }
                Ok(None) => break,
                Err(_) => {
                    self.stats.framing_errors += 1;
                    return self.disconnect(conn);
                }
            }
        }
        if incoming.has_work() {
            self.publish();
        }
        self.conns[conn].input.drain(..pos);
        Ok(())
    }

    fn queued(&self) -> usize {
        self.queue.len() + self.groups.waiting
    }

    fn get_count(&self) -> usize {
        self.queued() + self.jobs.len() - self.rejections
    }

    fn publish(&self) {
        if let Some(controller) = &self.controller {
            controller.publish(self.stats.admitted, self.get_count());
        }
    }

    fn record_exit(&mut self, arrived: u64, sampled: bool) {
        if let Some(retirement) = &self.retirement {
            let boundary = retirement.needs_end();
            let at = (boundary || self.cfg.residence_audit || sampled).then(|| self.now());
            let r = self.retirement.as_mut().unwrap();
            r.exit(arrived, at);
            self.stats.drains += u64::from(r.idle());
            if sampled {
                r.totals.shared_probe_reads += u64::from(boundary);
                self.stats.probe_exits += 1;
                self.stats.probe_us += at.unwrap() - arrived;
            }
            if self.cfg.residence_audit {
                self.stats.audit_exits += 1;
                self.stats.audit_us += at.unwrap() - arrived;
            }
            return;
        }
        if sampled || self.cfg.residence_audit {
            let elapsed = self.now() - arrived;
            self.controller
                .as_mut()
                .unwrap()
                .record_probe(sampled, elapsed);
            if sampled {
                self.stats.probe_exits += 1;
                self.stats.probe_us += elapsed;
            }
            if self.cfg.residence_audit {
                self.stats.audit_exits += 1;
                self.stats.audit_us += elapsed;
            }
        }
    }

    fn check_drain(&mut self) {
        if self.cfg.clock == Clock::Hybrid && self.get_count() == 0 {
            self.stats.drains += 1;
            self.controller.as_ref().unwrap().drained();
        }
    }

    fn limit(&self) -> Option<usize> {
        self.controller
            .as_ref()
            .map(Controller::limit)
            .or_else(|| self.retirement.as_ref().map(|r| r.limit()))
            .or(self.cfg.admission.max_outstanding)
    }

    #[cfg(test)]
    fn admit(&mut self, conn: usize, req: Request) -> Result<()> {
        self.admit_frame(conn, req, &mut None)
    }

    fn admit_frame(&mut self, conn: usize, req: Request, received: &mut Option<u64>) -> Result<()> {
        let room = self.room(conn);
        if let Some(work) = self.screen(conn, req, received, room)? {
            self.queue.push_back(work);
            self.record_admission(conn);
            self.publish();
        }
        Ok(())
    }

    fn record_admission(&mut self, conn: usize) {
        self.conns[conn].outstanding += 1;
        self.stats.admitted += 1;
        self.stats.max_queued = self.stats.max_queued.max(self.queued());
        self.stats.max_outstanding = self.stats.max_outstanding.max(self.get_count());
    }

    fn screen(
        &mut self,
        conn: usize,
        req: Request,
        received: &mut Option<u64>,
        room: groups::Room,
    ) -> Result<Option<Waiting>> {
        self.stats.received += 1;
        let stream_room =
            room.stream != 0 && self.conns[conn].outstanding < self.cfg.per_connection;
        let limited = room.shared == Some(0);
        let capacity = stream_room && room.queue != 0 && !limited;
        let can_reject = !capacity
            && self.cfg.admission.reject_overload
            && stream_room
            && self.conns[conn].rejections == 0
            && self.fits(conn, HEADER);
        if limited && req.budget != 0 {
            self.stats.limited += 1;
            if let Some(controller) = &self.controller {
                controller.limited();
            }
            if let Some(r) = &mut self.retirement {
                r.limited();
            }
        }
        // Overload can be decided before queueing or taking a timestamp.
        // Keep the original zero-budget and overflowing-duration checks.
        if room.shared.is_some()
            && !capacity
            && !can_reject
            && req.budget > 0
            && (self.cfg.clock.admission_only() || req.budget <= u64::MAX / 2)
        {
            self.stats.untimed_drops += 1;
            self.stats.dropped_full += 1;
            return Ok(None);
        }
        let mut sampled = false;
        let (arrived, end, decision) = if self.cfg.clock.admission_only() {
            // The only opportunity to decline a short budget is before
            // enqueue. A forecast of zero disables this comparison.
            let mut arrival = 0;
            let decision = if req.budget == 0 {
                Decision::Expired
            } else if !capacity {
                Decision::Full
            } else if let Some(r) = &self.retirement {
                let start = r.idle().then(|| self.now());
                let r = self.retirement.as_mut().unwrap();
                if r.admit(req.budget, start) {
                    sampled = self.cfg.sample_audit && r.check_sample(self.stats.admitted);
                    if sampled {
                        r.totals.shared_probe_reads += u64::from(start.is_some());
                        self.stats.probe_starts += 1;
                    }
                    if sampled || self.cfg.residence_audit {
                        arrival = start.unwrap_or_else(|| self.now());
                    }
                    Decision::Proceed
                } else {
                    Decision::Infeasible
                }
            } else if req.budget <= room.expected_us {
                Decision::Infeasible
            } else {
                Decision::Proceed
            };
            (arrival, Deadline(0), decision)
        } else {
            let arrived = match self.cfg.clock {
                // Only share across frames from this one read. A stale admission
                // anchor shortens the budget. Never use it to decide expiry.
                Clock::Receive => *received.get_or_insert_with(|| self.now()),
                Clock::Sampled => self.controller.as_ref().unwrap().last_tick_us(),
                _ => self.now(),
            };
            let Some(end) = Deadline::new(arrived, req.budget) else {
                self.stats.framing_errors += 1;
                self.disconnect(conn)?;
                return Ok(None);
            };
            let decision = end.admit(arrived, capacity, self.cfg.wait_us, self.cfg.service_us);
            (arrived, end, decision)
        };
        let mut work = Waiting {
            conn,
            req,
            arrived,
            end,
            sampled,
        };
        match decision {
            Decision::Expired => self.stats.expired_on_arrival += 1,
            Decision::Full if can_reject => {
                self.stats.overload_replies += 1;
                self.conns[conn].outstanding += 1;
                self.allocate(work, Status::Rejected, None, None);
            }
            Decision::Full => self.stats.dropped_full += 1,
            Decision::Infeasible => {
                self.stats.infeasible += 1;
                if self.fits(conn, HEADER) {
                    self.conns[conn].outstanding += 1;
                    self.allocate(work, Status::Rejected, None, None);
                }
            }
            Decision::Proceed => {
                if self.cfg.clock == Clock::Hybrid {
                    work.sampled = self.controller.as_mut().unwrap().select_probe();
                    self.stats.probe_starts += u64::from(work.sampled);
                    if work.sampled || self.cfg.residence_audit {
                        work.arrived = self.now();
                    }
                }
                return Ok(Some(work));
            }
        }
        Ok(None)
    }

    fn fits(&self, conn: usize, bytes: usize) -> bool {
        self.outbound + bytes <= self.cfg.outbound
            && self.conns[conn].bytes + bytes <= self.cfg.outbound / 2
            && self.jobs.len() < self.cfg.pipes + self.cfg.queue
    }

    fn dispatch(&mut self) -> Result<()> {
        if self.cfg.server_batch != ServerBatch::Off {
            return self.dispatch_groups();
        }
        while let Some(&work) = self.queue.front() {
            let now = self.deadline_time();
            let can_start =
                now.is_none_or(|t| work.end.dispatch(t, self.cfg.service_us) == Decision::Proceed);
            if can_start && (self.reads >= self.cfg.depth || self.free.is_empty()) {
                break;
            }
            self.queue.pop_front();
            if let Some(slot) = self.lookup(work, now, can_start, None) {
                self.start_read(slot)?;
            }
        }
        Ok(())
    }

    // Return a slot only when the first file read is still to be issued.
    fn lookup(
        &mut self,
        work: Waiting,
        now: Option<u64>,
        can_start: bool,
        group: Option<usize>,
    ) -> Option<usize> {
        self.stats.dequeued += 1;
        if let Some(at) = now {
            let elapsed = at - work.arrived;
            self.stats.queue_us += elapsed;
            self.stats.max_queue_us = self.stats.max_queue_us.max(elapsed);
        }
        if !can_start {
            self.stats.dropped_dispatch += 1;
        } else {
            let record = work
                .req
                .key
                .and_then(|key| self.snapshot.index.get(&key).copied());
            if self.fits(work.conn, HEADER + record.map_or(0, |r| r.len as usize)) {
                let status = if record.is_some() {
                    Status::Hit
                } else {
                    Status::Miss
                };
                return self.allocate(work, status, record, group);
            }
            self.stats.dropped_full += 1;
        }
        self.conns[work.conn].outstanding -= 1;
        self.record_exit(work.arrived, work.sampled);
        self.check_drain();
        self.publish();
        None
    }

    fn allocate(
        &mut self,
        work: Waiting,
        status: Status,
        record: Option<Record>,
        group: Option<usize>,
    ) -> Option<usize> {
        let dispatched = if self.cfg.clock.service_timed() {
            self.now()
        } else {
            0
        };
        let record = record.unwrap_or(Record { offset: 0, len: 0 });
        let pipe = (record.len != 0).then(|| self.free.pop().unwrap());
        let bytes = HEADER + record.len as usize;
        let c = &mut self.conns[work.conn];
        if status == Status::Rejected {
            self.rejections += 1;
            c.rejections += 1;
        }
        let slot = self.jobs.insert(Job {
            conn: work.conn,
            group,
            end: work.end,
            arrived: work.arrived,
            sampled: work.sampled,
            dispatched,
            record,
            status,
            pipe,
            progress: Progress::default(),
        });
        if let Some(id) = group {
            self.groups.activate(id);
        }
        self.ring
            .start(slot, wire::header(work.req.id, status, record.len));
        c.bytes += bytes;
        self.outbound += bytes;
        self.stats.max_outbound = self.stats.max_outbound.max(self.outbound);
        self.stats.max_pipes = self.stats.max_pipes.max(self.cfg.pipes - self.free.len());
        self.stats.max_active = self.stats.max_active.max(self.jobs.len());
        if record.len == 0 {
            self.ready(slot);
            return None;
        }
        Some(slot)
    }

    fn start_read(&mut self, slot: usize) -> Result<()> {
        let job = &self.jobs[slot];
        if self.deadline_time().is_some_and(|t| !job.end.can_start(t)) {
            self.stats.dropped_dispatch += 1;
            return self.retire(slot);
        }
        let c = &mut self.conns[job.conn];
        let chain = self.cfg.linked
            && c.writer.is_none()
            && c.ready.is_empty()
            && job.record.len <= job.pipe.as_ref().unwrap().capacity;
        if chain {
            c.writer = Some(slot);
            self.stats.full_chains += 1;
        }
        self.issue(slot, true, chain)
    }

    fn issue(&mut self, slot: usize, read: bool, output: bool) -> Result<()> {
        let job = &self.jobs[slot];
        let fill = if read {
            self.reads += 1;
            self.stats.file_reads += 1;
            self.stats.max_reads = self.stats.max_reads.max(self.reads);
            (job.record.len - job.progress.sent).min(job.pipe.as_ref().unwrap().capacity)
        } else {
            0
        };
        let timer = self.timer();
        self.ring.submit_batch(
            slot,
            Transfer {
                file: self.snapshot.data.as_raw_fd(),
                socket: self.conns[job.conn].stream.as_raw_fd(),
                pipe: job.pipe.as_ref(),
                offset: job.record.offset + job.progress.sent as u64,
                fill,
                output,
                progress: &job.progress,
            },
        )?;
        if read {
            self.stats.fill_ns += Self::elapsed(timer);
        } else {
            self.stats.output_ns += Self::elapsed(timer);
        }
        self.stats.output_calls += u64::from(output);
        Ok(())
    }

    fn write_ready(&mut self, conn: usize) -> Result<()> {
        loop {
            let c = &self.conns[conn];
            if c.closed || c.blocked {
                return Ok(());
            }
            if c.writer.is_none() {
                self.conns[conn].writer = self.pop_ready(conn);
            }
            let Some(slot) = self.conns[conn].writer else {
                return Ok(());
            };
            if self.ring.busy(slot) {
                return Ok(());
            }
            let job = &self.jobs[slot];
            if job.progress.header == 0
                && self.deadline_time().is_some_and(|t| !job.end.can_start(t))
            {
                self.stats.dropped_output += 1;
                self.retire(slot)?;
                continue;
            }
            let refill = job.progress.buffered == 0 && job.progress.sent < job.record.len;
            if refill && self.reads >= self.cfg.depth {
                return Ok(());
            }
            let more = !refill && !self.conns[conn].ready.is_empty();
            if more && self.cfg.writes == Writes::Batch && self.write_batch(conn, slot)? {
                return Ok(());
            }
            self.issue(slot, refill, !refill)?;
            if !more || self.cfg.writes != Writes::Drain {
                return Ok(());
            }
            // A direct write is already complete. Advance this stream before
            // rotating, while retaining all ordinary error and expiry checks.
            let batch = self.ring.last_direct(slot);
            self.finish(slot, batch)?;
        }
    }

    // Only combine untouched complete frames that are ready *now*. Never
    // wait for another frame to arrive, or start one behind a partial write.
    fn write_batch(&mut self, conn: usize, first: usize) -> Result<bool> {
        let mut slices = [io::IoSlice::new(&[]); 32];
        let mut ids = [0; 32];
        let mut count = 0;
        let c = &self.conns[conn];
        let now = self.deadline_time();
        for slot in std::iter::once(first)
            .chain(
                c.ready
                    .iter()
                    .flat_map(|head| self.ready_run(head))
                    .copied(),
            )
            .take(slices.len())
        {
            let job = &self.jobs[slot];
            if job.progress.header != 0
                || job.progress.buffered != job.record.len
                || now.is_some_and(|t| !job.end.can_start(t))
            {
                break;
            }
            let len = HEADER + job.record.len as usize;
            slices[count] = io::IoSlice::new(self.ring.frame(slot, len));
            ids[count] = slot;
            count += 1;
        }
        if count < 2 {
            return Ok(false);
        }
        let start = self.timer();
        let result = loop {
            match (&c.stream).write_vectored(&slices[..count]) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                result => break result,
            }
        };
        self.stats.output_ns += Self::elapsed(start);
        self.stats.output_calls += 1;
        self.stats.grouped_calls += 1;
        let written = match result {
            Ok(n) if n > 0 => n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                self.conns[conn].blocked = true;
                return Ok(true);
            }
            Ok(_) | Err(_) => {
                self.stats.io_errors += 1;
                self.disconnect(conn)?;
                return Ok(true);
            }
        };
        self.record_batch(conn, &ids[..count], written);
        Ok(true)
    }

    // Publish completions only for touched slots. The last one owns the
    // stream until reaped, so a short write resumes at its exact offset.
    fn record_batch(&mut self, conn: usize, ids: &[usize], mut remaining: usize) {
        for &slot in ids {
            if remaining == 0 {
                break;
            }
            if slot != ids[0] {
                assert_eq!(self.pop_ready(conn), Some(slot));
                self.conns[conn].writer = Some(slot);
            }
            let len = HEADER + self.jobs[slot].record.len as usize;
            let sent = remaining.min(len);
            self.ring.sent(slot, len as u32, sent as u32);
            self.stats.grouped_frames += 1;
            remaining -= sent;
        }
        assert_eq!(remaining, 0);
    }

    fn complete(&mut self) -> Result<()> {
        while let Some((slot, batch)) = self.ring.reap()? {
            self.finish(slot, batch)?;
        }
        Ok(())
    }

    fn finish(&mut self, slot: usize, batch: Batch) -> Result<()> {
        if batch.reads_file() {
            self.reads -= 1;
        }
        let conn = self.jobs[slot].conn;
        if self.conns[conn].closed {
            return self.retire(slot);
        }
        match batch.apply(&mut self.jobs[slot].progress) {
            Err(err) => {
                self.stats.io_errors += 1;
                eprintln!("transfer failed on connection {conn}: {err}");
                self.retire(slot)?;
                self.disconnect(conn)?;
            }
            Ok(wait_writable) if wait_writable => self.conns[conn].blocked = true,
            Ok(_) if self.jobs[slot].finished() => {
                let job = &self.jobs[slot];
                self.stats.completed += 1;
                self.stats.rejected += u64::from(job.status == Status::Rejected);
                self.stats.hit_completions += u64::from(job.status == Status::Hit);
                if self.cfg.clock.service_timed() {
                    let now = self.now();
                    self.stats.completed_late += u64::from(!job.end.can_start(now));
                    if job.status != Status::Rejected {
                        self.stats.residence_us += now - job.arrived;
                    }
                    if job.status == Status::Hit {
                        self.stats.hit_service_us += now - job.dispatched;
                    }
                }
                self.retire(slot)?;
            }
            Ok(_) if self.conns[conn].writer != Some(slot) => self.ready(slot),
            Ok(_) => (),
        }
        Ok(())
    }

    fn retire(&mut self, slot: usize) -> Result<()> {
        assert!(!self.ring.busy(slot));
        let job = self.jobs.remove(slot);
        if let Some(id) = job.group {
            self.groups.retire(id);
        }
        let c = &mut self.conns[job.conn];
        if c.writer == Some(slot) {
            c.writer = None;
            c.blocked = false;
        }
        c.outstanding -= 1;
        if job.status == Status::Rejected {
            self.rejections -= 1;
            c.rejections -= 1;
        }
        let bytes = HEADER + job.record.len as usize;
        c.bytes -= bytes;
        self.outbound -= bytes;
        if job.status != Status::Rejected {
            self.record_exit(job.arrived, job.sampled);
            self.check_drain();
        }
        self.publish();
        if let Some(pipe) = job.pipe {
            let start = self.cfg.profile.then(Instant::now);
            let reusable = self.cfg.no_pipe_probe || pipe.empty()?;
            self.stats.probe_ns += Self::elapsed(start);
            if reusable {
                self.free.push(pipe);
            } else {
                self.stats.discarded_pipes += 1;
                drop(pipe);
                self.free.push(Pipe::new()?);
            }
        }
        Ok(())
    }

    fn disconnect(&mut self, conn: usize) -> Result<()> {
        let c = &mut self.conns[conn];
        if c.closed {
            return Ok(());
        }
        c.closed = true;
        let _ = c.stream.shutdown(Shutdown::Both);
        // Account for each canceled GET, even if many share one group.
        // Do not run a timing hook in the middle of retaining FIFO entries.
        let mut canceled = Vec::new();
        let mut abandon = |work: Waiting| {
            if work.sampled || self.cfg.residence_audit || self.retirement.is_some() {
                canceled.push((work.arrived, work.sampled));
            }
        };
        let prior = c.outstanding;
        self.queue.retain(|work| {
            if work.conn == conn {
                abandon(*work);
                c.outstanding -= 1;
            }
            work.conn != conn
        });
        c.outstanding -= self.groups.cancel(conn, abandon);
        if c.outstanding < prior {
            self.check_drain();
        }
        for (arrived, sampled) in canceled {
            self.record_exit(arrived, sampled);
        }
        self.publish();
        if let Some(slot) = self.conns[conn].writer
            && !self.ring.busy(slot)
        {
            self.retire(slot)?;
        }
        while let Some(slot) = self.pop_ready(conn) {
            self.retire(slot)?;
        }
        Ok(())
    }
    fn report(&self, kind: &str) {
        let (cpu_us, usage) = crate::net::usage();
        let mut stats = serde_json::json!(self.stats);
        if self.cfg.clock.admission_only() {
            for field in [
                "queue_us",
                "max_queue_us",
                "completed_late",
                "residence_us",
                "hit_service_us",
            ] {
                stats[field] = serde_json::Value::Null;
            }
        }
        println!(
            "{}",
            serde_json::json!({
                "kind": kind, "elapsed_us": self.start.filter(|_| !self.cfg.clock.admission_only()).map(|t| t.elapsed().as_micros()), "queued": self.queued(),
                "clock": self.cfg.clock, "queue_timed": !self.cfg.clock.admission_only(),
                "residence_audit": self.cfg.residence_audit,
                "sample_audit": self.cfg.sample_audit,
                "predict_budget": self.cfg.admission.predict_budget,
                "server_batch": self.cfg.server_batch, "server_batch_size": self.cfg.server_batch_size,
                "batch_audit": self.cfg.batch_audit,
                "groups": self.groups.stats, "queued_groups": self.groups.len(),
                "live_groups": self.groups.live(),
                "clock_reads": self.clock_reads.get(), "service_timed": self.cfg.clock.service_timed(),
                "controller": self.controller.as_ref().map(Controller::report)
                    .or_else(|| self.retirement.as_ref().map(|r| r.report())),
                "retirement": self.retirement.as_ref().map(|r| &r.totals),
                "limit": self.limit(), "outstanding": self.get_count(),
                "active": self.jobs.len(), "reads": self.reads, "outbound": self.outbound,
                "free_pipes": self.free.len(), "stats": stats, "cpu_us": cpu_us,
                "transfer": self.ring.counters, "usage": usage,
                "control_windows": self.controller.as_ref().map(|c| &c.history),
            })
        );
    }

    fn run(mut self) -> Result<Stats> {
        let mut fds = Vec::with_capacity(MAX_CONNECTIONS + 2);
        let mut order = Vec::with_capacity(MAX_CONNECTIONS);
        let mut next_trace = self.cfg.trace_ms;
        loop {
            fds.clear();
            order.clear();
            let listener = if self.accepting() {
                self.listener.as_raw_fd()
            } else {
                -1
            };
            fds.push(interest(listener, libc::POLLIN));
            fds.push(interest(self.ring.fd(), libc::POLLIN));
            let mut largest_peer = 0;
            for (id, c) in &self.conns {
                largest_peer = largest_peer.max(c.outstanding - c.rejections);
                if c.closed {
                    continue;
                }
                let flags = if c.blocked {
                    libc::POLLIN | libc::POLLOUT
                } else {
                    libc::POLLIN
                };
                fds.push(interest(c.stream.as_raw_fd(), flags));
                order.push(id);
            }
            if let Some(ctrl) = &self.controller {
                ctrl.largest_peer(largest_peer);
            }
            let timeout = if self.ring.has_local_completions() {
                0
            } else if self.queued() == 0 {
                25
            } else {
                1
            };
            self.stats.polls += 1;
            let start = self.timer();
            wait(&mut fds, timeout)?;
            self.stats.poll_ns += Self::elapsed(start);
            self.turn_us.set(None);
            self.complete()?;
            if self.cfg.admission.fair_share {
                self.contenders = order
                    .iter()
                    .zip(&fds[2..])
                    .filter(|(id, fd)| {
                        let c = &self.conns[**id];
                        !c.closed
                            && (c.outstanding > c.rejections || fd.revents & libc::POLLIN != 0)
                    })
                    .count()
                    .max(1);
            }
            // Rotate first access to a shared cap across streams.
            let first = if !order.is_empty() && self.limit().is_some() {
                self.stats.polls as usize % order.len()
            } else {
                0
            };
            for i in (first..order.len()).chain(0..first) {
                let id = order[i];
                let fd = &fds[2 + i];
                if self.conns[id].closed {
                    continue;
                }
                if fd.revents & libc::POLLOUT != 0 {
                    self.conns[id].blocked = false;
                }
                if fd.revents & (libc::POLLIN | libc::POLLERR | libc::POLLHUP) != 0 {
                    self.receive(id)?;
                }
            }
            if fds[0].revents != 0 {
                self.accept()?;
            }
            // Give continuations of partially sent frames first access to read slots.
            for &conn in &order {
                self.write_ready(conn)?;
            }
            self.dispatch()?;
            for &conn in &order {
                self.write_ready(conn)?;
            }
            let start = self.timer();
            self.ring.flush()?;
            self.stats.submit_ns += Self::elapsed(start);
            self.conns.retain(|_, c| !c.closed || c.outstanding > 0);
            if self.cfg.clients != 0 && self.accepted == self.cfg.clients && self.conns.is_empty() {
                ensure!(
                    self.queued() == 0
                        && self.groups.len() == 0
                        && self.groups.live() == 0
                        && self.jobs.is_empty()
                        && self.rejections == 0
                        && self.reads == 0
                        && self.outbound == 0
                        && self.free.len() == self.cfg.pipes,
                    "resource leak at shutdown"
                );
                if let Some(controller) = &mut self.controller {
                    controller.stop();
                }
                self.report("final");
                return Ok(self.stats);
            }
            if next_trace > 0 && self.accepted != 0 && self.now() / 1000 >= next_trace {
                self.report("sample");
                next_trace += self.cfg.trace_ms;
            }
        }
    }
}

#[cfg(test)]
mod live;
