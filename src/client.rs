//! A bounded-duration load generator. Each start is assigned to its original
//! time bin, even if it times out or completes during the next load step.
use std::{
    io::{self, Read, Write},
    net::{SocketAddr, TcpStream},
    os::fd::AsRawFd,
    sync::{Barrier, OnceLock},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use serde_json::json;

use crate::{
    fixture::pattern,
    net::{interest, wait},
    wire::{self, HEADER, Reply, Status},
};

mod adaptive;
mod pacing;
use adaptive::{Feedback, Pace, Window};
use pacing::{FRAME, LiveLimit, MAX_BATCH, Output, Queue};

#[derive(Args)]
pub struct Get {
    key: u64,
    #[arg(long, default_value = "127.0.0.1:7070")]
    addr: SocketAddr,
    #[arg(long, default_value_t = 100_000)]
    deadline_us: u64,
}

pub fn get(args: Get) -> Result<()> {
    let mut stream = TcpStream::connect(args.addr)?;
    stream.set_nodelay(true)?;
    let start = Instant::now();
    let deadline = Duration::from_micros(args.deadline_us);
    stream.write_all(&wire::query(1, args.deadline_us, args.key))?;
    let mut frame = Vec::new();
    let mut scratch = [0; 8192];
    while start.elapsed() < deadline {
        let remaining = deadline.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            break;
        }
        stream.set_read_timeout(Some(remaining))?;
        match stream.read(&mut scratch) {
            Ok(0) => bail!("connection closed before a complete reply"),
            Ok(n) => frame.extend_from_slice(&scratch[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                break;
            }
            Err(e) => return Err(e.into()),
        }
        let elapsed = start.elapsed();
        if elapsed >= deadline {
            break;
        }
        if let Some(reply) = wire::reply(&frame)? {
            ensure!(reply.id == 1, "unexpected response ID");
            if reply.status == Status::Hit {
                let mut expected = vec![0; reply.body.len()];
                pattern(args.key, &mut expected);
                ensure!(reply.body == expected, "incorrect record");
            }
            println!(
                "{:?} key={} bytes={} elapsed_us={}",
                reply.status,
                args.key,
                reply.body.len(),
                elapsed.as_micros()
            );
            return Ok(());
        }
    }
    println!("Timeout key={} (unknown outcome)", args.key);
    Ok(())
}

#[derive(Args, Debug)]
pub struct Bench {
    #[arg(long, default_value = "127.0.0.1:7070")]
    addr: SocketAddr,
    /// Maximum unexpired GETs per connection.
    #[arg(long, default_value_t = 16)]
    max_live: u64,
    /// Shared cap across all generators and connections.
    #[arg(long, default_value_t = 256)]
    max_live_total: usize,
    /// Fixed waiting GETs per connection (defaults to one batch capped by the NAK window).
    #[arg(long)]
    backlog: Option<usize>,
    /// Maximum GETs per write.
    #[arg(long, default_value_t = 16)]
    batch_size: usize,
    /// Maximum time to collect GETs, capped at half the oldest deadline.
    #[arg(long, default_value_t = 1000)]
    batch_wait_us: u64,
    #[arg(long, default_value_t = 4096)]
    records: u64,
    #[arg(long, default_value_t = 4096)]
    bytes: u32,
    /// Aggregate GETs/s for each successive phase.
    #[arg(long, value_delimiter = ',', required = true)]
    rates: Vec<u64>,
    #[arg(long, default_value_t = 8)]
    connections: usize,
    /// Synchronized load generators, dividing connections evenly.
    #[arg(long, default_value_t = 4)]
    generators: usize,
    #[arg(long, default_value_t = 1000)]
    phase_ms: u64,
    #[arg(long, default_value_t = 100)]
    sample_ms: u64,
    #[arg(long, default_value_t = 2000)]
    deadline_us: u64,
    /// Every Nth request misses. Zero disables misses.
    #[arg(long, default_value_t = 20)]
    miss_every: u64,
    #[arg(long, default_value_t = 42)]
    seed: u64,
}

const MS: u64 = 1_000_000;
const SEC: u64 = 1_000_000_000;
const MAX_ATTEMPTS: usize = 10_000_000;

impl Bench {
    fn queue_capacity(&self, window: u64) -> usize {
        self.backlog.unwrap_or(self.batch_size.min(window as usize))
    }

    fn validate_pacing(&self) -> Result<()> {
        ensure!(
            (2..=MAX_BATCH).contains(&self.batch_size),
            "batch-size must be 2..{MAX_BATCH}"
        );
        ensure!(
            self.backlog
                .is_none_or(|n| (self.batch_size..=4096).contains(&n)),
            "backlog must be at least batch-size and at most 4096"
        );
        ensure!(
            self.max_live >= 2 && self.max_live_total > 0 && self.batch_wait_us > 0,
            "max-live must be at least 2, max-live-total and batch-wait-us must be positive"
        );
        Ok(())
    }

    fn key(&self, id: u64) -> u64 {
        if self.miss_every > 0 && id.is_multiple_of(self.miss_every) {
            return self.records;
        }
        // SplitMix64 gives the same workload for each replay, independent of
        // completion order. Keep integer keys and the miss pattern reproducible.
        let mut x = id.wrapping_add(self.seed).wrapping_mul(0x9e3779b97f4a7c15);
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
        x ^= x >> 31;
        (x ^ (x >> 31)) % self.records
    }
}

struct Peer {
    stream: TcpStream,
    input: Vec<u8>,
    window: Window,
    outstanding: u64,
    // Unlike the deadline window, this slot is only freed by an actual reply.
    owed: u64,
    queue: Queue,
    last_start: Option<u64>,
    output: Output,
}

impl Peer {
    fn new(stream: TcpStream, max_live: u64) -> Self {
        Self {
            stream,
            input: Vec::with_capacity(65_536),
            window: Window::new(max_live),
            outstanding: 0,
            owed: 0,
            queue: Queue::default(),
            last_start: None,
            output: Output::default(),
        }
    }

    fn room(&self, pace: Pace) -> usize {
        // Shrinking the limit never revokes a live slot.
        pace.live
            .saturating_sub(self.outstanding)
            .min(pace.batch as u64) as usize
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Outcome {
    Waiting,
    Pending,
    Limited,
    Unsent,
    Timeout,
    Late,
    Hit,
    Miss,
    Rejected,
}

struct Attempt {
    start: u64,
    lag: u64,
    queue_ns: Option<u64>,
    latency: u64,
    conn: usize,
    outcome: Outcome,
}

#[derive(Default)]
struct Counts {
    offered: u64,
    limited: u64,
    hits: u64,
    misses: u64,
    rejected: u64,
    unsent: u64,
    late: u64,
    latency: Vec<u64>,
    lag: Vec<u64>,
    queued: Vec<u64>,
    queue_expired: u64,
}

fn quantile(sorted: &[u64], thousandths: usize) -> Option<f64> {
    let rank = (sorted.len() * thousandths).div_ceil(1000);
    sorted.get(rank.checked_sub(1)?).map(|v| *v as f64 / 1000.0)
}

impl Counts {
    fn record(&mut self, a: &Attempt) {
        self.offered += 1;
        if let Some(wait) = a.queue_ns {
            self.queued.push(wait);
            self.queue_expired += u64::from(a.outcome == Outcome::Unsent);
        }
        if !matches!(a.outcome, Outcome::Limited | Outcome::Unsent) {
            self.lag.push(a.lag);
        }
        match a.outcome {
            Outcome::Limited => self.limited += 1,
            Outcome::Unsent => self.unsent += 1,
            Outcome::Timeout => (),
            Outcome::Late => self.late += 1,
            Outcome::Rejected => self.rejected += 1,
            Outcome::Hit | Outcome::Miss => {
                self.latency.push(a.latency);
                if a.outcome == Outcome::Hit {
                    self.hits += 1
                } else {
                    self.misses += 1
                }
            }
            Outcome::Pending | Outcome::Waiting => panic!("unresolved request"),
        }
    }

    fn report(mut self, cfg: &Bench, phase: usize, start_ms: u64, duration_ms: u64, kind: &str) {
        self.latency.sort_unstable();
        self.lag.sort_unstable();
        self.queued.sort_unstable();
        let good = self.hits + self.misses;
        let timeouts = self.offered - good - self.rejected - self.limited;
        let load = cfg.rates[phase];
        let row = json!({
            "kind": kind, "phase": phase, "load": load, "start_ms": start_ms, "ms": duration_ms,
            "offered": self.offered, "sent": self.offered - self.unsent - self.limited,
            "limited": self.limited,
            "queued": self.queued.len(), "queue_expired": self.queue_expired,
            "queue_ns": self.queued.iter().sum::<u64>(), "queue_p99_us": quantile(&self.queued,990),
            "unsent": self.unsent, "hits": self.hits, "misses": self.misses,
            "rejected": self.rejected, "timeouts": timeouts, "late": self.late,
            "goodput": good as f64 * 1000.0 / duration_ms as f64,
            "useful_bytes": self.hits * cfg.bytes as u64,
            "p50_us": quantile(&self.latency,500), "p99_us": quantile(&self.latency,990),
            "p999_us": quantile(&self.latency,999), "lag_p99_us": quantile(&self.lag,990),
        });
        println!("{row}");
    }
}

// Timed-out IDs stay available for validation of late replies, but no longer
// consume a concurrency slot. One fixed deadline means expiry order is FIFO.
struct Client<'a> {
    cfg: &'a Bench,
    shard: usize,
    peers: Vec<Peer>,
    attempts: Vec<Attempt>,
    first_live: usize,
    limit: &'a LiveLimit,
    feedback: Feedback,
    waiting: usize,
    partial: usize,
    peak_waiting: usize,
    rotate: usize,
    pending: usize,
    unanswered: usize,
    peak_unanswered: usize,
    peak_live_per_stream: u64,
    verified_hits: u64,
    verified_misses: u64,
    deadline: u64,
    start: Instant,
    expected: Vec<u8>,
}

impl<'a> Client<'a> {
    fn new(cfg: &'a Bench, shard: usize, capacity: usize, limit: &'a LiveLimit) -> Self {
        Self {
            cfg,
            shard,
            peers: Vec::new(),
            attempts: Vec::with_capacity(capacity),
            first_live: 0,
            limit,
            feedback: Feedback::new(cfg),
            waiting: 0,
            partial: 0,
            peak_waiting: 0,
            rotate: 0,
            pending: 0,
            unanswered: 0,
            peak_unanswered: 0,
            peak_live_per_stream: 0,
            verified_hits: 0,
            verified_misses: 0,
            deadline: cfg.deadline_us * 1000,
            start: Instant::now(),
            expected: vec![0; cfg.bytes as usize],
        }
    }

    fn now(&self) -> u64 {
        self.start.elapsed().as_nanos() as u64
    }

    fn offer(&mut self, conn: usize, start: u64) -> Result<()> {
        let index = self.attempts.len();
        ensure!(
            index < MAX_ATTEMPTS,
            "split the experiment into smaller runs"
        );
        let now = self.now();
        let age = now - start;
        self.attempts.push(Attempt {
            start,
            conn,
            lag: age,
            queue_ns: None,
            latency: 0,
            outcome: Outcome::Unsent,
        });
        if self.deadline.saturating_sub(age) < 1000 {
            return Ok(());
        }
        let p = &mut self.peers[conn];
        // After a cut, keep queued IDs and let them drain. Avoid building
        // up many windows of waiting work on a congested connection.
        let capacity = self.cfg.queue_capacity(p.window.limit);
        let sparse = p
            .last_start
            .replace(start)
            .is_some_and(|previous| start - previous >= adaptive::IDLE_NS);
        let pace = p.window.pace(self.feedback.pace);
        let room = p.room(pace);
        let blocked = room == 0 || p.output.pending() || self.limit.full();
        if p.queue.ids.len() >= capacity {
            self.attempts[index].outcome = Outcome::Limited;
            return Ok(());
        }
        // A direct send uses the same framing and credit path as a refill.
        // Only attempts left in the FIFO after this turn count as queued.
        self.attempts[index].outcome = Outcome::Waiting;
        p.queue.ids.push_back(index);
        self.waiting += 1;
        let first = p.queue.ids[0];
        if !blocked
            && (sparse
                || p.queue.should_flush(
                    self.cfg,
                    now - self.attempts[first].start,
                    pace.batch,
                    room,
                ))
        {
            self.flush(conn, Some(now))?;
        }
        if self.attempts[index].outcome == Outcome::Waiting {
            self.attempts[index].queue_ns = Some(0);
            self.peak_waiting = self.peak_waiting.max(self.peers[conn].queue.ids.len());
        }
        Ok(())
    }

    fn flush(&mut self, conn: usize, mut arrival: Option<u64>) -> Result<()> {
        let cfg = self.cfg;
        let p = &mut self.peers[conn];
        debug_assert!(!p.output.pending());
        let id_for = |i: usize| (i * cfg.generators + self.shard + 1) as u64;
        let pace = p.window.pace(self.feedback.pace);
        while !p.queue.ids.is_empty() {
            let room = p.room(pace).min(p.queue.ids.len());
            if room == 0 {
                break;
            }
            let now = arrival
                .take()
                .unwrap_or_else(|| self.start.elapsed().as_nanos() as u64);
            // The budget of each untouched frame is recalculated on every
            // attempt. All deadlines have the same duration and are FIFO.
            while let Some(&i) = p.queue.ids.front() {
                if self.deadline.saturating_sub(now - self.attempts[i].start) >= 1000 {
                    break;
                }
                p.queue.pop();
                self.waiting -= 1;
                self.attempts[i].depart(now, Outcome::Unsent);
            }
            if p.queue.ids.is_empty() {
                break;
            }
            let reserved = self.limit.reserve(room.min(p.queue.ids.len()));
            if reserved == 0 {
                break;
            }
            let mut frames = [[0; FRAME]; MAX_BATCH];
            let data = &mut frames[..reserved];
            for (out, &i) in data.iter_mut().zip(&p.queue.ids) {
                let id = id_for(i);
                let key = cfg.key(id);
                let us = (self.deadline - (now - self.attempts[i].start)) / 1000;
                *out = wire::query(id, us, key);
            }
            let result = p.output.send(&mut p.stream, data.as_flattened());
            self.limit
                .release(reserved - result.as_ref().copied().unwrap_or(0));
            let started = result?;
            self.feedback.written(started);
            if started > 0 {
                p.window.sent(id_for(p.queue.ids[started - 1]));
            }
            for _ in 0..started {
                let i = p.queue.pop();
                self.attempts[i].depart(now, Outcome::Pending);
                self.feedback.events.queue_ns += self.attempts[i].queue_ns.unwrap_or(0);
            }
            self.waiting -= started;
            self.partial += usize::from(p.output.pending());
            self.unanswered += started;
            self.peak_unanswered = self.peak_unanswered.max(self.unanswered);
            p.outstanding += started as u64;
            self.peak_live_per_stream = self.peak_live_per_stream.max(p.outstanding);
            p.owed += started as u64;
            self.pending += started;
            if started < reserved || p.output.pending() {
                break;
            }
        }
        Ok(())
    }

    fn refill(&mut self, now: u64, ending: bool) -> Result<()> {
        if self.waiting == 0 && self.partial == 0 {
            return Ok(());
        }
        for offset in 0..self.peers.len() {
            let conn = (self.rotate + offset) % self.peers.len();
            let p = &mut self.peers[conn];
            if p.output.pending() {
                p.output.finish(&mut p.stream)?;
                if p.output.pending() {
                    continue;
                }
                self.partial -= 1;
            }
            let Some(&i) = p.queue.ids.front() else {
                continue;
            };
            let pace = p.window.pace(self.feedback.pace);
            let room = p.room(pace);
            if room == 0 || self.limit.full() {
                continue;
            }
            if ending
                || p.last_start
                    .is_some_and(|last| now - last >= adaptive::IDLE_NS)
                || p.queue
                    .should_flush(self.cfg, now - self.attempts[i].start, pace.batch, room)
            {
                self.flush(conn, None)?;
            }
        }
        self.rotate = (self.rotate + 1) % self.peers.len();
        Ok(())
    }

    fn expire(&mut self, now: u64) {
        let before = self.pending;
        while let Some(a) = self.attempts.get_mut(self.first_live) {
            if matches!(a.outcome, Outcome::Pending | Outcome::Waiting) {
                if now - a.start < self.deadline {
                    break;
                }
                let p = &mut self.peers[a.conn];
                if a.outcome == Outcome::Waiting {
                    assert_eq!(p.queue.pop(), self.first_live);
                    self.waiting -= 1;
                    a.depart(now, Outcome::Unsent);
                } else {
                    p.outstanding -= 1;
                    self.pending -= 1;
                    a.outcome = Outcome::Timeout;
                }
            }
            self.first_live += 1;
        }
        self.limit.release(before - self.pending);
    }

    fn receive(&mut self, conn: usize, scratch: &mut [u8]) -> Result<bool> {
        let peer = &mut self.peers[conn];
        let n = match peer.stream.read(scratch) {
            Ok(0) => bail!("connection closed during benchmark"),
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        let now = self.start.elapsed().as_nanos() as u64;
        peer.input.extend_from_slice(&scratch[..n]);
        let mut pos = 0;
        let before = self.pending;
        while let Some(reply) = wire::reply(&peer.input[pos..])? {
            pos += HEADER + reply.body.len();
            let id = reply.id;
            ensure!(
                id > 0 && (id - 1) as usize % self.cfg.generators == self.shard,
                "response on wrong generator or ID zero"
            );
            let a = self
                .attempts
                .get_mut((id - 1) as usize / self.cfg.generators)
                .context("unknown response ID")?;
            ensure!(conn == a.conn, "response on wrong connection");
            verify(self.cfg, &reply, &mut self.expected)
                .with_context(|| format!("incorrect reply for request {id}"))?;
            self.verified_hits += u64::from(reply.status == Status::Hit);
            self.verified_misses += u64::from(reply.status == Status::Miss);
            if a.finish(now, self.deadline, reply.status)? {
                peer.outstanding -= 1;
                self.pending -= 1;
            }
            if reply.status == Status::Rejected {
                // Even a late NAK conveys pressure. Only finish() can release
                // a live slot, and a late reply never earns growth credit.
                peer.window.nak(id, self.feedback.pace);
                self.feedback.events.naks += 1;
            } else if matches!(a.outcome, Outcome::Hit | Outcome::Miss) {
                peer.window.success(id);
                self.feedback.events.good += 1;
            }
            peer.owed -= 1;
            self.unanswered -= 1;
        }
        peer.input.drain(..pos);
        self.limit.release(before - self.pending);
        Ok(peer.owed > 0)
    }

    fn run(&mut self, ready: &Barrier, epoch: &OnceLock<Instant>) -> Result<()> {
        let cfg = self.cfg;
        let loads = &cfg.rates;
        let phase_ns = cfg.phase_ms * MS;
        let duration = phase_ns * loads.len() as u64;
        let mut fds: Vec<_> = self
            .peers
            .iter()
            .map(|peer| interest(peer.stream.as_raw_fd(), libc::POLLIN))
            .collect();
        let mut scratch = vec![0; 65536];
        let mut phase = 0;
        let mut in_phase = self.shard as u64;
        let mut drain_start = None;
        ready.wait();
        self.start = *epoch.get_or_init(Instant::now);
        loop {
            let now = self.now();
            if now < duration {
                self.feedback.tick(cfg, now, self.attempts.len());
            }
            self.expire(now);
            self.refill(now, now >= duration)?;
            // Limit catch-up bursts so responses also get polled when behind.
            for _ in 0..64 {
                let Some(rate) = loads.get(phase) else { break };
                let delta = in_phase * SEC / rate;
                if delta >= phase_ns {
                    phase += 1;
                    in_phase = self.shard as u64;
                    continue;
                }
                let scheduled = phase as u64 * phase_ns + delta;
                if scheduled > now {
                    break;
                }
                self.offer(self.attempts.len() % self.peers.len(), scheduled)?;
                in_phase += cfg.generators as u64;
            }
            if now >= duration && self.partial > 0 {
                ensure!(
                    now - duration < 10 * SEC,
                    "stalled partial request after 10 s"
                );
            }
            if now >= duration
                && phase >= loads.len()
                && self.pending == 0
                && self.waiting == 0
                && self.partial == 0
            {
                // Give late frames a brief chance to arrive.
                let end = *drain_start.get_or_insert(now);
                if self.unanswered == 0 || now - end >= 20 * MS {
                    break;
                }
            }
            // Poll continuously on a dedicated load-generator CPU so the
            // refill timer is not rounded to a millisecond under silence.
            let timeout = i32::from(drain_start.is_some());
            wait(&mut fds, timeout)?;
            for (conn, fd) in fds.iter().enumerate() {
                if fd.revents != 0 {
                    // A single TCP read can release many live slots. Drain
                    // ready replies before the next pass refills the FIFO.
                    while self.receive(conn, &mut scratch)? {}
                }
            }
        }
        Ok(())
    }

    fn report(clients: &[Self]) {
        let cfg = clients[0].cfg;
        let mut streams: Vec<_> = clients
            .iter()
            .map(|c| c.attempts.iter().peekable())
            .collect();
        let bins = cfg.phase_ms / cfg.sample_ms;
        for phase in 0..cfg.rates.len() {
            let mut total = Counts::default();
            let start = phase as u64 * cfg.phase_ms;
            for i in 0..bins {
                let ms = start + i * cfg.sample_ms;
                let mut sample = Counts::default();
                for iter in &mut streams {
                    while let Some(a) = iter.next_if(|a| a.start < (ms + cfg.sample_ms) * MS) {
                        sample.record(a);
                        total.record(a);
                    }
                }
                sample.report(cfg, phase, ms, cfg.sample_ms, "sample");
            }
            total.report(cfg, phase, start, cfg.phase_ms, "phase");
        }
        assert!(streams.iter_mut().all(|s| s.next().is_none()));
    }
}

impl Attempt {
    fn depart(&mut self, now: u64, outcome: Outcome) {
        debug_assert_eq!(self.outcome, Outcome::Waiting);
        let age = now - self.start;
        if let Some(wait) = &mut self.queue_ns {
            *wait = age - self.lag;
        }
        self.lag = age;
        self.outcome = outcome;
    }

    // Returns true exactly when the received frame releases a window slot.
    fn finish(&mut self, now: u64, deadline: u64, status: Status) -> Result<bool> {
        let was_live = self.outcome == Outcome::Pending;
        ensure!(
            was_live || self.outcome == Outcome::Timeout,
            "duplicate or unsent ID"
        );
        self.latency = now - self.start;
        self.outcome = if !was_live || self.latency >= deadline {
            Outcome::Late
        } else {
            match status {
                Status::Hit => Outcome::Hit,
                Status::Miss => Outcome::Miss,
                Status::Rejected => Outcome::Rejected,
            }
        };
        Ok(was_live)
    }
}

fn verify(cfg: &Bench, reply: &Reply<'_>, expected: &mut [u8]) -> Result<()> {
    let key = cfg.key(reply.id);
    match reply.status {
        Status::Rejected => (),
        Status::Miss => ensure!(key >= cfg.records, "false miss"),
        Status::Hit => {
            ensure!(key < cfg.records, "false hit");
            pattern(key, expected);
            ensure!(reply.body == expected, "incorrect payload or length");
        }
    }
    Ok(())
}

pub fn bench(cfg: Bench) -> Result<()> {
    cfg.validate_pacing()?;
    ensure!(
        (1..=128).contains(&cfg.connections) && cfg.records > 0 && cfg.bytes <= wire::MAX_BODY,
        "invalid workload dimensions"
    );
    ensure!(
        (1..=60_000_000).contains(&cfg.deadline_us),
        "invalid deadline"
    );
    ensure!(
        (1..=60_000).contains(&cfg.phase_ms)
            && cfg.sample_ms > 0
            && cfg.phase_ms.is_multiple_of(cfg.sample_ms),
        "phase-ms must be a multiple of sample-ms"
    );
    ensure!(
        cfg.rates.len() <= 1000 && cfg.rates.iter().all(|r| (1..=10_000_000).contains(r)),
        "invalid load schedule"
    );
    ensure!(
        cfg.generators > 0 && cfg.connections.is_multiple_of(cfg.generators),
        "generators must evenly divide connections"
    );
    let mut starts = 0usize;
    for rate in &cfg.rates {
        let count = (rate * cfg.phase_ms).div_ceil(1000) as usize;
        ensure!(
            count.is_multiple_of(cfg.generators),
            "the number of starts per phase must divide evenly across generators"
        );
        starts += count;
    }
    ensure!(
        starts <= MAX_ATTEMPTS,
        "split the experiment into smaller runs"
    );
    // Assign streams round-robin. Global ID i+1 always goes to stream
    // i % connections and has the same key and start time for any shard count.
    let limit = LiveLimit::new(cfg.max_live_total);
    let mut clients: Vec<_> = (0..cfg.generators)
        .map(|shard| Client::new(&cfg, shard, starts / cfg.generators, &limit))
        .collect();
    for i in 0..cfg.connections {
        let stream = TcpStream::connect(cfg.addr)?;
        stream.set_nonblocking(true)?;
        stream.set_nodelay(true)?;
        let mut peer = Peer::new(stream, cfg.max_live);
        peer.queue.ids.reserve(cfg.queue_capacity(cfg.max_live));
        clients[i % cfg.generators].peers.push(peer);
    }
    let ready = Barrier::new(cfg.generators);
    let epoch = OnceLock::new();
    if cfg.generators == 1 {
        clients[0].run(&ready, &epoch)?;
    } else {
        thread::scope(|scope| -> Result<()> {
            let workers: Vec<_> = clients
                .iter_mut()
                .map(|client| scope.spawn(|| client.run(&ready, &epoch)))
                .collect();
            for worker in workers {
                worker
                    .join()
                    .map_err(|_| anyhow::anyhow!("generator panicked"))??;
            }
            Ok(())
        })?;
    }
    let mut outputs = Vec::with_capacity(cfg.connections);
    let mut windows = Vec::with_capacity(cfg.connections);
    for client in &mut clients {
        for peer in client.peers.drain(..) {
            ensure!(
                peer.queue.ids.is_empty() && !peer.output.pending() && peer.outstanding == 0,
                "unresolved outgoing requests"
            );
            outputs.push(peer.output);
            windows.push(peer.window);
        }
    }
    let report = json!({"kind":"client", "cpu_us":crate::net::cpu_us(),
               "elapsed_us": clients[0].now()/1000,
               "sum_worker_peaks": clients.iter().map(|c| c.peak_unanswered).sum::<usize>(),
               "peak_live_total": limit.peak_after_drain(),
               "peak_waiting_per_stream": clients.iter().map(|c| c.peak_waiting).max(),
               "request_writes": outputs.iter().map(|o| o.writes).sum::<usize>(),
               "group_writes": outputs.iter().map(|o| o.groups).sum::<usize>(),
               "grouped_gets": outputs.iter().map(|o| o.grouped).sum::<usize>(),
               "largest_write_gets": outputs.iter().map(|o| o.largest).max(),
               "partial_writes": outputs.iter().map(|o| o.partial).sum::<usize>(),
               "blocked_writes": outputs.iter().map(|o| o.blocked).sum::<usize>(),
               "peak_live_per_stream": clients.iter().map(|c| c.peak_live_per_stream).max(),
               "naks": windows.iter().map(|w| w.naks).sum::<u64>(),
               "window_cuts": windows.iter().map(|w| w.cuts).sum::<u64>(),
               "window_increases": windows.iter().map(|w| w.increases).sum::<u64>(),
               "final_min_window": windows.iter().map(|w| w.limit).min(),
               "verified_hits": clients.iter().map(|c| c.verified_hits).sum::<u64>(),
               "verified_misses": clients.iter().map(|c| c.verified_misses).sum::<u64>(),
               "unanswered": clients.iter().map(|c| c.unanswered).sum::<usize>()});
    println!("{report}");
    Client::report(&clients);
    Ok(())
}

#[cfg(test)]
mod tests;
