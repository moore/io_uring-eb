//! A rate-capped, window-limited generator. Each GET belongs to the time
//! bin of the write that started it, even if it finishes in another phase.
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap},
    io::{self, Read, Write},
    net::{SocketAddr, TcpStream},
    sync::{Barrier, OnceLock},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use serde_json::json;

use crate::{
    fixture::pattern,
    net::{Interest, MAX_CONNECTIONS, Reactor},
    wire::{self, HEADER, Reply, Status},
};

mod adaptive;
mod pacing;
use adaptive::{Latency, Window};
use pacing::{FRAME, LiveLimit, MAX_BATCH, Output, Pacer, Schedule};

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
    /// Maximum unexpired GETs per virtual client.
    #[arg(long, default_value_t = 16)]
    max_live: u64,
    /// Optional shared benchmark cap. Omit to let clients operate independently.
    #[arg(long)]
    max_live_total: Option<usize>,
    /// Maximum GETs from one client per write.
    #[arg(long, default_value_t = 16)]
    batch_size: usize,
    #[arg(long, default_value_t = 4096)]
    records: u64,
    #[arg(long, default_value_t = 4096)]
    bytes: u32,
    /// Aggregate GETs/s ceiling per phase. A full window pauses generation.
    #[arg(long, value_delimiter = ',', required = true)]
    rates: Vec<u64>,
    /// Independent virtual clients, each using one persistent TCP connection.
    #[arg(long, default_value_t = 8)]
    connections: usize,
    /// Threads multiplexing virtual clients. Does not affect client pacing.
    #[arg(long, default_value_t = 4)]
    generators: usize,
    #[arg(long, default_value_t = 1000)]
    phase_ms: u64,
    #[arg(long, default_value_t = 100)]
    sample_ms: u64,
    /// Total submission budget in microseconds, including congestion pacing.
    #[arg(long, default_value_t = 2000)]
    deadline_us: u64,
    /// Every Nth GET per client misses, staggered by client. Zero disables misses.
    #[arg(long, default_value_t = 20)]
    miss_every: u64,
    #[arg(long, default_value_t = 42)]
    seed: u64,
}

const MS: u64 = 1_000_000;
const SEC: u64 = 1_000_000_000;
const MAX_ATTEMPTS: usize = 10_000_000;

impl Bench {
    fn starts(&self, phase: usize) -> usize {
        (self.rates[phase] * self.phase_ms).div_ceil(1000) as usize
    }

    fn live_cap(&self) -> usize {
        self.max_live_total.unwrap_or(usize::MAX)
    }

    fn validate_pacing(&self) -> Result<()> {
        ensure!(
            (1..=MAX_BATCH).contains(&self.batch_size),
            "batch-size must be 1..{MAX_BATCH}"
        );
        ensure!(
            self.max_live > 0 && self.max_live_total != Some(0),
            "max-live and max-live-total must be positive"
        );
        Ok(())
    }

    fn key(&self, client: usize, ordinal: usize) -> u64 {
        // The sender may share a worker with thousands of other clients.
        // Neither its key sequence nor its miss ratio depends on their pace.
        let sequence = ordinal as u64 + 1;
        if self.miss_every > 0 && (sequence + client as u64).is_multiple_of(self.miss_every) {
            return self.records;
        }
        let id = ((client as u64) << 32) | sequence;
        mix(id.wrapping_add(self.seed)) % self.records
    }
}

fn mix(value: u64) -> u64 {
    let mut x = value.wrapping_mul(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^= x >> 31;
    x ^ (x >> 31)
}

// A virtual client owns its in-flight budget, congestion feedback and output.
struct Peer {
    index: usize,
    stream: TcpStream,
    send_mss: usize,
    input: Vec<u8>,
    window: Window,
    latency: Latency,
    outstanding: u64,
    // Unlike the deadline window, this slot is only freed by an actual reply.
    owed: u64,
    output: Output,
    writable: bool,
}

impl Peer {
    fn new(stream: TcpStream, cfg: &Bench, index: usize) -> Result<Self> {
        let send_mss = socket2::SockRef::from(&stream).tcp_mss()? as usize;
        let first_write = Pacer::width(cfg, 0).min((send_mss / FRAME).max(1));
        Ok(Self {
            index,
            stream,
            send_mss,
            input: Vec::new(),
            window: Window::new(
                cfg.max_live,
                first_write,
                mix(cfg.seed.wrapping_add(index as u64)),
            ),
            latency: Latency::default(),
            outstanding: 0,
            owed: 0,
            output: Output::default(),
            writable: true,
        })
    }

    // Quote the total delay from a hypothetical submission now. This is
    // a read-only query. It neither reserves a slot nor starts a deadline.
    fn estimate_ns(&self, now: u64) -> u64 {
        self.latency.estimate(now, self.window.earliest)
    }

    // The initial send MSS is a sizing hint. TCP can still merge or split
    // writes, and the path can change after the connection is established.
    fn width(&self, target: usize) -> usize {
        target
            .min((self.send_mss / FRAME).max(1))
            .min(self.window.limit as usize)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Outcome {
    Pending,
    Timeout,
    Late(Status),
    Hit,
    Miss,
    Rejected,
}

struct Attempt {
    start: u64,
    paced_ns: u64,
    latency: u64,
    conn: usize,
    ordinal: u32,
    outcome: Outcome,
}

#[derive(Default)]
struct Local {
    rejected: usize,
    // Subset where the known pause alone still left enough budget.
    rtt_rejected: usize,
}

#[derive(Default)]
struct Counts {
    local: Local,
    paced_gets: u64,
    paced_ns: u64,
    wire_answers: Vec<u64>,
    hits: u64,
    misses: u64,
    rejected: u64,
    unanswered: u64,
    late_naks: u64,
    latency: Vec<u64>,
    late_answers: Vec<u64>,
    nak_latency: Vec<u64>,
}

fn quantile(sorted: &[u64], thousandths: usize) -> Option<f64> {
    let rank = (sorted.len() * thousandths).div_ceil(1000);
    sorted.get(rank.checked_sub(1)?).map(|v| *v as f64 / 1000.0)
}

impl Counts {
    fn record(&mut self, a: &Attempt) {
        self.paced_gets += u64::from(a.paced_ns != 0);
        self.paced_ns += a.paced_ns;
        if matches!(
            a.outcome,
            Outcome::Hit | Outcome::Miss | Outcome::Late(Status::Hit | Status::Miss)
        ) {
            self.wire_answers.push(a.latency - a.paced_ns);
        }
        match a.outcome {
            Outcome::Timeout => self.unanswered += 1,
            Outcome::Late(Status::Rejected) => {
                self.nak_latency.push(a.latency);
                self.late_naks += 1;
            }
            Outcome::Late(_) => self.late_answers.push(a.latency),
            Outcome::Rejected => {
                self.nak_latency.push(a.latency);
                self.rejected += 1;
            }
            Outcome::Hit | Outcome::Miss => {
                self.latency.push(a.latency);
                if a.outcome == Outcome::Hit {
                    self.hits += 1
                } else {
                    self.misses += 1
                }
            }
            Outcome::Pending => panic!("unresolved request"),
        }
    }

    fn report(mut self, cfg: &Bench, phase: usize, start_ms: u64, wait_ns: Option<u64>) {
        let (kind, duration_ms) = if wait_ns.is_some() {
            ("phase", cfg.phase_ms)
        } else {
            ("sample", cfg.sample_ms)
        };
        self.latency.sort_unstable();
        self.wire_answers.sort_unstable();
        self.nak_latency.sort_unstable();
        let good = self.hits + self.misses;
        let late = self.late_answers.len() as u64 + self.late_naks;
        let timeouts = late + self.unanswered;
        let sent = good + self.rejected + timeouts;
        let load = cfg.rates[phase];
        let offset = start_ms - phase as u64 * cfg.phase_ms;
        let target = |ms: u64| (ms * load).div_ceil(1000);
        let mut row = json!({
            "kind": kind, "phase": phase, "load": load, "start_ms": start_ms, "ms": duration_ms,
            "target": target(offset + duration_ms) - target(offset),
            "local_rejected": self.local.rejected, "rtt_rejected": self.local.rtt_rejected,
            "paced_gets": self.paced_gets, "pacing_ns": self.paced_ns,
            "wire_answer_p99_us": quantile(&self.wire_answers,990),
            "sent": sent, "send_rate": sent as f64 * 1000.0 / duration_ms as f64,
            "hits": self.hits, "misses": self.misses, "rejected": self.rejected,
            "timeouts": timeouts, "late": late, "late_naks": self.late_naks,
            "unanswered": self.unanswered,
            "goodput": good as f64 * 1000.0 / duration_ms as f64,
            "useful_bytes": self.hits * cfg.bytes as u64,
            "p50_us": quantile(&self.latency,500), "p99_us": quantile(&self.latency,990),
            "p999_us": quantile(&self.latency,999),
            "nak_p50_us": quantile(&self.nak_latency,500),
            "nak_p99_us": quantile(&self.nak_latency,990),
        });
        // The deadline censors timely percentiles. Include every verified
        // answer, even a late one, in a second p99. NAKs are never answers.
        if !self.late_answers.is_empty() {
            self.latency.extend(self.late_answers);
            self.latency.sort_unstable();
        }
        row["answer_p99_us"] = json!(quantile(&self.latency, 990));
        if let Some(ns) = wait_ns {
            let capacity = cfg.connections as u64 * duration_ms * MS;
            row["window_wait_ns"] = json!(ns);
            row["window_wait_pct"] = json!(100.0 * ns as f64 / capacity as f64);
        }
        println!("{row}");
    }
}

// Timed-out IDs stay available for validation of late replies, but no longer
// consume a concurrency slot. Paced writes can expire before earlier sends.
// Each deadline heap entry covers a single write and all its touched GETs.
struct Generator<'a> {
    cfg: &'a Bench,
    shard: usize,
    peers: Vec<Peer>,
    reactor: Reactor,
    attempts: Vec<Attempt>,
    deadlines: BinaryHeap<Reverse<(u64, usize, usize)>>,
    local_rejected: BTreeMap<u64, Local>,
    limit: &'a LiveLimit,
    window_wait_ns: Vec<u64>,
    partial: usize,
    schedule: Schedule,
    naks: u64,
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

impl<'a> Generator<'a> {
    fn new(cfg: &'a Bench, shard: usize, capacity: usize, limit: &'a LiveLimit) -> Result<Self> {
        Ok(Self {
            cfg,
            shard,
            peers: Vec::new(),
            reactor: Reactor::new()?,
            attempts: Vec::with_capacity(capacity),
            deadlines: BinaryHeap::new(),
            local_rejected: BTreeMap::new(),
            limit,
            window_wait_ns: Vec::with_capacity(cfg.rates.len()),
            partial: 0,
            schedule: Schedule::new(cfg, 0, shard),
            naks: 0,
            pending: 0,
            unanswered: 0,
            peak_unanswered: 0,
            peak_live_per_stream: 0,
            verified_hits: 0,
            verified_misses: 0,
            deadline: cfg.deadline_us * 1000,
            start: Instant::now(),
            expected: vec![0; cfg.bytes as usize],
        })
    }

    fn now(&self) -> u64 {
        self.start.elapsed().as_nanos() as u64
    }

    fn reject_local(&mut self, conn: usize, now: u64, count: usize, remaining: u64) {
        let bin = now / (self.cfg.sample_ms * MS);
        let local = self.local_rejected.entry(bin).or_default();
        local.rejected += count;
        let pause = self.peers[conn].window.earliest.saturating_sub(now);
        if remaining.saturating_sub(pause) >= 1000 {
            local.rtt_rejected += count;
        }
        self.schedule.advance(conn, now, count);
    }

    // A due client can use only its own stream. Park a blocked client
    // until the relevant event, then consider the next independent sender.
    fn generate(&mut self, now: u64) -> Result<()> {
        while let Some((conn, width)) = self.schedule.due(now) {
            let p = &mut self.peers[conn];
            let reserved = p.width(width);
            if !p.writable || p.window.limit.saturating_sub(p.outstanding) < reserved as u64 {
                self.schedule.park(conn, now);
                continue;
            }
            let offered = self.schedule.offered(conn);
            let waited = offered.map_or(0, |t| now - t);
            let remaining = self.deadline.saturating_sub(waited);
            let estimate = p.estimate_ns(now);
            let pause = p.window.earliest.saturating_sub(now);
            if remaining.saturating_sub(pause) < 1000 || estimate >= remaining {
                self.reject_local(conn, now, reserved, remaining);
                return Ok(());
            }
            if pause > 0 {
                self.schedule.defer(conn, now, p.window.earliest);
                continue;
            }
            if !self.limit.reserve(reserved) {
                self.schedule.blocked(conn, now);
                break;
            }
            // Charge a deferred submission for the time already spent pacing.
            // A short write starts only the touched IDs.
            let sent_at = self.start.elapsed().as_nanos() as u64;
            if sent_at >= self.schedule.end {
                self.limit.release(reserved);
                return Ok(());
            }
            let paced_ns = offered.map_or(0, |t| sent_at - t);
            let left = self.deadline.saturating_sub(paced_ns);
            if left < 1000 || estimate >= left {
                self.limit.release(reserved);
                self.reject_local(conn, sent_at, reserved, left);
                return Ok(());
            }
            let first = self.attempts.len();
            let id_for = |i: usize| (i * self.cfg.generators + self.shard + 1) as u64;
            let mut frames = [[0; FRAME]; MAX_BATCH];
            let base = p.output.started;
            let data = &mut frames[..reserved];
            for (i, out) in data.iter_mut().enumerate() {
                let id = id_for(first + i);
                *out = wire::query(id, left / 1000, self.cfg.key(p.index, base + i));
            }
            let result = p.output.send(&mut p.stream, data.as_flattened());
            self.limit
                .release(reserved - result.as_ref().copied().unwrap_or(0));
            let started = result?;
            if started == 0 || p.output.pending() {
                p.writable = false;
                self.reactor
                    .change(&p.stream, conn, Interest::IN | Interest::OUT)?;
                if started == 0 {
                    self.schedule.park(conn, sent_at);
                    return Ok(());
                }
                self.partial += 1;
            }
            self.schedule.advance(conn, sent_at, started);
            self.deadlines.push(Reverse((
                sent_at + self.deadline - paced_ns,
                first,
                first + started,
            )));
            p.window.sent(id_for(first + started - 1));
            self.attempts.extend((0..started).map(|i| Attempt {
                ordinal: (base + i) as u32,
                start: sent_at,
                paced_ns,
                conn,
                latency: 0,
                outcome: Outcome::Pending,
            }));
            self.unanswered += started;
            self.peak_unanswered = self.peak_unanswered.max(self.unanswered);
            p.outstanding += started as u64;
            self.peak_live_per_stream = self.peak_live_per_stream.max(p.outstanding);
            p.owed += started as u64;
            self.pending += started;
            return Ok(());
        }
        Ok(())
    }

    fn finish_write(&mut self, conn: usize) -> Result<()> {
        let peer = &mut self.peers[conn];
        if peer.output.pending() {
            peer.output.finish(&mut peer.stream)?;
            if peer.output.pending() {
                return Ok(());
            }
            self.partial -= 1;
        }
        peer.writable = true;
        self.reactor.change(&peer.stream, conn, Interest::IN)?;
        self.schedule.wake(conn);
        Ok(())
    }

    fn expire(&mut self, now: u64) {
        let before = self.pending;
        while let Some(&Reverse((expires, first, end))) = self.deadlines.peek() {
            if expires > now {
                break;
            }
            self.deadlines.pop();
            for index in first..end {
                let a = &mut self.attempts[index];
                if a.outcome != Outcome::Pending {
                    continue;
                }
                let id = (index * self.cfg.generators + self.shard + 1) as u64;
                let peer = &mut self.peers[a.conn];
                peer.outstanding -= 1;
                self.pending -= 1;
                a.outcome = Outcome::Timeout;
                peer.window
                    .observe(id, a, self.schedule.period, self.deadline, false);
                self.schedule.wake(a.conn);
            }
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
            let key = self.cfg.key(peer.index, a.ordinal as usize);
            verify(self.cfg, key, &reply, &mut self.expected)
                .with_context(|| format!("incorrect reply for request {id}"))?;
            self.verified_hits += u64::from(reply.status == Status::Hit);
            self.verified_misses += u64::from(reply.status == Status::Miss);
            self.naks += u64::from(reply.status == Status::Rejected);
            let released = a.finish(now, self.deadline, reply.status)?;
            let low_rtt = reply.status != Status::Rejected
                && peer.latency.answer(now, now - a.start, self.deadline);
            if released {
                peer.outstanding -= 1;
                self.pending -= 1;
                peer.window
                    .observe(id, a, self.schedule.period, self.deadline, low_rtt);
                self.schedule.wake(conn);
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
        let mut events = Vec::with_capacity(self.peers.len().min(256));
        let mut scratch = vec![0; 65536];
        let mut drain_start = None;
        ready.wait();
        self.start = *epoch.get_or_init(Instant::now);
        loop {
            let now = self.now();
            self.expire(now);
            while self.window_wait_ns.len() < loads.len() && now >= self.schedule.end {
                self.window_wait_ns.push(self.schedule.finish());
                let phase = self.window_wait_ns.len();
                if phase < loads.len() {
                    self.schedule = Schedule::new(cfg, phase, self.shard);
                }
            }
            if now < duration {
                self.generate(now)?;
            }
            if now >= duration && self.partial > 0 {
                ensure!(
                    now - duration < 10 * SEC,
                    "stalled partial request after 10 s"
                );
            }
            if now >= duration && self.pending == 0 && self.partial == 0 {
                // Give late frames a brief chance to arrive.
                let end = *drain_start.get_or_insert(now);
                if self.unanswered == 0 || now - end >= 20 * MS {
                    break;
                }
            }
            // Use a dedicated generator CPU. While blocked we continue
            // to consume replies, including NAKs that change the next window.
            let timeout = rustix::event::Timespec {
                tv_sec: 0,
                tv_nsec: if drain_start.is_some() { MS as _ } else { 0 },
            };
            self.reactor.wait(&mut events, Some(&timeout))?;
            for event in &events {
                let conn = event.data.u64() as usize;
                let flags = event.flags;
                if flags.contains(Interest::OUT) {
                    self.finish_write(conn)?;
                }
                // Process all available feedback before generating more.
                if flags.intersects(Interest::IN | Interest::ERR | Interest::HUP) {
                    while self.receive(conn, &mut scratch)? {}
                }
            }
        }
        Ok(())
    }

    fn report(generators: &[Self]) {
        let cfg = generators[0].cfg;
        let mut streams: Vec<_> = generators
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
                for local in generators
                    .iter()
                    .filter_map(|c| c.local_rejected.get(&(ms / cfg.sample_ms)))
                {
                    sample.local.rejected += local.rejected;
                    sample.local.rtt_rejected += local.rtt_rejected;
                }
                total.local.rejected += sample.local.rejected;
                total.local.rtt_rejected += sample.local.rtt_rejected;
                for iter in &mut streams {
                    while let Some(a) = iter.next_if(|a| a.start < (ms + cfg.sample_ms) * MS) {
                        sample.record(a);
                        total.record(a);
                    }
                }
                sample.report(cfg, phase, ms, None);
            }
            let wait_ns = generators.iter().map(|c| c.window_wait_ns[phase]).sum();
            total.report(cfg, phase, start, Some(wait_ns));
        }
        assert!(streams.iter_mut().all(|s| s.next().is_none()));
    }
}

impl Attempt {
    // Returns true exactly when the received frame releases a window slot.
    fn finish(&mut self, now: u64, deadline: u64, status: Status) -> Result<bool> {
        let was_live = self.outcome == Outcome::Pending;
        ensure!(
            was_live || self.outcome == Outcome::Timeout,
            "duplicate or unsent ID"
        );
        self.latency = now - self.start + self.paced_ns;
        self.outcome = if !was_live || self.latency >= deadline {
            Outcome::Late(status)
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

fn verify(cfg: &Bench, key: u64, reply: &Reply<'_>, expected: &mut [u8]) -> Result<()> {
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

pub fn bench(mut cfg: Bench) -> Result<()> {
    cfg.validate_pacing()?;
    ensure!(
        (1..=MAX_CONNECTIONS).contains(&cfg.connections)
            && cfg.records > 0
            && cfg.bytes <= wire::MAX_BODY,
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
        (1..=128).contains(&cfg.generators),
        "generators must be 1..128"
    );
    cfg.generators = cfg.generators.min(cfg.connections);
    let starts = (0..cfg.rates.len()).map(|i| cfg.starts(i)).sum::<usize>();
    ensure!(
        starts <= MAX_ATTEMPTS,
        "split the experiment into smaller runs"
    );
    // Interleave worker IDs for constant-time reply lookup. The global
    // counter measures peak concurrency even with no explicit shared cap.
    let limit = LiveLimit::new(cfg.live_cap());
    let mut generators: Vec<_> = (0..cfg.generators)
        .map(|shard| Generator::new(&cfg, shard, starts.div_ceil(cfg.generators), &limit))
        .collect::<Result<_>>()?;
    for i in 0..cfg.connections {
        let stream = TcpStream::connect(cfg.addr)?;
        stream.set_nonblocking(true)?;
        stream.set_nodelay(true)?;
        let worker = &mut generators[i % cfg.generators];
        worker.reactor.add(&stream, worker.peers.len())?;
        worker.peers.push(Peer::new(stream, &cfg, i)?);
    }
    let ready = Barrier::new(cfg.generators);
    let epoch = OnceLock::new();
    if cfg.generators == 1 {
        generators[0].run(&ready, &epoch)?;
    } else {
        thread::scope(|scope| -> Result<()> {
            let workers: Vec<_> = generators
                .iter_mut()
                .map(|generator| scope.spawn(|| generator.run(&ready, &epoch)))
                .collect();
            for worker in workers {
                worker
                    .join()
                    .map_err(|_| anyhow::anyhow!("generator panicked"))??;
            }
            Ok(())
        })?;
    }
    let mut min_send_mss = usize::MAX;
    let mut max_send_mss = 0;
    let mut outputs = Vec::with_capacity(cfg.connections);
    let mut sent_per_stream = vec![0; cfg.connections];
    let mut windows = Vec::with_capacity(cfg.connections);
    for generator in &mut generators {
        for peer in generator.peers.drain(..) {
            ensure!(
                !peer.output.pending() && peer.outstanding == 0,
                "unresolved outgoing requests"
            );
            min_send_mss = min_send_mss.min(peer.send_mss);
            max_send_mss = max_send_mss.max(peer.send_mss);
            sent_per_stream[peer.index] = peer.output.started;
            outputs.push(peer.output);
            windows.push(peer.window);
        }
    }
    let report = json!({
        "kind": "client", "cpu_us": crate::net::cpu_us(),
        "elapsed_us": generators[0].now() / 1000,
        "sent_per_generator": generators.iter().map(|c| c.attempts.len()).collect::<Vec<_>>(),
        "sum_worker_peaks": generators.iter().map(|c| c.peak_unanswered).sum::<usize>(),
        "peak_live_total": limit.peak_after_drain(),
        "virtual_clients": cfg.connections, "max_live_total": cfg.max_live_total,
        "target_gets_per_write": (0..cfg.rates.len()).map(|i| Pacer::width(&cfg, i)).collect::<Vec<_>>(),
        "local_rejected": generators.iter().flat_map(|c| c.local_rejected.values()).map(|v| v.rejected).sum::<usize>(),
        "rtt_rejected": generators.iter().flat_map(|c| c.local_rejected.values()).map(|v| v.rtt_rejected).sum::<usize>(),
        "timing": "submission_to_reply", "deadline_us": cfg.deadline_us,
        "sent_per_stream": sent_per_stream,
        "min_send_mss": min_send_mss,
        "max_send_mss": max_send_mss,
        "request_writes": outputs.iter().map(|o| o.writes).sum::<usize>(),
        "group_writes": outputs.iter().map(|o| o.groups).sum::<usize>(),
        "grouped_gets": outputs.iter().map(|o| o.grouped).sum::<usize>(),
        "largest_write_gets": outputs.iter().map(|o| o.largest).max(),
        "partial_writes": outputs.iter().map(|o| o.partial).sum::<usize>(),
        "blocked_writes": outputs.iter().map(|o| o.blocked).sum::<usize>(),
        "peak_live_per_stream": generators.iter().map(|c| c.peak_live_per_stream).max(),
        "naks": generators.iter().map(|c| c.naks).sum::<u64>(),
        "nak_delays": windows.iter().map(|w| w.nak_delays).sum::<u64>(),
        "timeout_delays": windows.iter().map(|w| w.timeout_delays).sum::<u64>(),
        "probe_recoveries": windows.iter().map(|w| w.probe_recoveries).sum::<u64>(),
        "rtt_recoveries": windows.iter().map(|w| w.rtt_recoveries).sum::<u64>(),
        "nak_cuts": windows.iter().map(|w| w.nak_cuts).sum::<u64>(),
        "timeout_cuts": windows.iter().map(|w| w.timeout_cuts).sum::<u64>(),
        "window_cuts": windows.iter().map(|w| w.nak_cuts + w.timeout_cuts).sum::<u64>(),
        "window_increases": windows.iter().map(|w| w.increases).sum::<u64>(),
        "final_min_window": windows.iter().map(|w| w.limit).min(),
        "verified_hits": generators.iter().map(|c| c.verified_hits).sum::<u64>(),
        "verified_misses": generators.iter().map(|c| c.verified_misses).sum::<u64>(),
        "unanswered": generators.iter().map(|c| c.unanswered).sum::<usize>()
    });
    println!("{report}");
    Generator::report(&generators);
    Ok(())
}

#[cfg(test)]
mod tests;
