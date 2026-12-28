//! A rate-capped, window-limited generator. Each GET belongs to the time
//! bin of the write that started it, even if it finishes in another phase.
use std::{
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
use adaptive::Window;
use pacing::{FRAME, LiveLimit, MAX_BATCH, Output, Pacer};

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
    /// Shared cap across generators and connections (four full default writes).
    #[arg(long, default_value_t = 64)]
    max_live_total: usize,
    /// Maximum GETs per write.
    #[arg(long, default_value_t = 16)]
    batch_size: usize,
    #[arg(long, default_value_t = 4096)]
    records: u64,
    #[arg(long, default_value_t = 4096)]
    bytes: u32,
    /// Aggregate GETs/s ceiling per phase. A full window pauses generation.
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
    /// Every Nth GET on each generator misses. Zero disables misses.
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

    fn validate_pacing(&self) -> Result<()> {
        ensure!(
            (1..=MAX_BATCH).contains(&self.batch_size),
            "batch-size must be 1..{MAX_BATCH}"
        );
        ensure!(
            self.max_live > 0 && self.max_live_total > 0,
            "max-live and max-live-total must be positive"
        );
        Ok(())
    }

    fn key(&self, id: u64) -> u64 {
        // Workers make progress independently. Using the interleaved wire
        // ID for misses would give just one of four workers all the misses
        // for --miss-every 20, biasing the mix when windows differ.
        let ordinal = (id - 1) / self.generators as u64 + 1;
        if self.miss_every > 0 && ordinal.is_multiple_of(self.miss_every) {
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
    send_mss: usize,
    input: Vec<u8>,
    window: Window,
    outstanding: u64,
    // Unlike the deadline window, this slot is only freed by an actual reply.
    owed: u64,
    output: Output,
}

impl Peer {
    fn new(stream: TcpStream, max_live: u64) -> Result<Self> {
        let send_mss = socket2::SockRef::from(&stream).tcp_mss()? as usize;
        Ok(Self {
            stream,
            send_mss,
            input: Vec::new(),
            window: Window::new(max_live),
            outstanding: 0,
            owed: 0,
            output: Output::default(),
        })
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
    latency: u64,
    conn: usize,
    outcome: Outcome,
}

#[derive(Default)]
struct Counts {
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
            let capacity = cfg.generators as u64 * duration_ms * MS;
            row["window_wait_ns"] = json!(ns);
            row["window_wait_pct"] = json!(100.0 * ns as f64 / capacity as f64);
        }
        println!("{row}");
    }
}

// Timed-out IDs stay available for validation of late replies, but no longer
// consume a concurrency slot. One fixed deadline means expiry order is FIFO.
struct Client<'a> {
    cfg: &'a Bench,
    shard: usize,
    peers: Vec<Peer>,
    reactor: Reactor,
    attempts: Vec<Attempt>,
    first_live: usize,
    limit: &'a LiveLimit,
    window_wait_ns: Vec<u64>,
    partial: usize,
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
    fn new(cfg: &'a Bench, shard: usize, capacity: usize, limit: &'a LiveLimit) -> Result<Self> {
        Ok(Self {
            cfg,
            shard,
            peers: Vec::new(),
            reactor: Reactor::new()?,
            attempts: Vec::with_capacity(capacity),
            first_live: 0,
            limit,
            window_wait_ns: Vec::with_capacity(cfg.rates.len()),
            partial: 0,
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
        })
    }

    fn now(&self) -> u64 {
        self.start.elapsed().as_nanos() as u64
    }

    // A generator creates GETs only once both the connection and the shared
    // window can take them. Rotate by write so a busy peer cannot block others.
    fn generate(&mut self, pace: &mut Pacer, now: u64) -> Result<()> {
        let width = pace.due(now);
        if width == 0 {
            return Ok(());
        }
        if self.limit.full() {
            pace.blocked(now);
            return Ok(());
        }
        let peers = self.peers.len();
        for offset in 0..peers {
            let conn = (self.rotate + offset) % peers;
            let p = &mut self.peers[conn];
            // Allow the NAK window to shrink our next write. When only
            // part of that group fits, wait for credits without creating it.
            let reserved = p.width(width);
            if p.window.limit.saturating_sub(p.outstanding) < reserved as u64 || p.output.pending()
            {
                continue;
            }
            if !self.limit.reserve(reserved) {
                break;
            }
            let first = self.attempts.len();
            let id_for = |i: usize| (i * self.cfg.generators + self.shard + 1) as u64;
            let mut frames = [[0; FRAME]; MAX_BATCH];
            let data = &mut frames[..reserved];
            for (i, out) in data.iter_mut().enumerate() {
                let id = id_for(first + i);
                *out = wire::query(id, self.cfg.deadline_us, self.cfg.key(id));
            }
            // Timestamp the write, not the rate tick or credit reservation.
            // WouldBlock starts nothing. A short write starts only touched IDs.
            let sent_at = self.start.elapsed().as_nanos() as u64;
            if sent_at >= pace.end {
                self.limit.release(reserved);
                return Ok(());
            }
            let result = p.output.send(&mut p.stream, data.as_flattened());
            self.limit
                .release(reserved - result.as_ref().copied().unwrap_or(0));
            let started = result?;
            self.rotate = (conn + 1) % peers;
            if started == 0 {
                return Ok(());
            }
            pace.sent(sent_at, started);
            p.window.sent(id_for(first + started - 1));
            self.attempts.extend((0..started).map(|_| Attempt {
                start: sent_at,
                conn,
                latency: 0,
                outcome: Outcome::Pending,
            }));
            if p.output.pending() {
                self.reactor
                    .change(&p.stream, conn, Interest::IN | Interest::OUT)?;
                self.partial += 1;
            }
            self.unanswered += started;
            self.peak_unanswered = self.peak_unanswered.max(self.unanswered);
            p.outstanding += started as u64;
            self.peak_live_per_stream = self.peak_live_per_stream.max(p.outstanding);
            p.owed += started as u64;
            self.pending += started;
            return Ok(());
        }
        pace.blocked(now);
        Ok(())
    }

    fn finish_write(&mut self, conn: usize) -> Result<()> {
        let peer = &mut self.peers[conn];
        debug_assert!(peer.output.pending());
        peer.output.finish(&mut peer.stream)?;
        if !peer.output.pending() {
            self.partial -= 1;
            self.reactor.change(&peer.stream, conn, Interest::IN)?;
        }
        Ok(())
    }

    fn expire(&mut self, now: u64) {
        let before = self.pending;
        while let Some(a) = self.attempts.get_mut(self.first_live) {
            if a.outcome == Outcome::Pending {
                if now - a.start < self.deadline {
                    break;
                }
                self.peers[a.conn].outstanding -= 1;
                self.pending -= 1;
                a.outcome = Outcome::Timeout;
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
                peer.window.nak(id);
            } else if matches!(a.outcome, Outcome::Hit | Outcome::Miss) {
                peer.window.success(id);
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
        let mut pace = Some(Pacer::new(cfg, 0, self.shard));
        let mut drain_start = None;
        ready.wait();
        self.start = *epoch.get_or_init(Instant::now);
        loop {
            let now = self.now();
            self.expire(now);
            while pace.as_ref().is_some_and(|p| now >= p.end) {
                self.window_wait_ns.push(pace.take().unwrap().finish());
                let phase = self.window_wait_ns.len();
                pace = (phase < loads.len()).then(|| Pacer::new(cfg, phase, self.shard));
            }
            if let Some(p) = &mut pace {
                self.generate(p, now)?;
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
                sample.report(cfg, phase, ms, None);
            }
            let wait_ns = clients.iter().map(|c| c.window_wait_ns[phase]).sum();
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
        self.latency = now - self.start;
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
        (1..=128).contains(&cfg.generators) && cfg.connections.is_multiple_of(cfg.generators),
        "generators must evenly divide connections and be in 1..128"
    );
    let mut starts = 0usize;
    for phase in 0..cfg.rates.len() {
        let count = cfg.starts(phase);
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
    // Interleave worker IDs for constant-time reply lookup. Each worker
    // rotates writes across its streams as their windows allow.
    let limit = LiveLimit::new(cfg.max_live_total);
    let mut clients: Vec<_> = (0..cfg.generators)
        .map(|shard| Client::new(&cfg, shard, starts / cfg.generators, &limit))
        .collect::<Result<_>>()?;
    for i in 0..cfg.connections {
        let stream = TcpStream::connect(cfg.addr)?;
        stream.set_nonblocking(true)?;
        stream.set_nodelay(true)?;
        let worker = &mut clients[i % cfg.generators];
        worker.reactor.add(&stream, worker.peers.len())?;
        worker.peers.push(Peer::new(stream, cfg.max_live)?);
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
    let mut min_send_mss = usize::MAX;
    let mut max_send_mss = 0;
    let mut outputs = Vec::with_capacity(cfg.connections);
    let mut windows = Vec::with_capacity(cfg.connections);
    for client in &mut clients {
        for peer in client.peers.drain(..) {
            ensure!(
                !peer.output.pending() && peer.outstanding == 0,
                "unresolved outgoing requests"
            );
            min_send_mss = min_send_mss.min(peer.send_mss);
            max_send_mss = max_send_mss.max(peer.send_mss);
            outputs.push(peer.output);
            windows.push(peer.window);
        }
    }
    let report = json!({"kind":"client", "cpu_us":crate::net::cpu_us(),
               "elapsed_us": clients[0].now()/1000,
               "sent_per_generator": clients.iter().map(|c| c.attempts.len()).collect::<Vec<_>>(),
               "sum_worker_peaks": clients.iter().map(|c| c.peak_unanswered).sum::<usize>(),
               "peak_live_total": limit.peak_after_drain(),
               "timing": "write_to_reply", "deadline_us": cfg.deadline_us,
               "sent_per_stream": outputs.iter().map(|o| o.started).collect::<Vec<_>>(),
               "min_send_mss": min_send_mss,
               "max_send_mss": max_send_mss,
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
