//! Window-limited clients driven by the legacy pacer or independent demand.
//! Stochastic traffic is attributed to its scheduled application arrival.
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
mod demand;
mod devices;
mod pacing;
use adaptive::{Latency, Window};
use demand::{Arrival, Trace};
use pacing::{FRAME, LiveLimit, MAX_BATCH, Output, Pacer, Schedule};

#[derive(Args)]
pub struct Get {
    /// Numeric fixture key (checks the generated payload).
    #[arg(required_unless_present = "key_hex")]
    key: Option<u64>,
    /// Raw binary key in hex (prints the returned value in hex).
    #[arg(long, conflicts_with = "key")]
    key_hex: Option<String>,
    #[arg(long, default_value = "127.0.0.1:7070")]
    addr: SocketAddr,
    #[arg(long, default_value_t = 100_000)]
    deadline_us: u64,
}

pub fn get(args: Get) -> Result<()> {
    let (label, request) = match args.key {
        Some(k) => (k.to_string(), wire::query(1, args.deadline_us, k).to_vec()),
        None => {
            let hex = args.key_hex.context("missing key")?;
            let key = crate::lsm::decode_hex(&hex)?;
            (
                format!("0x{hex}"),
                wire::binary_query(1, args.deadline_us, &key)?,
            )
        }
    };
    let mut stream = TcpStream::connect(args.addr)?;
    stream.set_nodelay(true)?;
    let start = Instant::now();
    let deadline = Duration::from_micros(args.deadline_us);
    stream.write_all(&request)?;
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
            if reply.status == Status::Hit
                && let Some(key) = args.key
            {
                let mut expected = vec![0; reply.body.len()];
                pattern(key, &mut expected);
                ensure!(reply.body == expected, "incorrect record");
            }
            let mut line = format!(
                "{:?} key={} bytes={} elapsed_us={}",
                reply.status,
                label,
                reply.body.len(),
                elapsed.as_micros()
            );
            if args.key.is_none() && reply.status == Status::Hit {
                use std::fmt::Write as _;
                line.push_str(" value_hex=");
                for byte in reply.body {
                    write!(line, "{byte:02x}")?;
                }
            }
            println!("{line}");
            return Ok(());
        }
    }
    println!("Timeout key={label} (unknown outcome)");
    Ok(())
}

#[derive(Args, Debug)]
pub struct Bench {
    #[arg(long, default_value = "127.0.0.1:7070")]
    addr: SocketAddr,
    /// Spread connections across these Linux network devices within each worker.
    #[arg(long, value_delimiter = ',')]
    bind_devices: Vec<String>,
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
    /// Aggregate GETs/s per phase. Ceiling for paced, long-run mean otherwise.
    #[arg(long, value_delimiter = ',', required = true)]
    rates: Vec<u64>,
    #[command(flatten)]
    demand: demand::Options,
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
    /// Budget in microseconds from submission or scheduled stochastic arrival.
    #[arg(long, default_value_t = 2000)]
    deadline_us: u64,
    /// Miss every Nth send (paced) or opportunity (stochastic) per client. Zero disables.
    #[arg(long, default_value_t = 20)]
    miss_every: u64,
    /// Seed for fixture keys, client jitter and (unless overridden) arrivals.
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
        self.demand.validate(self.connections)?;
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
}

struct Attempt {
    start: u64,
    // Pacing after submission (paced) or dispatch delay (stochastic).
    pre_write_ns: u64,
    latency: u64,
    conn: usize,
    ordinal: u32,
    outcome: Outcome,
}

#[derive(Default, Debug, Clone, Copy)]
struct Local {
    rejected: usize,
    // Subset where the known pause alone still left enough budget.
    rtt_rejected: usize,
    window_full: usize,
    shared_full: usize,
    backoff: usize,
    socket_blocked: usize,
    generator_late: usize,
}

impl Local {
    fn add(&mut self, other: Self) {
        self.rejected += other.rejected;
        self.rtt_rejected += other.rtt_rejected;
        self.window_full += other.window_full;
        self.shared_full += other.shared_full;
        self.backoff += other.backoff;
        self.socket_blocked += other.socket_blocked;
        self.generator_late += other.generator_late;
    }

    fn suppressed(&self) -> usize {
        self.window_full + self.shared_full + self.backoff + self.socket_blocked
    }
}

#[derive(Default)]
struct Counts {
    local: Local,
    delayed_gets: u64,
    delay_ns: u64,
    dispatch_lag: Vec<u64>,
    wire_answers: Vec<u64>,
    hits: u64,
    misses: u64,
    unanswered: u64,
    latency: Vec<u64>,
    late_answers: Vec<u64>,
}

fn quantile(sorted: &[u64], thousandths: usize) -> Option<f64> {
    let rank = (sorted.len() * thousandths).div_ceil(1000);
    sorted.get(rank.checked_sub(1)?).map(|v| *v as f64 / 1000.0)
}

impl Counts {
    fn record(&mut self, a: &Attempt) {
        self.delayed_gets += u64::from(a.pre_write_ns != 0);
        self.delay_ns += a.pre_write_ns;
        if matches!(a.outcome, Outcome::Hit | Outcome::Miss | Outcome::Late(_)) {
            self.wire_answers.push(a.latency - a.pre_write_ns);
        }
        match a.outcome {
            Outcome::Timeout => self.unanswered += 1,
            Outcome::Late(_) => self.late_answers.push(a.latency),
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

    fn report(
        mut self,
        cfg: &Bench,
        phase: usize,
        start_ms: u64,
        wait_ns: Option<u64>,
        trace: Option<&Trace>,
    ) -> serde_json::Value {
        let whole = wait_ns.is_some();
        let duration_ms = if whole { cfg.phase_ms } else { cfg.sample_ms };
        self.latency.sort_unstable();
        self.wire_answers.sort_unstable();
        let good = self.hits + self.misses;
        let late = self.late_answers.len() as u64;
        let timeouts = late + self.unanswered;
        let sent = good + timeouts;
        let mut row = match trace {
            None => demand::interval(cfg, phase, start_ms, whole),
            Some(t) => t.interval(cfg, phase, start_ms, whole),
        };
        let results = json!({
            "local_rejected": self.local.rejected, "rtt_rejected": self.local.rtt_rejected,
            "wire_answer_p99_us": quantile(&self.wire_answers,990),
            "sent": sent, "send_rate": sent as f64 * 1000.0 / duration_ms as f64,
            "hits": self.hits, "misses": self.misses,
            "timeouts": timeouts, "late": late,
            "unanswered": self.unanswered,
            "goodput": good as f64 * 1000.0 / duration_ms as f64,
            "useful_bytes": self.hits * cfg.bytes as u64,
            "p50_us": quantile(&self.latency,500), "p99_us": quantile(&self.latency,990),
            "p999_us": quantile(&self.latency,999),
        });
        let serde_json::Value::Object(results) = results else {
            unreachable!()
        };
        row.as_object_mut().unwrap().extend(results);
        if trace.is_some() {
            let offered = row["offered"].as_u64().unwrap();
            let suppressed = self.local.suppressed();
            assert_eq!(
                offered,
                sent + (suppressed + self.local.rejected + self.local.generator_late) as u64,
                "every scheduled arrival must be accounted for exactly once"
            );
            let pct = |n: u64| (n != 0).then(|| 100. * good as f64 / n as f64);
            row["timely_offered_pct"] = json!(pct(offered));
            row["timely_sent_pct"] = json!(pct(sent));
            row["suppressed"] = json!(suppressed);
            row["window_full"] = json!(self.local.window_full);
            row["shared_full"] = json!(self.local.shared_full);
            row["backoff"] = json!(self.local.backoff);
            row["socket_blocked"] = json!(self.local.socket_blocked);
            row["generator_late"] = json!(self.local.generator_late);
            self.dispatch_lag.sort_unstable();
            row["dispatch_lag_p50_us"] = json!(quantile(&self.dispatch_lag, 500));
            row["dispatch_lag_p99_us"] = json!(quantile(&self.dispatch_lag, 990));
        } else {
            row["paced_gets"] = json!(self.delayed_gets);
            row["pacing_ns"] = json!(self.delay_ns);
        }
        // The deadline censors timely percentiles. Include every verified
        // answer, even a late one, in the answer percentiles.
        if !self.late_answers.is_empty() {
            self.latency.extend(self.late_answers);
            self.latency.sort_unstable();
        }
        row["answer_p50_us"] = json!(quantile(&self.latency, 500));
        row["answer_p99_us"] = json!(quantile(&self.latency, 990));
        row["answer_p999_us"] = json!(quantile(&self.latency, 999));
        if let Some(ns) = wait_ns
            && trace.is_none()
        {
            let capacity = cfg.connections as u64 * duration_ms * MS;
            row["window_wait_ns"] = json!(ns);
            row["window_wait_pct"] = json!(100.0 * ns as f64 / capacity as f64);
        }
        row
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
    arrivals: std::vec::IntoIter<Arrival>,
    paced_deadlines: BinaryHeap<Reverse<(u64, usize, usize)>>,
    next_expiry: usize,
    frames: [[u8; FRAME]; MAX_BATCH],
    local_rejected: BTreeMap<u64, Local>,
    limit: &'a LiveLimit,
    window_wait_ns: Vec<u64>,
    partial: usize,
    schedule: Schedule,
    pending: usize,
    unanswered: usize,
    peak_pending: usize,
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
            arrivals: Vec::new().into_iter(),
            paced_deadlines: BinaryHeap::new(),
            next_expiry: 0,
            frames: [[0; FRAME]; MAX_BATCH],
            local_rejected: BTreeMap::new(),
            limit,
            window_wait_ns: Vec::with_capacity(cfg.rates.len()),
            partial: 0,
            schedule: Schedule::new(cfg, 0, shard),
            pending: 0,
            unanswered: 0,
            peak_pending: 0,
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
        if self.cfg.demand.independent() {
            return self.generate_open(now);
        }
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
            let pre_write_ns = offered.map_or(0, |t| sent_at - t);
            let left = self.deadline.saturating_sub(pre_write_ns);
            if left < 1000 || estimate >= left {
                self.limit.release(reserved);
                self.reject_local(conn, sent_at, reserved, left);
                return Ok(());
            }
            let base = p.output.started;
            let started = self.send_reserved(conn, reserved, base, sent_at, pre_write_ns)?;
            if started == 0 {
                self.schedule.park(conn, sent_at);
            } else {
                self.schedule.advance(conn, sent_at, started);
            }
            return Ok(());
        }
        Ok(())
    }

    // Both schedules use the same TCP and ID bookkeeping. A short write
    // owns only the touched frames, plus at most one unfinished suffix.
    fn send_reserved(
        &mut self,
        conn: usize,
        reserved: usize,
        base: usize,
        sent_at: u64,
        pre_write_ns: u64,
    ) -> Result<usize> {
        let p = &mut self.peers[conn];
        let left = self.deadline - pre_write_ns;
        let first = self.attempts.len();
        let id_for = |i: usize| (i * self.cfg.generators + self.shard + 1) as u64;
        let data = &mut self.frames[..reserved];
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
                return Ok(0);
            }
            self.partial += 1;
        }
        if !self.cfg.demand.independent() {
            self.paced_deadlines.push(Reverse((
                sent_at + self.deadline - pre_write_ns,
                first,
                first + started,
            )));
        }
        p.window.sent(id_for(first + started - 1));
        self.attempts.extend((0..started).map(|i| Attempt {
            ordinal: (base + i) as u32,
            start: sent_at,
            pre_write_ns,
            conn,
            latency: 0,
            outcome: Outcome::Pending,
        }));
        self.unanswered += started;
        p.outstanding += started as u64;
        self.peak_live_per_stream = self.peak_live_per_stream.max(p.outstanding);
        self.pending += started;
        self.peak_pending = self.peak_pending.max(self.pending);
        Ok(started)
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

    // Independent arrivals stay in trace order, including when a client
    // skips an opportunity. All have the same budget, so the attempt log
    // is already in expiry order. Paced clients can defer out of order.
    // Return whether timers advanced, even if all replies already arrived.
    fn expire(&mut self, now: u64) -> bool {
        let before = self.pending;
        if self.cfg.demand.independent() {
            let first = self.next_expiry;
            while let Some(a) = self.attempts.get(self.next_expiry) {
                if a.start - a.pre_write_ns + self.deadline > now {
                    break;
                }
                self.next_expiry += 1;
            }
            if first == self.next_expiry {
                return false;
            }
            self.expire_range(first, self.next_expiry);
        } else {
            let previous = self.paced_deadlines.len();
            while let Some(&Reverse((expires, first, end))) = self.paced_deadlines.peek() {
                if expires > now {
                    break;
                }
                self.paced_deadlines.pop();
                self.expire_range(first, end);
            }
            if previous == self.paced_deadlines.len() {
                return false;
            }
        }
        self.limit.release(before - self.pending);
        true
    }

    fn expire_range(&mut self, first: usize, end: usize) {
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

    fn receive(&mut self, conn: usize, scratch: &mut [u8]) -> Result<bool> {
        let peer = &mut self.peers[conn];
        let n = match peer.stream.read(scratch) {
            Ok(0) => bail!("connection closed during benchmark"),
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        let now = self.start.elapsed().as_nanos() as u64;
        // Most reads contain complete frames. Only buffer a split frame
        // across calls, including any incomplete tail after a full reply.
        let direct = peer.input.is_empty();
        let bytes = if direct {
            &scratch[..n]
        } else {
            peer.input.extend_from_slice(&scratch[..n]);
            &peer.input[..]
        };
        let mut pos = 0;
        let before = self.pending;
        while let Some(reply) = wire::reply(&bytes[pos..])? {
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
            let released = a.finish(now, self.deadline, reply.status)?;
            let low_rtt = peer.latency.answer(now, now - a.start, self.deadline);
            if released {
                peer.outstanding -= 1;
                self.pending -= 1;
                peer.window
                    .observe(id, a, self.schedule.period, self.deadline, low_rtt);
                self.schedule.wake(conn);
            }
            self.unanswered -= 1;
        }
        if direct {
            peer.input.extend_from_slice(&scratch[pos..n]);
        } else {
            peer.input.drain(..pos);
        }
        self.limit.release(before - self.pending);
        // Expired IDs may never get an answer. Level-triggered epoll still
        // reports any late bytes, even on a stream with no live requests.
        Ok(peer.outstanding > 0)
    }

    fn run(&mut self, ready: &Barrier, epoch: &OnceLock<Instant>) -> Result<()> {
        let cfg = self.cfg;
        let loads = &cfg.rates;
        let phase_ns = cfg.phase_ms * MS;
        let duration = phase_ns * loads.len() as u64;
        let mut events = Vec::with_capacity(self.peers.len().min(256));
        let mut next_event = 0;
        let mut extra_send = false;
        let mut scratch = vec![0; 65536];
        let mut drain_start = None;
        ready.wait();
        self.start = *epoch.get_or_init(Instant::now);
        loop {
            let mut now = self.now();
            // A trace dispatch can reuse this timestamp on the common path.
            // Refresh after timer work or a phase change, which can take
            // arbitrarily longer than deciding whether one arrival can send.
            if self.expire(now) && cfg.demand.independent() {
                now = self.now();
            }
            while self.window_wait_ns.len() < loads.len() && now >= self.schedule.end {
                self.discard_before(self.schedule.end);
                self.window_wait_ns.push(self.schedule.finish());
                let phase = self.window_wait_ns.len();
                if phase < loads.len() {
                    self.schedule = Schedule::new(cfg, phase, self.shard);
                }
                if cfg.demand.independent() {
                    now = self.now();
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
            // If a second trace arrival was already due, decide it before
            // the next read. Re-enter at the clock and expiry checks so it
            // gets its own budget. Bound this to one extra turn even when
            // a continuous backlog of blocked arrivals costs no writes.
            if cfg.demand.independent() && now < duration {
                if !extra_send
                    && self
                        .arrivals
                        .as_slice()
                        .first()
                        .is_some_and(|a| a.at <= now)
                {
                    extra_send = true;
                    continue;
                }
                extra_send = false;
            }
            let timeout = rustix::event::Timespec {
                tv_sec: 0,
                tv_nsec: if drain_start.is_some() { MS as _ } else { 0 },
            };
            if next_event == events.len() {
                self.reactor.wait(&mut events, Some(&timeout))?;
                next_event = 0;
            }
            while let Some(event) = events.get(next_event) {
                next_event += 1;
                let conn = event.data.u64() as usize;
                let flags = event.flags;
                if flags.contains(Interest::OUT) {
                    self.finish_write(conn)?;
                }
                // Keep the paced control's read drain. For independent demand,
                // check the next arrival after each read, retaining the rest
                // of the ready list. Level triggering preserves partial reads.
                if flags.intersects(Interest::IN | Interest::ERR | Interest::HUP) {
                    while self.receive(conn, &mut scratch)? && !cfg.demand.independent() {}
                }
                if cfg.demand.independent() {
                    break;
                }
            }
        }
        Ok(())
    }

    fn report(generators: &[Self], trace: Option<&Trace>) {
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
                    sample.local.add(*local);
                }
                total.local.add(sample.local);
                for iter in &mut streams {
                    while let Some(a) = iter.next_if(|a| {
                        let at = if trace.is_some() {
                            a.start - a.pre_write_ns
                        } else {
                            a.start
                        };
                        at < (ms + cfg.sample_ms) * MS
                    }) {
                        if trace.is_some() {
                            sample.dispatch_lag.push(a.pre_write_ns);
                            total.dispatch_lag.push(a.pre_write_ns);
                        }
                        sample.record(a);
                        total.record(a);
                    }
                }
                println!("{}", sample.report(cfg, phase, ms, None, trace));
            }
            let wait_ns = generators.iter().map(|c| c.window_wait_ns[phase]).sum();
            println!("{}", total.report(cfg, phase, start, Some(wait_ns), trace));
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
        self.latency = now - self.start + self.pre_write_ns;
        self.outcome = if !was_live || self.latency >= deadline {
            Outcome::Late(status)
        } else {
            match status {
                Status::Hit => Outcome::Hit,
                Status::Miss => Outcome::Miss,
            }
        };
        Ok(was_live)
    }
}

fn verify(cfg: &Bench, key: u64, reply: &Reply<'_>, expected: &mut [u8]) -> Result<()> {
    match reply.status {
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
    devices::validate(&cfg.bind_devices, cfg.connections)?;
    let starts = (0..cfg.rates.len()).map(|i| cfg.starts(i)).sum::<usize>();
    ensure!(
        starts <= MAX_ATTEMPTS,
        "split the experiment into smaller runs"
    );
    let mut trace = cfg
        .demand
        .independent()
        .then(|| Trace::build(&cfg))
        .transpose()?;
    if let Some(t) = &trace
        && cfg.demand.demand_only
    {
        t.preview(&cfg);
        return Ok(());
    }
    // Interleave worker IDs for constant-time reply lookup. The global
    // counter measures peak concurrency even with no explicit shared cap.
    let limit = LiveLimit::new(cfg.live_cap());
    let mut generators: Vec<_> = (0..cfg.generators)
        .map(|shard| {
            let arrivals = trace.as_mut().map(|t| std::mem::take(&mut t.shards[shard]));
            let capacity = arrivals
                .as_ref()
                .map_or(starts.div_ceil(cfg.generators), Vec::len);
            let mut worker = Generator::new(&cfg, shard, capacity, &limit)?;
            worker.arrivals = arrivals.unwrap_or_default().into_iter();
            Ok(worker)
        })
        .collect::<Result<_>>()?;
    for i in 0..cfg.connections {
        let stream = devices::connect(&cfg, i)?;
        stream.set_nonblocking(true)?;
        stream.set_nodelay(true)?;
        let worker = &mut generators[i % cfg.generators];
        worker.reactor.add(&stream, worker.peers.len())?;
        worker.peers.push(Peer::new(stream, &cfg, i)?);
    }
    let before = devices::sample(&cfg.bind_devices)?;
    let host_before = devices::cpu_ticks(&cfg.bind_devices)?;
    let setup_cpu_us = crate::net::cpu_us();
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
    // Collect timing before scanning the trace or sorting latency samples.
    let elapsed_us = generators[0].now() / 1000;
    let cpu_us = crate::net::cpu_us();
    let host_after = devices::cpu_ticks(&cfg.bind_devices)?;
    let after = devices::sample(&cfg.bind_devices)?;
    let mut min_send_mss = usize::MAX;
    let mut max_send_mss = 0;
    let mut outputs = Vec::with_capacity(cfg.connections);
    let mut sent_per_stream = vec![0; cfg.connections];
    let mut windows = Vec::with_capacity(cfg.connections);
    if let Some(t) = &mut trace {
        ensure!(
            generators.iter().all(|g| g.arrivals.len() == 0),
            "unresolved application demand"
        );
        t.record_writes(&cfg, &generators);
    }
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
    let mut report = json!({
        "kind": "client", "cpu_us": cpu_us, "run_cpu_us": cpu_us - setup_cpu_us,
        "elapsed_us": elapsed_us,
        "sent_per_generator": generators.iter().map(|c| c.attempts.len()).collect::<Vec<_>>(),
        "sum_worker_peaks": generators.iter().map(|c| c.peak_pending).sum::<usize>(),
        "peak_live_total": limit.peak_after_drain(),
        "virtual_clients": cfg.connections, "max_live_total": cfg.max_live_total,
        "target_gets_per_write": (0..cfg.rates.len()).map(|i| if trace.is_some() { 1 } else { Pacer::width(&cfg, i) }).collect::<Vec<_>>(),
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
        "timeout_delays": windows.iter().map(|w| w.timeout_delays).sum::<u64>(),
        "probe_recoveries": windows.iter().map(|w| w.probe_recoveries).sum::<u64>(),
        "rtt_recoveries": windows.iter().map(|w| w.rtt_recoveries).sum::<u64>(),
        "timeout_cuts": windows.iter().map(|w| w.timeout_cuts).sum::<u64>(),
        "window_cuts": windows.iter().map(|w| w.timeout_cuts).sum::<u64>(),
        "window_increases": windows.iter().map(|w| w.increases).sum::<u64>(),
        "final_min_window": windows.iter().map(|w| w.limit).min(),
        "verified_hits": generators.iter().map(|c| c.verified_hits).sum::<u64>(),
        "verified_misses": generators.iter().map(|c| c.verified_misses).sum::<u64>(),
        "unanswered": generators.iter().map(|c| c.unanswered).sum::<usize>()
    });
    if !cfg.bind_devices.is_empty() {
        report["devices"] = devices::report(&cfg, before, after, &sent_per_stream)?;
        report["host_cpu_ticks"] = devices::cpu_report(host_before, host_after);
    }
    if let Some(t) = &trace {
        t.describe(&cfg, &mut report);
        report["generator_late_per_generator"] = json!(
            generators
                .iter()
                .map(Generator::late_offers)
                .collect::<Vec<_>>()
        );
        report["timing"] = json!("scheduled_arrival_to_reply");
    } else {
        report["demand"] = json!("paced");
    }
    println!("{report}");
    Generator::report(&generators, trace.as_ref());
    Ok(())
}

#[cfg(test)]
mod tests;
