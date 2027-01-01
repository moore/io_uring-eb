//! Independent application arrivals. The trace contains only times and routing
//! metadata. No GET, key, ID or live slot exists until the send decision.
use anyhow::{Result, ensure};
use clap::{Args, ValueEnum};
use serde::Serialize;
use serde_json::{Value, json};

use super::{Bench, MAX_ATTEMPTS, MS, SEC, mix};

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
enum Model {
    /// Staggered rate ceiling, pause generation on backpressure.
    Paced,
    /// Independent exponential gaps at a constant mean rate.
    Poisson,
    /// Shared, exponentially distributed ON and OFF intervals. Silent when OFF.
    Bursty,
    /// Steady Poisson background plus the shared ON/OFF source.
    Combined,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
enum TrafficProfile {
    /// Choose any connection with equal probability.
    #[default]
    Uniform,
    /// Send 80% of offers to 12 clients, alternating groups every 250 ms.
    Rotating,
    /// Send 80% of offers to the first connection throughout the run.
    Hot,
}

const GROUP: usize = 12;
const ROTATION_NS: u64 = 250 * MS;

impl TrafficProfile {
    fn client(self, at: u64, connections: usize, routing: &mut Random) -> usize {
        // IDs are global. Assign each to a generator only after this draw.
        // Each consecutive group of 12 has two clients on each of six workers.
        let (start, size) = match self {
            Self::Uniform => return (routing.uniform() * connections as f64) as usize,
            Self::Rotating => ((at / ROTATION_NS % 2) as usize * GROUP, GROUP),
            Self::Hot => (0, 1),
        };
        if routing.uniform() < 0.8 {
            start + (routing.uniform() * size as f64) as usize
        } else {
            // Sample the complement uniformly, skipping the active range.
            let other = (routing.uniform() * (connections - size) as f64) as usize;
            if other < start { other } else { other + size }
        }
    }
}

#[derive(Args, Debug)]
pub(super) struct Options {
    /// Model for application demand. Stochastic modes count every opportunity.
    #[arg(long = "demand", value_enum, default_value = "paced")]
    model: Model,
    /// Route stochastic offers to connections (default uniform).
    #[arg(long, value_enum)]
    traffic_profile: Option<TrafficProfile>,
    /// Override --seed just for arrival times, burst states and client assignment.
    #[arg(long)]
    arrival_seed: Option<u64>,
    /// Mean ON time for bursty or combined demand (default 5000 µs).
    #[arg(long)]
    burst_on_us: Option<u64>,
    /// Mean OFF time for bursty or combined demand (default 15000 µs).
    #[arg(long)]
    burst_off_us: Option<u64>,
    /// Combined mode's long-run fraction from bursts, between 0 and 1 (default 0.5).
    #[arg(long)]
    burst_share: Option<f64>,
    /// Skip opportunities later than this in stochastic modes (default 50 µs).
    #[arg(long)]
    max_lag_us: Option<u64>,
    /// Preview stochastic demand as JSON lines without opening sockets or waiting.
    #[arg(long)]
    pub(super) demand_only: bool,
}

impl Options {
    pub(super) fn independent(&self) -> bool {
        self.model != Model::Paced
    }

    fn on_us(&self) -> u64 {
        self.burst_on_us.unwrap_or(5_000)
    }

    fn off_us(&self) -> u64 {
        self.burst_off_us.unwrap_or(15_000)
    }

    fn share(&self) -> f64 {
        match self.model {
            Model::Paced | Model::Poisson => 0.,
            Model::Bursty => 1.,
            Model::Combined => self.burst_share.unwrap_or(0.5),
        }
    }

    fn duty(&self) -> f64 {
        let on = self.on_us() as f64;
        on / (on + self.off_us() as f64)
    }

    fn rates(&self, mean: u64) -> [f64; 2] {
        let background = mean as f64 * (1. - self.share());
        [
            background,
            background + mean as f64 * self.share() / self.duty(),
        ]
    }

    pub(super) fn lag_ns(&self) -> u64 {
        self.max_lag_us.unwrap_or(50) * 1000
    }

    pub(super) fn validate(&self, connections: usize) -> Result<()> {
        if let Some(profile) = self.traffic_profile {
            ensure!(
                self.independent(),
                "--traffic-profile requires stochastic --demand"
            );
            ensure!(
                profile != TrafficProfile::Rotating || connections >= 2 * GROUP,
                "--traffic-profile rotating requires at least {} connections",
                2 * GROUP
            );
            ensure!(
                profile != TrafficProfile::Hot || connections >= 2,
                "--traffic-profile hot requires at least 2 connections"
            );
        }
        ensure!(
            self.independent()
                || (!self.demand_only && self.max_lag_us.is_none() && self.arrival_seed.is_none()),
            "--demand-only, --arrival-seed and --max-lag-us require stochastic --demand"
        );
        ensure!(
            self.max_lag_us
                .is_none_or(|v| v > 0 && v <= u64::MAX / 1000),
            "invalid --max-lag-us"
        );
        ensure!(
            matches!(self.model, Model::Bursty | Model::Combined)
                || (self.burst_on_us.is_none() && self.burst_off_us.is_none()),
            "--burst-on-us and --burst-off-us require --demand bursty or combined"
        );
        ensure!(
            self.on_us() > 0 && self.off_us() > 0,
            "burst durations must be positive"
        );
        if let Some(share) = self.burst_share {
            ensure!(
                self.model == Model::Combined,
                "--burst-share requires --demand combined"
            );
            ensure!(
                share > 0. && share < 1.,
                "--burst-share must be strictly between 0 and 1"
            );
        }
        Ok(())
    }
}

// Separate streams keep burst boundaries independent of the rate, address
// selection and all feedback. The midpoint excludes both 0 and 1 before log.
struct Random(u64);

impl Random {
    fn uniform(&mut self) -> f64 {
        self.0 = self.0.wrapping_add(1);
        ((mix(self.0) >> 12) as f64 + 0.5) / (1u64 << 52) as f64
    }

    fn exponential(&mut self, mean: f64) -> f64 {
        -self.uniform().ln() * mean
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Arrival {
    pub(super) at: u64,
    pub(super) conn: u32,
    // Per-client demand ordinal. A skipped offer must not shift future keys.
    pub(super) ordinal: u32,
}

#[derive(Default, Clone)]
struct Bin {
    offered: usize,
    on_ns: u64,
    on_offered: usize,
    wire_starts: usize,
}

// Inter-arrival variation at the finest available resolution, complementing
// counts per sample. Omit the interval that crosses the phase boundary.
#[derive(Default, Clone)]
struct Gaps {
    last: Option<u64>,
    sum: f64,
    squares: f64,
    n: usize,
}

impl Gaps {
    fn add(&mut self, at: u64) {
        if let Some(last) = self.last.replace(at) {
            let gap = (at - last) as f64;
            self.n += 1;
            self.sum += gap;
            self.squares += gap * gap;
        }
    }

    fn cv(&self) -> Option<f64> {
        (self.n >= 2 && self.sum > 0.).then(|| {
            (self.n as f64 * self.squares / self.sum.powi(2) - 1.)
                .max(0.)
                .sqrt()
        })
    }
}

pub(super) struct Trace {
    pub(super) shards: Vec<Vec<Arrival>>,
    per_stream: Vec<u32>,
    bins: Vec<Bin>,
    offered_gaps: Vec<Gaps>,
    wire_gaps: Vec<Gaps>,
    fingerprint: u64,
}

impl Trace {
    pub(super) fn build(cfg: &Bench) -> Result<Self> {
        let opts = &cfg.demand;
        let samples = cfg.rates.len() * (cfg.phase_ms / cfg.sample_ms) as usize;
        ensure!(
            samples <= MAX_ATTEMPTS,
            "too many demand samples, increase --sample-ms"
        );
        let mut trace = Self {
            shards: vec![Vec::new(); cfg.generators],
            per_stream: vec![0; cfg.connections],
            bins: vec![Bin::default(); samples],
            offered_gaps: vec![Gaps::default(); cfg.rates.len()],
            wire_gaps: vec![Gaps::default(); cfg.rates.len()],
            fingerprint: 0,
        };
        let seed = opts.arrival_seed.unwrap_or(cfg.seed);
        let mut state = Random(mix(seed ^ 0x1820_24ea_2ba7_8891));
        let mut gaps = Random(mix(seed ^ 0x9384_b8da_1856_2c75));
        let mut routing = Random(mix(seed ^ 0xc121_1b73_04c3_ad66));
        let profile = opts.traffic_profile.unwrap_or_default();
        let phase_ns = cfg.phase_ms * MS;
        let bin_ns = cfg.sample_ms * MS;
        let mut on = opts.share() > 0. && state.uniform() < opts.duty();
        let mut change = if opts.share() > 0. { 0. } else { f64::INFINITY };
        let mut begin = 0.;
        let mut count = 0;
        let mut changes = 0;
        // One common rate process, then independent marking by client.
        // This preserves a surge across machines and across generator counts.
        for (phase, &rate) in cfg.rates.iter().enumerate() {
            let rates = opts.rates(rate);
            let end = ((phase + 1) as u64 * phase_ns) as f64;
            while begin < end {
                if change <= begin {
                    ensure!(
                        changes < MAX_ATTEMPTS,
                        "too many burst intervals, lengthen bursts or shorten the run"
                    );
                    if changes != 0 {
                        on = !on;
                    }
                    let mean_us = if on { opts.on_us() } else { opts.off_us() };
                    change = begin + state.exponential(mean_us as f64 * 1000.);
                    changes += 1;
                }
                let stop = change.min(end);
                if on {
                    let mut t = begin as u64;
                    while t < stop as u64 {
                        let next = (stop as u64).min((t / bin_ns + 1) * bin_ns);
                        trace.bins[(t / bin_ns) as usize].on_ns += next - t;
                        t = next;
                    }
                }
                // Restart at each rate change by exponential memorylessness.
                // Accumulate in floating point to avoid rounding every gap.
                let intensity = rates[on as usize];
                if intensity > 0. {
                    let mean_gap = SEC as f64 / intensity;
                    let mut time = begin + gaps.exponential(mean_gap);
                    while time < stop {
                        ensure!(
                            count < MAX_ATTEMPTS,
                            "realized demand exceeds {MAX_ATTEMPTS} opportunities, split the experiment into smaller runs"
                        );
                        let at = time as u64;
                        let client = profile.client(at, cfg.connections, &mut routing);
                        let ordinal = trace.per_stream[client];
                        if !opts.demand_only {
                            trace.shards[client % cfg.generators].push(Arrival {
                                at,
                                conn: (client / cfg.generators) as u32,
                                ordinal,
                            });
                        }
                        let bin = &mut trace.bins[(at / bin_ns) as usize];
                        bin.offered += 1;
                        bin.on_offered += on as usize;
                        trace.offered_gaps[phase].add(at);
                        trace.per_stream[client] += 1;
                        trace.fingerprint = mix(trace.fingerprint ^ at ^ ((client as u64) << 48));
                        count += 1;
                        time += gaps.exponential(mean_gap);
                    }
                }
                begin = stop;
            }
        }
        Ok(trace)
    }

    pub(super) fn record_writes(&mut self, cfg: &Bench, generators: &[super::Generator<'_>]) {
        // Aggregate all workers in wall-clock order outside the timed region.
        let mut times: Vec<_> = generators
            .iter()
            .flat_map(|g| g.attempts.iter().map(|a| a.start))
            .collect();
        times.sort_unstable();
        for at in times {
            self.bins[(at / (cfg.sample_ms * MS)) as usize].wire_starts += 1;
            self.wire_gaps[(at / (cfg.phase_ms * MS)) as usize].add(at);
        }
    }

    pub(super) fn describe(&self, cfg: &Bench, row: &mut Value) {
        let opts = &cfg.demand;
        row["demand"] = json!(opts.model);
        row["traffic_profile"] = json!(opts.traffic_profile.unwrap_or_default());
        row["seed"] = json!(cfg.seed);
        row["arrival_seed"] = json!(opts.arrival_seed.unwrap_or(cfg.seed));
        row["sample_ms"] = json!(cfg.sample_ms);
        row["max_lag_us"] = json!(opts.lag_ns() / 1000);
        row["offered_per_stream"] = json!(self.per_stream);
        row["schedule_id"] = json!(format!("{:016x}", self.fingerprint));
        if opts.share() > 0. {
            row["burst_on_us"] = json!(opts.on_us());
            row["burst_off_us"] = json!(opts.off_us());
            row["burst_share"] = json!(opts.share());
        }
    }

    pub(super) fn preview(&self, cfg: &Bench) {
        let mut row = json!({"kind":"demand", "virtual_clients":cfg.connections});
        self.describe(cfg, &mut row);
        println!("{row}");
        for phase in 0..cfg.rates.len() {
            let start = phase as u64 * cfg.phase_ms;
            for i in 0..cfg.phase_ms / cfg.sample_ms {
                println!(
                    "{}",
                    self.interval(cfg, phase, start + i * cfg.sample_ms, false)
                );
            }
            println!("{}", self.interval(cfg, phase, start, true));
        }
    }

    pub(super) fn interval(&self, cfg: &Bench, phase: usize, ms: u64, whole: bool) -> Value {
        let mut row = interval(cfg, phase, ms, whole);
        let first = (ms / cfg.sample_ms) as usize;
        let n = if whole {
            (cfg.phase_ms / cfg.sample_ms) as usize
        } else {
            1
        };
        let bins = &self.bins[first..first + n];
        let offered: usize = bins.iter().map(|b| b.offered).sum();
        row["offered"] = json!(offered);
        row["offered_rate"] = json!(offered as f64 * 1000. / (cfg.sample_ms as usize * n) as f64);
        if cfg.demand.share() > 0. {
            row["on_ns"] = json!(bins.iter().map(|b| b.on_ns).sum::<u64>());
            row["offered_on"] = json!(bins.iter().map(|b| b.on_offered).sum::<usize>());
            if whole {
                let [low, high] = cfg.demand.rates(cfg.rates[phase]);
                row["off_rate"] = json!(low);
                row["on_rate"] = json!(high);
            }
        }
        if whole {
            row["offered_fano"] = json!(dispersion(bins, |b| b.offered));
            row["offered_gap_cv"] = json!(self.offered_gaps[phase].cv());
        }
        if !cfg.demand.demand_only {
            row["wire_starts"] = json!(bins.iter().map(|b| b.wire_starts).sum::<usize>());
            if whole {
                row["wire_fano"] = json!(dispersion(bins, |b| b.wire_starts));
                row["wire_gap_cv"] = json!(self.wire_gaps[phase].cv());
            }
        }
        row
    }
}

// Variance / mean of equal-width counts, including empty bins.
fn dispersion(bins: &[Bin], count: impl Fn(&Bin) -> usize) -> Option<f64> {
    let mean = bins.iter().map(&count).sum::<usize>() as f64 / bins.len() as f64;
    (bins.len() >= 2 && mean > 0.).then(|| {
        let ss: f64 = bins.iter().map(|b| (count(b) as f64 - mean).powi(2)).sum();
        ss / (bins.len() - 1) as f64 / mean
    })
}

pub(super) fn interval(cfg: &Bench, phase: usize, ms: u64, whole: bool) -> Value {
    let load = cfg.rates[phase];
    let offset = ms - phase as u64 * cfg.phase_ms;
    let duration = if whole { cfg.phase_ms } else { cfg.sample_ms };
    let target = |ms: u64| (ms * load).div_ceil(1000);
    json!({
        "kind": if whole { "phase" } else { "sample" },
        "phase": phase, "load": load, "start_ms": ms, "ms": duration,
        "demand": cfg.demand.model, "target": target(offset+duration) - target(offset)
    })
}

impl super::Generator<'_> {
    pub(super) fn late_offers(&self) -> usize {
        self.local_rejected.values().map(|v| v.generator_late).sum()
    }

    // Drop stale opportunities in groups. Never replay an expired phase, even
    // if a worker was descheduled for its entire duration.
    pub(super) fn discard_before(&mut self, cutoff: u64) {
        let width = self.cfg.sample_ms * MS;
        while let Some(first) = self.arrivals.as_slice().first() {
            if first.at >= cutoff {
                break;
            }
            let bin = first.at / width;
            let stop = cutoff.min((bin + 1) * width);
            // A slight delay usually loses only one or two opportunities.
            // Keep those checks on the current cache lines, but still skip
            // large gaps without scanning the entire expired interval.
            let arrivals = self.arrivals.as_slice();
            let n = arrivals
                .iter()
                .take(8)
                .position(|a| a.at >= stop)
                .unwrap_or_else(|| arrivals.partition_point(|a| a.at < stop));
            self.local_rejected.entry(bin).or_default().generator_late += n;
            self.arrivals.nth(n - 1);
        }
    }

    pub(super) fn generate_open(&mut self, now: u64) -> Result<()> {
        // Even a dispatch within the lag allowance needs a whole µs on the wire.
        let max_lag = self.cfg.demand.lag_ns().min(self.deadline - 1000);
        // Still allow one eligible arrival in this turn. Otherwise a source
        // faster than one tick could spend every tick discarding stale work.
        self.discard_before(now.saturating_sub(max_lag));
        let Some(&a) = self.arrivals.as_slice().first() else {
            return Ok(());
        };
        if a.at > now {
            return Ok(());
        }
        self.arrivals.next();
        let conn = a.conn as usize;
        let p = &self.peers[conn];
        let bin = a.at / (self.cfg.sample_ms * MS);
        // An opportunity is decided once. A blocked client cannot transfer it
        // to another connection, retain it for a wakeup or allocate a wire ID.
        if !p.writable {
            self.local_rejected.entry(bin).or_default().socket_blocked += 1;
        } else if p.outstanding >= p.window.limit {
            self.local_rejected.entry(bin).or_default().window_full += 1;
        } else if a.at < p.window.earliest {
            self.local_rejected.entry(bin).or_default().backoff += 1;
        } else if p.estimate_ns(now) >= self.deadline - (now - a.at) {
            let local = self.local_rejected.entry(bin).or_default();
            local.rejected += 1;
            local.rtt_rejected += 1;
        } else if !self.limit.reserve(1) {
            self.local_rejected.entry(bin).or_default().shared_full += 1;
        } else if self.send_reserved(conn, 1, a.ordinal as usize, now, now - a.at)? == 0 {
            self.local_rejected.entry(bin).or_default().socket_blocked += 1;
        }
        Ok(())
    }
}
