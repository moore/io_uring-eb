//! Optional feedback control. The reactor publishes occupancy and admissions
//! together. The admission-only clock runs entirely on the helper. Hybrid
//! feedback can additionally time a bounded sample of admitted GETs.
use std::{
    io,
    os::fd::AsRawFd,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use clap::Args;
use serde::Serialize;

pub const ADMISSION_TICK_US: u64 = 100_000;

mod probes;
mod retire;
pub use retire::Retirement;

#[derive(Clone, Copy)]
pub enum Schedule {
    Deadlines(Instant),
    Admission,
    Hybrid { audit: bool },
}

#[derive(Args, Debug, Default)]
pub struct AdmissionOptions {
    /// Adapt the global GET limit to this mean queued + active time in microseconds.
    #[arg(
        long,
        default_value_if("preset", "retire", "700"),
        value_parser = clap::value_parser!(u64).range(1..=60_000_000)
    )]
    pub target_us: Option<u64>,
    /// Before enqueue, reject a GET whose wire budget cannot cover the latest mean residence.
    #[arg(long, requires = "feedback")]
    pub predict_budget: bool,
    /// With --clock retire, forget a forecast after this many idle µs (default target, up to 100 ms).
    #[arg(long, requires = "predict_budget", value_parser = clap::value_parser!(u64).range(1..=60_000_000))]
    pub idle_reset_us: Option<u64>,
    /// With --clock retire, average individual and grouped release depths before adjusting the cap.
    #[arg(long, requires = "feedback")]
    pub retire_midpoint: bool,
    /// Fixed global queued + active GET cap, or ceiling for --target-us.
    #[arg(long, default_value_if("preset", "retire", "128"))]
    pub max_outstanding: Option<usize>,
    /// Starting global cap for --target-us (default 32, clipped to the ceiling).
    #[arg(long, requires = "feedback")]
    pub initial_limit: Option<usize>,
    /// Control window in µs (4000 with eight samples, or one 100000 µs tick for admission and hybrid).
    #[arg(long, requires = "target_us", value_parser = clap::value_parser!(u64).range(400..=1_000_000))]
    pub control_us: Option<u64>,
    /// Collect the first 8192 control windows (256 with --clock retire).
    #[arg(long, requires = "feedback")]
    pub control_trace: bool,
    /// Try a bounded REJECTED reply on overload when the stream has room.
    #[arg(long)]
    pub reject_overload: bool,
    /// Divide a shared GET cap across streams with outstanding or readable work.
    #[arg(long)]
    pub fair_share: bool,
}

impl AdmissionOptions {
    pub fn validate(&self, slots: usize) -> Result<()> {
        let ceiling = self.max_outstanding.unwrap_or(slots);
        ensure!(
            !self.fair_share || self.target_us.is_some() || self.max_outstanding.is_some(),
            "--fair-share requires --max-outstanding or --target-us"
        );
        ensure!(
            (1..=slots).contains(&ceiling),
            "max-outstanding must be 1..pipes+queue"
        );
        if let Some(initial) = self.initial_limit {
            ensure!(
                (1..=ceiling).contains(&initial),
                "initial-limit must fit the global cap"
            );
        }
        Ok(())
    }
}

// One store per change in the population, without combining fields from
// different observations. At most 2048 pipes + 2048 queue slots in this mode.
const MASK: u64 = (1 << 48) - 1;

// Read the cap and its matching forecast in a single reactor load.
fn bounds(limit: usize, prediction: Option<u64>) -> u64 {
    debug_assert!(limit <= u16::MAX as usize);
    (prediction.unwrap_or(0).min(MASK) << 16) | limit as u64
}

#[derive(Default, Copy, Clone)]
struct Sample {
    entered: u64,
    outstanding: usize,
}

impl Sample {
    fn encode(self) -> u64 {
        debug_assert!(self.outstanding <= u16::MAX as usize);
        (self.entered << 16) | self.outstanding as u64
    }

    fn decode(word: u64) -> Self {
        Self {
            entered: word >> 16,
            outstanding: word as u16 as usize,
        }
    }

    fn departures_since(self, prev: Self) -> u64 {
        let arrivals = self.entered.wrapping_sub(prev.entered) & MASK;
        arrivals + prev.outstanding as u64 - self.outstanding as u64
    }
}

#[derive(Clone, Copy, Default, Serialize)]
pub struct Report {
    target_us: u64,
    ceiling: usize,
    initial: usize,
    pub limit: usize,
    lowest: usize,
    highest: usize,
    samples: u64,
    sample_interval_us: u64,
    samples_per_window: u64,
    pub windows: u64,
    decreases: u64,
    increases: u64,
    stalls: u64,
    pub(crate) last_mean_us: Option<u64>,
    last_elapsed_us: u64,
    last_departures: u64,
    total_departures: u64,
    total_area_twice_us: u128,
    cpu_us: u64,
}

#[derive(Serialize)]
pub struct Window {
    end_us: u64,
    elapsed_us: u64,
    // A one-tick window uses just these two boundary samples. Longer
    // windows integrate intermediate samples as well.
    #[serde(skip_serializing_if = "Option::is_none")]
    occupancy: Option<[usize; 2]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    probe: Option<probes::Observation>,
    area_twice_us: u128,
    exits: u64,
    pressure: bool,
    limit: usize,
    next_limit: usize,
    next_mean_us: Option<u64>,
}

struct Policy {
    report: Report,
    stalled_us: u64,
    largest_peer: usize,
}

impl Policy {
    fn new(target_us: u64, initial: usize, ceiling: usize) -> Self {
        Self {
            report: Report {
                target_us,
                ceiling,
                initial,
                limit: initial,
                lowest: initial,
                highest: initial,
                ..Report::default()
            },
            stalled_us: 0,
            largest_peer: 0,
        }
    }

    // Time-weighted mean outstanding / departure rate. Include exits after
    // expiry and disconnect, never count work shed before admission.
    fn update(
        &mut self,
        elapsed_us: u64,
        area_twice: u128,
        exits: u64,
        pressure: bool,
        observed: Option<u64>,
    ) {
        let r = &mut self.report;
        let old = r.limit;
        let target = r.target_us;
        r.windows += 1;
        r.last_elapsed_us = elapsed_us;
        r.last_departures = exits;
        r.total_departures += exits;
        r.total_area_twice_us += area_twice;
        r.last_mean_us = None;
        if exits == 0 {
            if area_twice == 0 {
                self.stalled_us = 0;
                return;
            }
            self.stalled_us = self.stalled_us.saturating_add(elapsed_us);
            if self.stalled_us >= target {
                r.stalls += 1;
                // A single stuck stream must not consume every slot after
                // contraction. A caller explicitly requesting one slot
                // still gets a strict one-slot ceiling.
                let reserve = (self.largest_peer + 1).min(r.ceiling);
                r.limit = old.div_ceil(2).max(reserve);
                self.stalled_us = 0;
            }
        } else {
            self.stalled_us = 0;
            let mean = observed.unwrap_or_else(|| occupancy_mean(area_twice, exits));
            r.last_mean_us = Some(mean);
            // When substituting a better estimate, use that mean for
            // the occupancy guard too. Empty boundaries can miss a burst.
            let occupied = observed.map_or(area_twice, |us| 2 * us as u128 * exits as u128);
            // A dead band and bounded adjustment avoid reacting to every
            // fluctuation. Never grow an idle limit without demand.
            if mean > target + target / 10
                && (pressure || occupied >= old as u128 * elapsed_us as u128)
            {
                let desired = ((exits as u128 * target as u128) / elapsed_us as u128)
                    .min(r.ceiling as u128) as usize;
                r.limit = desired.min(old - 1).max(old.div_ceil(2));
            } else if pressure && mean < target - target / 10 {
                r.limit = (old + (old / 16).max(1)).min(r.ceiling);
            }
        }
        r.decreases += u64::from(r.limit < old);
        r.increases += u64::from(r.limit > old);
        r.lowest = r.lowest.min(r.limit);
        r.highest = r.highest.max(r.limit);
    }
}

fn occupancy_mean(area_twice: u128, exits: u64) -> u64 {
    (area_twice / (2 * exits as u128)).min(u64::MAX as u128) as u64
}

struct Shared {
    probes: Option<probes::Shared>,
    snapshot: AtomicU64,
    largest_peer: AtomicUsize,
    clock_us: AtomicU64,
    pressure: AtomicBool,
    bounds: AtomicU64,
    predict: bool,
    stop: AtomicBool,
    // Only the helper and optional JSON reporting path touch this mutex.
    report: Mutex<Report>,
}

pub struct Controller {
    shared: Arc<Shared>,
    selector: probes::Selector,
    worker: Option<JoinHandle<Vec<Window>>>,
    shutdown: Option<io::PipeWriter>,
    pub history: Vec<Window>,
}

impl Controller {
    pub fn start(
        options: &AdmissionOptions,
        slots: usize,
        schedule: Schedule,
    ) -> Result<Option<Self>> {
        options.validate(slots)?;
        let Some(target) = options.target_us else {
            return Ok(None);
        };
        let ceiling = options.max_outstanding.unwrap_or(slots);
        let initial = options.initial_limit.unwrap_or(32.min(ceiling));
        let (reactor_epoch, probes) = match schedule {
            Schedule::Deadlines(start) => (Some(start), None),
            Schedule::Admission => (None, None),
            Schedule::Hybrid { audit } => (None, Some(probes::Shared::new(audit))),
        };
        let mut policy = Policy::new(target, initial, ceiling);
        let (interval, samples) = if reactor_epoch.is_some() {
            (options.control_us.unwrap_or(4000) / 8, 8)
        } else {
            (ADMISSION_TICK_US, 1)
        };
        policy.report.sample_interval_us = interval;
        policy.report.samples_per_window = samples;
        let shared = Arc::new(Shared {
            probes,
            snapshot: AtomicU64::new(0),
            largest_peer: AtomicUsize::new(0),
            clock_us: AtomicU64::new(0),
            pressure: AtomicBool::new(false),
            bounds: AtomicU64::new(bounds(initial, None)),
            predict: options.predict_budget,
            stop: AtomicBool::new(false),
            report: Mutex::new(policy.report),
        });
        let state = Arc::clone(&shared);
        let trace = options.control_trace;
        let (cancel, shutdown) = if reactor_epoch.is_none() {
            let (read, write) = io::pipe()?;
            (Some(read), Some(write))
        } else {
            (None, None)
        };
        let worker = thread::Builder::new()
            .name("admission".into())
            .spawn(move || sample(&state, policy, reactor_epoch, trace, cancel))?;
        Ok(Some(Self {
            shared,
            selector: probes::Selector::default(),
            worker: Some(worker),
            shutdown,
            history: Vec::new(),
        }))
    }

    pub fn last_tick_us(&self) -> u64 {
        self.shared.clock_us.load(Ordering::Relaxed)
    }

    pub fn select_probe(&mut self) -> bool {
        let shared = self.shared.probes.as_ref().expect("hybrid clock");
        self.selector
            .select(shared, self.shared.pressure.load(Ordering::Relaxed))
    }

    pub fn record_probe(&mut self, sampled: bool, us: u64) {
        let shared = self.shared.probes.as_ref().expect("hybrid clock");
        self.selector.exit(shared, sampled, us);
    }

    pub fn drained(&self) {
        self.shared.probes.as_ref().expect("hybrid clock").drained();
    }

    pub fn bounds(&self) -> (usize, u64) {
        let word = self.shared.bounds.load(Ordering::Relaxed);
        (word as u16 as usize, word >> 16)
    }

    pub fn limit(&self) -> usize {
        self.bounds().0
    }

    pub fn publish(&self, entered: u64, outstanding: usize) {
        self.shared.snapshot.store(
            Sample {
                entered,
                outstanding,
            }
            .encode(),
            Ordering::Relaxed,
        );
    }

    pub fn limited(&self) {
        self.shared.pressure.store(true, Ordering::Relaxed);
    }

    pub fn largest_peer(&self, held: usize) {
        self.shared.largest_peer.store(held, Ordering::Relaxed);
    }

    pub fn report(&self) -> Report {
        *self.shared.report.lock().unwrap()
    }

    pub fn stop(&mut self) {
        if let Some(worker) = self.worker.take() {
            self.shared.stop.store(true, Ordering::Release);
            if self.shutdown.take().is_none() {
                worker.thread().unpark();
            }
            self.history = worker.join().expect("admission worker failed");
        }
    }
}

impl Drop for Controller {
    fn drop(&mut self) {
        self.stop();
    }
}

// park_timeout computes an absolute timeout with another clock read on
// Linux. A relative poll times out once per tick, or wakes immediately on
// POLLHUP when the owner closes the other end at shutdown.
fn wait_tick(cancel: &io::PipeReader, interval: Duration) -> bool {
    let mut fd = crate::net::interest(cancel.as_raw_fd(), libc::POLLIN);
    loop {
        // SAFETY: fd is one live, writable pollfd for the duration of poll.
        match unsafe { libc::poll(&mut fd, 1, interval.as_millis() as i32) } {
            0 => return true,
            -1 => {
                let err = io::Error::last_os_error();
                assert_eq!(
                    err.kind(),
                    io::ErrorKind::Interrupted,
                    "sampler poll: {err}"
                );
            }
            _ => return false,
        }
    }
}

fn sample(
    shared: &Shared,
    mut policy: Policy,
    reactor_epoch: Option<Instant>,
    trace: bool,
    cancel: Option<io::PipeReader>,
) -> Vec<Window> {
    let mut history = Vec::new();
    let mut reader = probes::Reader::default();
    let interval = Duration::from_micros(policy.report.sample_interval_us);
    let mut prev = Sample::decode(shared.snapshot.load(Ordering::Relaxed));
    let mut last = Instant::now();
    let epoch = reactor_epoch.unwrap_or(last);
    let mut elapsed = 0;
    let mut area = 0;
    let mut exits = 0;
    while !shared.stop.load(Ordering::Acquire) {
        if let Some(reader) = &cancel {
            if !wait_tick(reader, interval) {
                break;
            }
        } else {
            thread::park_timeout(interval);
        }
        if shared.stop.load(Ordering::Acquire) {
            break;
        }
        let now = Instant::now();
        let end_us = now.duration_since(epoch).as_micros() as u64;
        shared.clock_us.store(end_us, Ordering::Relaxed);
        let current = Sample::decode(shared.snapshot.load(Ordering::Relaxed));
        let dt = now.duration_since(last).as_micros() as u64;
        if dt == 0 {
            continue;
        }
        let before = prev.outstanding;
        elapsed += dt;
        area += (current.outstanding + before) as u128 * dt as u128;
        exits += current.departures_since(prev);
        prev = current;
        last = now;
        policy.report.samples += 1;
        if policy
            .report
            .samples
            .is_multiple_of(policy.report.samples_per_window)
        {
            let pressure = shared.pressure.swap(false, Ordering::Relaxed);
            let limit = policy.report.limit;
            let probe = shared.probes.as_ref().map(|p| {
                reader.observe(p, policy.report.windows + 1, exits, limit, pressure, area)
            });
            let observed = probe.and_then(probes::Observation::mean);
            policy.largest_peer = shared.largest_peer.load(Ordering::Relaxed);
            policy.update(elapsed, area, exits, pressure, observed);
            // No usable observation means no age-based refusal next window.
            // This also lets an idle or fully shedding server recover.
            let prediction = policy.report.last_mean_us.filter(|_| shared.predict);
            shared
                .bounds
                .store(bounds(policy.report.limit, prediction), Ordering::Relaxed);
            if trace && history.len() < 8192 {
                history.push(Window {
                    end_us,
                    elapsed_us: elapsed,
                    probe,
                    occupancy: reactor_epoch
                        .is_none()
                        .then_some([before, current.outstanding]),
                    area_twice_us: area,
                    exits,
                    pressure,
                    limit,
                    next_limit: policy.report.limit,
                    next_mean_us: policy.report.last_mean_us,
                });
            }
            *shared.report.lock().unwrap() = policy.report;
            elapsed = 0;
            area = 0;
            exits = 0;
        }
    }
    policy.report.cpu_us = crate::net::thread_cpu_us();
    *shared.report.lock().unwrap() = policy.report;
    history
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coherent_counts_include_abandoned_requests_and_wrap() {
        let a = Sample {
            entered: MASK - 1,
            outstanding: 32,
        };
        let b = Sample {
            entered: 1,
            outstanding: 29,
        };
        assert_eq!(
            Sample::decode(b.encode()).departures_since(Sample::decode(a.encode())),
            6
        );
        let c = Sample {
            entered: 1,
            outstanding: 0,
        };
        assert_eq!(c.departures_since(b), 29);
    }

    #[test]
    fn accounts_for_all_work_and_actual_elapsed_time() {
        // Mean occupancy 50, 250 departures in 5ms => 1ms residence.
        let mut policy = Policy::new(500, 50, 100);
        policy.update(5_000, 2 * 50 * 5_000, 250, true, None);
        assert_eq!(policy.report.last_mean_us, Some(1000));
        assert_eq!(policy.report.limit, 25);
        policy.update(5_000, 2 * 25 * 5_000, 250, true, None);
        assert_eq!(policy.report.limit, 25);
        policy.update(5_000, 2 * 25 * 5_000, 500, true, None);
        assert_eq!(policy.report.limit, 26);
        assert_eq!((policy.report.decreases, policy.report.increases), (1, 1));
    }

    #[test]
    fn bounded_feedback_leaves_idle_and_near_target_limits_alone() {
        let mut policy = Policy::new(500, 8, 9);
        policy.update(4000, 0, 0, false, None);
        policy.update(4000, 2 * 2 * 4000, 80, false, None);
        assert_eq!(policy.report.limit, 8);
        for exits in [60, 64, 70] {
            policy.update(4000, 2 * 8 * 4000, exits, true, None);
            assert_eq!(policy.report.limit, 8);
        }
        for _ in 0..8 {
            policy.update(4000, 2 * 8 * 4000, 200, true, None);
        }
        assert_eq!(policy.report.limit, 9);
        policy.update(4000, 2 * 9 * 4000, 1, true, None);
        assert_eq!(policy.report.limit, 5);
        for _ in 0..8 {
            policy.update(4000, 2 * 4000, 1, true, None);
        }
        assert_eq!(policy.report.limit, 1);
    }

    #[test]
    fn a_stall_shrinks_after_target_and_can_recover() {
        let mut policy = Policy::new(2000, 32, 32);
        policy.update(1000, 64 * 1000, 0, true, None);
        assert_eq!(policy.report.limit, 32);
        policy.update(1000, 64 * 1000, 0, true, None);
        assert_eq!((policy.report.limit, policy.report.stalls), (16, 1));
        policy.update(4000, 32 * 4000, 100, true, None);
        assert_eq!(policy.report.limit, 17);
    }

    #[test]
    fn reserve_never_exceeds_the_configured_ceiling() {
        let mut policy = Policy::new(500, 6, 8);
        policy.largest_peer = 5;
        policy.update(4000, 10 * 4000, 0, true, None);
        assert_eq!(policy.report.limit, 6);
        policy.largest_peer = 8;
        policy.update(4000, 16 * 4000, 0, true, None);
        assert_eq!(policy.report.limit, 8);
        let mut single = Policy::new(500, 1, 1);
        single.largest_peer = 1;
        single.update(4000, 2 * 4000, 0, true, None);
        assert_eq!(single.report.limit, 1);
    }

    #[test]
    fn invalid_global_bounds_fail_before_serving() {
        for (initial, ceiling) in [(0, 32), (4, 0), (9, 8), (1, 33)] {
            let options = AdmissionOptions {
                initial_limit: Some(initial),
                max_outstanding: Some(ceiling),
                target_us: Some(700),
                ..AdmissionOptions::default()
            };
            assert!(options.validate(32).is_err());
        }
        assert!(AdmissionOptions::default().validate(32).is_ok());
    }

    #[test]
    fn helper_observes_a_stall_and_stops_cleanly() -> Result<()> {
        let opts = AdmissionOptions {
            target_us: Some(500),
            control_us: Some(800),
            control_trace: true,
            ..AdmissionOptions::default()
        };
        let start = Instant::now();
        let mut worker = Controller::start(&opts, 32, Schedule::Deadlines(start))?.unwrap();
        worker.publish(32, 32);
        while worker.limit() == 32 && start.elapsed() < Duration::from_secs(1) {
            thread::sleep(Duration::from_millis(1));
        }
        worker.stop();
        worker.stop();
        assert!(worker.limit() < 32);
        assert_eq!(worker.report().windows as usize, worker.history.len());
        assert!(worker.last_tick_us() > 0);
        Ok(())
    }

    #[test]
    fn admission_only_uses_one_100ms_sample_per_decision() -> Result<()> {
        let opts = AdmissionOptions {
            target_us: Some(700),
            control_trace: true,
            ..AdmissionOptions::default()
        };
        let mut worker = Controller::start(&opts, 32, Schedule::Admission)?.unwrap();
        worker.publish(32, 32);
        let start = Instant::now();
        while worker.limit() == 32 && start.elapsed() < Duration::from_secs(2) {
            thread::sleep(Duration::from_millis(2));
        }
        worker.stop();
        let r = worker.report();
        assert_eq!((r.sample_interval_us, r.samples_per_window), (100_000, 1));
        assert_eq!(r.windows, r.samples);
        assert_eq!(r.windows as usize, worker.history.len());
        assert!(r.stalls >= 1 && r.limit < 32);
        let first = &worker.history[0];
        assert!(first.elapsed_us >= 100_000);
        assert_eq!(first.end_us, first.elapsed_us);
        let [a, b] = first.occupancy.unwrap();
        assert_eq!(b, 32);
        assert_eq!(
            first.area_twice_us,
            (a + b) as u128 * first.elapsed_us as u128
        );
        assert_eq!(first.exits, 0);
        Ok(())
    }

    #[test]
    fn probe_mean_replaces_a_spurious_zero_and_does_not_leak_into_the_next_tick() {
        let mut policy = Policy::new(100, 32, 128);
        policy.update(100_000, 0, 10_000, false, Some(200));
        assert_eq!(
            (policy.report.last_mean_us, policy.report.limit),
            (Some(200), 16)
        );
        policy.update(100_000, 0, 10_000, false, None);
        assert_eq!(policy.report.last_mean_us, Some(0));
    }

    #[test]
    fn admission_only_controls_a_mean_without_per_request_timestamps() {
        let mut policy = Policy::new(175, 64, 128);
        // 64 outstanding at 200k exits/s implies 320 µs. Limit to 35.
        policy.update(100_000, 2 * 64 * 100_000, 20_000, true, None);
        assert_eq!(
            (policy.report.last_mean_us, policy.report.limit),
            (Some(320), 35)
        );
        // An idle window carries no evidence for growth.
        policy.update(100_000, 0, 0, false, None);
        assert_eq!(policy.report.limit, 35);
        policy.update(100_000, 2 * 35 * 100_000, 35_000, true, None);
        assert_eq!(
            (policy.report.last_mean_us, policy.report.limit),
            (Some(100), 37)
        );
    }
}
