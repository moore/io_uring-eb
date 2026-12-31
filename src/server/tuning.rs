//! Machine-local estimates used only at startup. The real client's
//! round trip remains unknown to the server.
mod query;
mod rings;
mod submit;
mod topology;
mod wait;
use std::{
    io::{self, Read, Write},
    net::{Ipv4Addr, TcpListener, TcpStream},
    time::{Duration, Instant},
};
use wait::{Check, WaitCost};

use serde::Serialize;

// A wakeup mask occupies one byte per set of destinations.
pub(super) const MAX_QUERIES: usize = u8::BITS as usize;
pub(super) const MAX_WRITERS: usize = u8::BITS as usize;

// The normal CLI never registers these arguments. Tests and the separate
// experiment build can isolate one choice without forking the server.
#[derive(Debug, Default, clap::Args)]
pub(super) struct Fixed {
    #[arg(long)]
    pub initial_limit: Option<usize>,
    /// Keep admission at this exact limit while still measuring retirement.
    #[arg(long, conflicts_with = "initial_limit")]
    pub fixed_limit: Option<usize>,
    #[arg(long)]
    pub max_outstanding: Option<usize>,
    #[arg(long)]
    pub write_batch: Option<usize>,
    #[arg(long)]
    pub writers: Option<usize>,
    #[arg(long)]
    pub per_connection: Option<usize>,
    #[arg(long)]
    pub depth: Option<usize>,
    #[arg(long)]
    pub buffers: Option<usize>,
    #[arg(long)]
    pub receive_polls: Option<usize>,
    #[arg(long)]
    pub event_burst: Option<usize>,
    #[arg(long)]
    pub read_bytes: Option<usize>,
    #[arg(long)]
    pub accept_burst: Option<usize>,
    #[arg(long)]
    pub receipt_burst: Option<usize>,
    #[arg(long)]
    pub query_burst: Option<usize>,
    #[arg(long)]
    pub collect_burst: Option<usize>,
    #[arg(long)]
    pub output_burst: Option<usize>,

    #[arg(long)]
    pub query_spins: Option<usize>,
    #[arg(long)]
    pub writer_spins: Option<usize>,
    #[arg(long)]
    pub frames_per_write: Option<usize>,
}

#[derive(Debug, Default, Serialize)]
pub(super) struct Calibration {
    pub probe_us: u64,
    pub wait: Option<WaitCost>,
    pub query_ns: Option<u64>,
    submission: Option<submit::Submission>,
    pub send_ns: Option<u64>,
    pub receive_ns: Option<u64>,
    pub socket_bytes: Option<usize>,
    pub parallelism: usize,
    pub allowed_cores: Option<usize>,
}

impl Calibration {
    pub fn measure(frame_bytes: usize) -> Self {
        let start = Instant::now();
        Self::probe(frame_bytes, start, start + Duration::from_millis(250))
    }

    fn probe(frame_bytes: usize, start: Instant, end: Instant) -> Self {
        if start >= end {
            return Self {
                parallelism: 1,
                ..Self::default()
            };
        }
        let parallelism = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1);
        let allowed_cores = topology::physical(end, parallelism);
        let (send_ns, receive_ns, socket_bytes) = socket_cost(frame_bytes, end)
            .map(|(send, receive, bytes)| (Some(send), Some(receive), Some(bytes)))
            .unwrap_or_default();
        let query_ns = if frame_bytes > crate::wire::HEADER {
            query::measure(frame_bytes, end).ok()
        } else {
            None
        };
        let submission = submit::Submission::measure(end).ok();
        let wait = WaitCost::measure(end).ok();
        Self {
            wait,
            submission,
            query_ns,
            probe_us: start.elapsed().as_micros() as u64,
            send_ns,
            receive_ns,
            socket_bytes,
            parallelism,
            allowed_cores,
        }
    }

    fn writer_hint(&self, queries: usize) -> Option<usize> {
        // Estimate the interval between results assuming balanced query
        // work. Scale both sides by M to preserve fractional nanoseconds.
        let queries = queries as u128;
        let send = u128::from(self.send_ns?) * queries;
        let upstream =
            (u128::from(self.receive_ns?) * queries).max(u128::from(self.query_ns.unwrap_or(0)));
        if send <= upstream {
            return Some(1);
        }
        // Evenly splitting the measured cost over n writers saves
        // send/(n-1) - send/n per GET over n-1 writers. Stop at the
        // first saving no greater than one upstream service interval.
        // Include that writer to leave room for uneven socket loads.
        // Compare products so rounding cannot move the crossover.
        let count = (2..MAX_WRITERS)
            .find(|&n| send <= upstream * n as u128 * (n - 1) as u128)
            .unwrap_or(MAX_WRITERS);
        Some(count)
    }

    fn writers(&self, connections: usize, queries: usize) -> usize {
        // Reserve a receiver and all query workers within the process's
        // CPU allocation. Never reassign a live socket.
        let cores = self.allowed_cores.unwrap_or(1).min(self.parallelism);
        let spare = cores.saturating_sub(1 + queries).max(1);
        self.writer_hint(queries)
            .unwrap_or(1)
            .min(spare)
            .min(connections)
            .max(1)
    }

    // The cost includes draining the peer and is an approximate pace.
    // Round the estimate up to the next power of two to keep small timing
    // differences from changing the seed. The caller allows at most one
    // response pool of work until we have actual retirement measurements.
    pub fn initial(&self, target_us: u64, writers: usize, depth: usize, ceiling: usize) -> usize {
        let Some(cost) = self.send_ns else {
            return depth.min(ceiling);
        };
        let slots = u128::from(target_us) * 1000 * writers as u128 / u128::from(cost);
        slots.next_power_of_two().min(ceiling as u128) as usize
    }
}

fn socket_cost(frame_bytes: usize, end: Instant) -> io::Result<(u64, u64, usize)> {
    if Instant::now() >= end {
        return Err(io::ErrorKind::TimedOut.into());
    }
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    listener.set_nonblocking(true)?;
    let left = end.saturating_duration_since(Instant::now());
    let mut rx = TcpStream::connect_timeout(&listener.local_addr()?, left)?;
    let mut tx = listener.accept()?.0;
    tx.set_nodelay(true)?;
    tx.set_nonblocking(true)?;
    rx.set_nonblocking(true)?;

    // One local send and the peer's drain. A short or blocked exchange
    // invalidates the hint. Avoid large, unbounded preflight transfers.
    let data = vec![0; frame_bytes.min(8192)];
    let mut dst = vec![0; data.len()];
    let send = median_cost(end, || {
        tx.write_all(&data)?;
        rx.read_exact(&mut dst)
    })?;

    // Keep the receive queue readable throughout. Charge one readiness
    // check and one fixed-size GET read. Exclude the peer's writes.
    let reactor = crate::net::Reactor::new()?;
    reactor.add(&rx, 1)?;
    let mut events = Vec::with_capacity(1);
    let mut query = crate::wire::query(1, 1, 1);
    tx.write_all(&query.repeat(SAMPLES * GROUP))?;
    let receive = median_cost(end, || {
        reactor.wait(&mut events, Some(&Default::default()))?;
        if events.is_empty() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        rx.read_exact(&mut query)
    })?;
    Ok((
        send,
        receive,
        socket2::SockRef::from(&tx).send_buffer_size()?,
    ))
}

const SAMPLES: usize = 5;
const GROUP: usize = 32;

fn median_cost(end: Instant, mut operation: impl FnMut() -> io::Result<()>) -> io::Result<u64> {
    let mut samples = [0; SAMPLES];
    for sample in &mut samples {
        let start = Instant::now();
        if start >= end {
            return Err(io::ErrorKind::TimedOut.into());
        }
        for _ in 0..GROUP {
            operation()?;
        }
        let now = Instant::now();
        if now >= end {
            return Err(io::ErrorKind::TimedOut.into());
        }
        *sample = ((now - start).as_nanos() / GROUP as u128).max(1) as u64;
    }
    samples.sort_unstable();
    Ok(samples[samples.len() / 2])
}

// A fixed number of queue slots and a firm byte limit bound all live
// decisions. Keep the generated settings separate from the CLI.
#[derive(Debug, Serialize)]
pub(super) struct Plan {
    /// Zero identifies the original hash fixture.
    pub lsm_tables: u32,
    pub calibration: Calibration,
    pub fallbacks: Vec<&'static str>,
    pub frame_bytes: usize,
    pub buffers: usize,
    pub preallocate: usize,
    pub depth: usize,
    pub ring_depth: usize,
    pub receive_polls: usize,
    pub event_burst: usize,
    pub read_bytes: usize,
    pub accept_burst: super::width::Width,
    pub receipt_burst: super::width::Width,
    pub query_burst: super::width::Width,
    pub collect_burst: super::width::Width,
    pub output_burst: super::width::Width,

    pub query_spins: usize,
    pub writer_spins: usize,
    pub fixed_writer_spin: bool,
    pub per_connection: usize,
    pub writer_hint: Option<usize>,
    pub queries: usize,
    pub writers: usize,
    pub cpu_map: Option<super::placement::Resolved>,
    pub write_batch: usize,
    pub fixed_batch: bool,
    pub gather: super::send::Gather,
    pub channel_capacity: usize,
    pub initial_limit: usize,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub(super) struct Resources {
    pub id: usize,
    pub buffers: usize,
    pub preallocate: usize,
    pub depth: usize,
    pub ring_depth: usize,
}

// Assign remainders in the same order for every budget. This preserves
// preallocate <= buffers and depth <= ring_depth <= buffers per worker.
pub(super) fn share(total: usize, n: usize, i: usize) -> usize {
    total / n + usize::from(i < total % n)
}

impl Plan {
    pub fn resources(&self, id: usize) -> Resources {
        let local = |total| share(total, self.queries, id);
        Resources {
            id,
            buffers: local(self.buffers),
            preallocate: local(self.preallocate),
            depth: local(self.depth),
            ring_depth: local(self.ring_depth),
        }
    }

    #[cfg(test)]
    pub fn resolve(
        cfg: &super::Config,
        frame_bytes: usize,
        calibration: Calibration,
    ) -> anyhow::Result<Self> {
        Self::for_snapshot(cfg, frame_bytes, calibration, 0)
    }

    pub fn for_snapshot(
        cfg: &super::Config,
        frame_bytes: usize,
        calibration: Calibration,
        lsm_tables: u32,
    ) -> anyhow::Result<Self> {
        use super::{BATCH, MAX_CONNECTIONS};
        use anyhow::ensure;
        let queries = cfg.placement.queries();
        ensure!(
            (1..=MAX_QUERIES).contains(&queries),
            "--queries must be 1..{MAX_QUERIES}"
        );
        let automatic = calibration.writers(cfg.max_connections, queries);
        let (writers, cpu_map) =
            cfg.placement
                .resolve(automatic, cfg.fixed.writers, cfg.max_connections)?;
        ensure!(
            (1..=MAX_WRITERS).contains(&writers),
            "writers must be 1..{MAX_WRITERS}"
        );
        let write_batch = cfg.fixed.write_batch.unwrap_or_else(|| {
            let sockets = cfg.max_connections.div_ceil(writers);
            let sends = calibration.initial(cfg.admission.target_us, 1, BATCH, BATCH);
            let economical = calibration
                .submission
                .as_ref()
                .map_or_else(|| sends.isqrt(), |s| s.width);
            economical.min(sockets).min(sends).max(1)
        });
        ensure!(
            (1..=BATCH).contains(&write_batch),
            "write-batch must be 1..{BATCH}"
        );
        ensure!(
            (1..=MAX_CONNECTIONS).contains(&cfg.max_connections),
            "max-connections must be 1..{MAX_CONNECTIONS}"
        );
        let allowed = (cfg.outbound / frame_bytes).min(2048);
        ensure!(
            allowed >= 2,
            "two full response frames require --outbound of at least {} bytes",
            2 * frame_bytes
        );
        let buffers = cfg.fixed.buffers.unwrap_or(allowed);
        ensure!(
            (2..=allowed).contains(&buffers),
            "buffers must be 2..{allowed}"
        );
        ensure!(
            buffers >= 2 * queries,
            "{queries} query workers need at least {} response buffers and --outbound of at least {} bytes",
            2 * queries,
            2 * queries * frame_bytes
        );
        let local_cap = buffers / queries / 2;
        let per_connection = cfg.fixed.per_connection.unwrap_or(local_cap);
        ensure!(
            (1..=local_cap).contains(&per_connection),
            "--per-connection must be at least 1 and at most half the smallest query buffer pool ({local_cap})"
        );
        // The admission window is global and independent of how we
        // partition the existing pool. Preserve the single-worker ceiling.
        let global_share = cfg.fixed.per_connection.unwrap_or(buffers / 2);
        let channel_capacity = cfg
            .fixed
            .max_outstanding
            .unwrap_or_else(|| cfg.max_connections.saturating_mul(global_share).min(4096));
        ensure!(
            (1..=4096).contains(&channel_capacity),
            "max-outstanding must be 1..4096"
        );
        // Separate the ring allocation (fixed for its lifetime) from the
        // active read limit. Reserve only what the buffers and channels
        // can support. Empty LSM values still require index reads.
        let ring_depth = cfg.fixed.depth.unwrap_or_else(|| {
            if frame_bytes == crate::wire::HEADER && lsm_tables == 0 {
                queries
            } else {
                buffers.min(channel_capacity).max(queries)
            }
        });
        ensure!(
            (queries..=buffers).contains(&ring_depth),
            "depth must fit the buffer pool with at least one slot per query worker"
        );
        // At startup allow one full dispatch turn. Admitted work also
        // includes replies, so read depth alone must not cap the window.
        let initial_limit = cfg
            .fixed
            .fixed_limit
            .or(cfg.fixed.initial_limit)
            .unwrap_or_else(|| {
                calibration.initial(
                    cfg.admission.target_us,
                    writers,
                    ring_depth.isqrt(),
                    channel_capacity.min(buffers).min(BATCH),
                )
            });
        ensure!(
            (1..=channel_capacity).contains(&initial_limit),
            "admission limit must fit max-outstanding"
        );
        // Start with room for reads and replies in equal proportions.
        // A burst of waiting reads can borrow more on the next turn.
        let depth = cfg
            .fixed
            .depth
            .unwrap_or(initial_limit.div_ceil(2).clamp(queries, ring_depth));
        let preallocate = if cfg.fixed.buffers.is_some() {
            buffers
        } else if frame_bytes == crate::wire::HEADER {
            0
        } else {
            initial_limit.min(buffers)
        };
        let mut fallbacks = Vec::new();
        if cfg.fixed.writers.is_none()
            && cpu_map.as_ref().is_none_or(|m| m.automatic_writers)
            && (calibration.allowed_cores.is_none() || calibration.receive_ns.is_none())
        {
            fallbacks.push("CPU or TCP estimate unavailable, use one writer");
        }
        if cfg.fixed.fixed_limit.is_none()
            && cfg.fixed.initial_limit.is_none()
            && calibration.send_ns.is_none()
        {
            fallbacks.push("TCP estimate unavailable, seed from ring capacity");
        }
        if frame_bytes > crate::wire::HEADER && calibration.query_ns.is_none() {
            fallbacks.push("lookup estimate unavailable, use the receive estimate");
        }
        if cfg.fixed.write_batch.is_none() && calibration.submission.is_none() {
            fallbacks.push("ring costs unavailable, use square root of estimated sends");
        }
        let cpus = calibration
            .allowed_cores
            .unwrap_or(0)
            .min(calibration.parallelism);
        let roles = 1 + queries + writers;
        if calibration.wait.is_none() || cpus <= 1 {
            fallbacks.push("wake estimate or second CPU unavailable, park on idle");
        } else if cpus < roles {
            fallbacks.push("CPU shared across roles, prorate polling budgets");
        }
        let receive_polls = cfg.fixed.receive_polls.unwrap_or_else(|| {
            calibration.idle_turns(roles, cfg.admission.target_us, Check::Receiver)
        });
        ensure!(
            receive_polls <= u16::MAX as usize,
            "receive-polls is too large"
        );
        let query_spins = cfg.fixed.query_spins.unwrap_or_else(|| {
            calibration.idle_turns(roles, cfg.admission.target_us, Check::Query)
        });
        let writer_spins = cfg.fixed.writer_spins.unwrap_or_else(|| {
            calibration.idle_turns(roles, cfg.admission.target_us, Check::Writer)
        });
        ensure!(
            query_spins.max(writer_spins) <= u16::MAX as usize,
            "channel spin budget is too large"
        );
        // One ready group per turn, balanced against giving the
        // receiver a chance to retire completed work between groups.
        let event_burst = cfg
            .fixed
            .event_burst
            .unwrap_or_else(|| initial_limit.isqrt().next_power_of_two().min(BATCH));
        ensure!(
            (1..=BATCH).contains(&event_burst),
            "event-burst must be 1..{BATCH}"
        );
        let read_bytes = cfg.fixed.read_bytes.unwrap_or_else(|| {
            use crate::wire::{MAX_KEY, QUERY, REQUEST};
            initial_limit
                .saturating_mul(QUERY)
                .clamp(MAX_KEY + REQUEST, super::READ_CAPACITY)
        });
        ensure!(
            (1..=super::READ_CAPACITY).contains(&read_bytes),
            "read-bytes out of range"
        );
        if cfg.fixed.frames_per_write.is_none() && calibration.socket_bytes.is_none() {
            fallbacks.push("TCP send buffer unavailable, use outbound byte budget");
        }
        let gather = super::send::Gather::new(
            cfg.fixed.frames_per_write,
            calibration
                .socket_bytes
                .unwrap_or(cfg.outbound)
                .min(cfg.outbound),
        )?;
        use super::width::Width;
        Ok(Self {
            accept_burst: Width::turn(cfg.fixed.accept_burst, BATCH)?,
            receipt_burst: Width::turn(cfg.fixed.receipt_burst, BATCH * MAX_WRITERS)?,
            query_burst: Width::turn(cfg.fixed.query_burst, BATCH)?,
            collect_burst: Width::turn(cfg.fixed.collect_burst, BATCH)?,
            // Give newly arrived replies a chance to join a socket's
            // queue and release receipts after one economical group.
            // The experiment can still test several groups per turn.
            output_burst: Width::turn(
                cfg.fixed.output_burst,
                if cfg.fixed.output_burst.is_some() {
                    BATCH
                } else {
                    write_batch
                },
            )?,
            gather,
            lsm_tables,
            fallbacks,
            writer_hint: calibration.writer_hint(queries),
            cpu_map,
            calibration,
            frame_bytes,
            buffers,
            preallocate,
            depth,
            ring_depth,
            receive_polls,
            event_burst,
            read_bytes,
            query_spins,
            writer_spins,
            fixed_writer_spin: cfg.fixed.writer_spins.is_some(),
            per_connection,
            queries,
            writers,
            write_batch,
            fixed_batch: cfg.fixed.write_batch.is_some(),
            channel_capacity,
            initial_limit,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn config(args: &[&str]) -> crate::server::Config {
        use crate::{Cli, Command};
        use clap::Parser;
        let cli = Cli::parse_from(
            ["test", "serve", "snapshot"]
                .into_iter()
                .chain(args.iter().copied()),
        );
        let Command::Serve(cfg) = cli.command else {
            unreachable!()
        };
        cfg
    }

    #[test]
    fn uneven_shares_preserve_global_pools_and_channel_ceiling() -> anyhow::Result<()> {
        let cfg = config(&[
            "--queries",
            "3",
            "--outbound",
            "1100",
            "--max-connections",
            "4",
            "--initial-limit",
            "7",
        ]);
        let plan = Plan::resolve(&cfg, 100, Default::default())?;
        assert_eq!((plan.per_connection, plan.channel_capacity), (1, 20));
        let local = (0..plan.queries)
            .map(|id| {
                let r = plan.resources(id);
                (r.id, r.buffers, r.preallocate, r.depth, r.ring_depth)
            })
            .collect::<Vec<_>>();
        assert_eq!(local, [(0, 4, 3, 2, 4), (1, 4, 2, 1, 4), (2, 3, 2, 1, 3)]);
        Ok(())
    }

    #[test]
    fn each_worker_needs_a_ring_slot_even_with_a_single_live_request() -> anyhow::Result<()> {
        let cfg = config(&["--queries", "3", "--max-outstanding", "1"]);
        let plan = Plan::resolve(&cfg, 100, Default::default())?;
        assert_eq!((plan.channel_capacity, plan.preallocate), (1, 1));
        assert_eq!((plan.depth, plan.ring_depth), (3, 3));
        for id in 0..plan.queries {
            let r = plan.resources(id);
            assert_eq!((r.depth, r.ring_depth), (1, 1));
            assert_eq!(r.preallocate, usize::from(id == 0));
        }
        Ok(())
    }

    #[test]
    fn reject_budgets_that_cannot_be_safely_divided() {
        for args in [
            &["--queries", "3", "--buffers", "5"][..],
            &["--queries", "3", "--outbound", "599"],
            &["--queries", "3", "--depth", "2"],
            &["--queries", "3", "--buffers", "11", "--per-connection", "2"],
        ] {
            assert!(
                Plan::resolve(&config(args), 100, Default::default()).is_err(),
                "{args:?}"
            );
        }
    }

    #[test]
    fn idle_turns_count_every_query_and_only_active_writers() -> anyhow::Result<()> {
        for (map, writers, turns) in [
            ("auto:8,10,12", 1, (80, 800, 1600)),
            ("8,10,12", 3, (57, 571, 1142)),
        ] {
            let cfg = config(&[
                "--receiver-cpu",
                "0",
                "--query-cpus",
                "2,4,6",
                "--writer-cpus",
                map,
            ]);
            let probe = Calibration {
                parallelism: 16,
                allowed_cores: Some(5),
                send_ns: Some(9000),
                receive_ns: Some(2000),
                wait: Some(WaitCost {
                    poll_ns: 200,
                    channel_ns: 20,
                    ready_ns: 10,
                    wake_ns: 8000,
                }),
                ..Default::default()
            };
            let plan = Plan::resolve(&cfg, 100, probe)?;
            assert_eq!(plan.writers, writers);
            assert_eq!(
                (plan.receive_polls, plan.query_spins, plan.writer_spins),
                turns
            );
        }
        Ok(())
    }

    #[test]
    fn expired_calibration_cannot_trigger_a_later_probe() {
        let start = Instant::now();
        let c = Calibration::probe(crate::wire::HEADER + 64, start, start);
        assert!(c.allowed_cores.is_none());
        assert!(c.wait.is_none() && c.submission.is_none());
        assert!(c.query_ns.is_none() && c.send_ns.is_none() && c.receive_ns.is_none());
        assert_eq!(c.writers(4096, 1), 1);
        assert_eq!(c.idle_turns(3, 1, Check::Receiver), 0);
    }

    #[test]
    fn estimate_is_bounded_and_has_a_no_probe_path() {
        let mut probe = Calibration::default();
        assert_eq!(probe.initial(700, 2, 32, 8), 8);
        probe.send_ns = Some(10_000);
        assert_eq!(probe.initial(700, 2, 32, 4096), 256);
        assert_eq!(probe.initial(700, 2, 32, 128), 128);
        assert_eq!(probe.initial(1, 1, 32, 128), 1);
        assert!(median_cost(Instant::now(), || panic!("out of time")).is_err());
        assert!(
            median_cost(Instant::now() + Duration::from_secs(1), || Err(
                io::ErrorKind::WouldBlock.into()
            ))
            .is_err()
        );
    }

    #[test]
    fn extra_writer_savings_follow_measured_costs_and_keep_one_at_parity() {
        let mut probe = Calibration {
            receive_ns: Some(1000),
            ..Default::default()
        };
        assert_eq!(probe.writer_hint(1), None);
        for (send, count) in [
            (500, 1),
            (1000, 1),
            (1001, 2),
            (2000, 2),
            (2001, 3),
            (6000, 3),
            (6001, 4),
            (12000, 4),
            (12001, 5),
            (u64::MAX, MAX_WRITERS),
        ] {
            probe.send_ns = Some(send);
            assert_eq!(probe.writer_hint(1), Some(count));
        }
        probe.query_ns = Some(u64::MAX - 1);
        assert_eq!(probe.writer_hint(1), Some(2));
    }

    #[test]
    fn writer_selection_reserves_cpu_and_obeys_the_process_budget() {
        let mut probe = Calibration {
            parallelism: 16,
            allowed_cores: Some(5),
            send_ns: Some(9000),
            receive_ns: Some(2000),
            ..Default::default()
        };
        assert_eq!(probe.writers(4096, 1), 3);
        assert_eq!(probe.writers(4096, 2), 2);
        assert_eq!(probe.writers(4096, 3), 1);
        assert_eq!(probe.writers(1, 1), 1);
        probe.parallelism = 4;
        assert_eq!(probe.writers(4096, 1), 2);
        probe.parallelism = 1;
        assert_eq!(probe.writers(4096, 1), 1);
        probe.parallelism = 16;
        probe.allowed_cores = Some(16);
        assert_eq!(probe.writers(4096, 1), 3);
        probe.query_ns = Some(4500);
        assert_eq!(probe.writers(4096, 1), 2);
        assert_eq!(probe.writers(4096, 2), 3);
        probe.query_ns = None;
        probe.receive_ns = Some(500);
        assert_eq!(probe.writers(4096, 1), 5);
        probe.receive_ns = Some(100);
        assert_eq!(probe.writers(4096, 1), MAX_WRITERS);
        probe.send_ns = Some(90);
        assert_eq!(probe.writers(4096, 1), 1);
        probe.send_ns = Some(9000);
        probe.allowed_cores = None;
        assert_eq!(probe.writers(4096, 1), 1);
    }
}
