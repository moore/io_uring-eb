use super::*;
use clap::Parser;
use std::net::TcpListener;

fn config(args: &[&str]) -> Bench {
    let cli = crate::Cli::parse_from(["test", "bench"].into_iter().chain(args.iter().copied()));
    let crate::Command::Bench(cfg) = cli.command else {
        unreachable!()
    };
    cfg
}

#[test]
fn reject_invalid_worker_counts_before_connecting() {
    for count in ["0", "129"] {
        let cfg = config(&["--rates", "201", "--generators", count]);
        assert!(
            bench(cfg)
                .unwrap_err()
                .to_string()
                .contains("generators must")
        );
    }
}

#[test]
fn device_assignment_balances_each_worker_and_the_full_run() -> Result<()> {
    let mut cfg = config(&["--rates", "1000", "--bind-devices", "a,b"]);
    for connections in [7, 127, 128] {
        cfg.connections = connections;
        for workers in 1..=7 {
            cfg.generators = workers;
            let mut totals = [0_usize; 2];
            for worker in 0..workers {
                let mut assigned = [0_usize; 2];
                for stream in (worker..connections).step_by(workers) {
                    let dev = devices::device_index(&cfg, stream);
                    assigned[dev] += 1;
                    totals[dev] += 1;
                }
                assert!(assigned[0].abs_diff(assigned[1]) <= 1);
            }
            assert_eq!(totals, [connections.div_ceil(2), connections / 2]);
        }
    }
    devices::validate(&cfg.bind_devices, 2)?;
    assert!(devices::validate(&cfg.bind_devices, 1).is_err());
    assert!(devices::validate(&["a".into(), "a".into()], 2).is_err());
    for name in ["", "../x", ".", "..", "0123456789abcdef"] {
        assert!(devices::validate(&[name.into()], 1).is_err());
    }
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP and SO_BINDTODEVICE"]
fn client_binds_the_requested_device_and_never_falls_back() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let mut cfg = config(&["--rates", "1000", "--bind-devices", "lo"]);
    cfg.addr = listener.local_addr()?;
    let stream = devices::connect(&cfg, 0)?;
    let (socket, addr) = listener.accept()?;
    assert_eq!(addr, stream.local_addr()?);
    assert_eq!(
        socket2::SockRef::from(&stream).device()?.as_deref(),
        Some(&b"lo"[..])
    );
    drop(socket);
    cfg.bind_devices[0] = "no-such-nic".into();
    assert!(devices::connect(&cfg, 0).is_err());
    Ok(())
}

#[test]
fn uneven_worker_assignments_preserve_each_clients_allowance() {
    for workers in ["1", "2", "3", "7"] {
        let cfg = config(&[
            "--connections",
            "7",
            "--generators",
            workers,
            "--rates",
            "201",
        ]);
        let mut counts = [0; 7];
        for shard in 0..cfg.generators {
            let mut schedule = Schedule::new(&cfg, 0, shard);
            for now in (0..SEC).step_by(100_000) {
                while let Some((conn, n)) = schedule.due(now) {
                    counts[conn * cfg.generators + shard] += n;
                    schedule.advance(conn, now, n);
                }
            }
        }
        assert_eq!(counts, [29, 29, 29, 29, 29, 28, 28]);
    }
}

#[test]
fn late_reply_never_releases_a_second_slot_or_becomes_goodput() -> Result<()> {
    for state in [Outcome::Pending, Outcome::Timeout] {
        let mut a = Attempt {
            ordinal: 0,
            start: 100,
            pre_write_ns: 0,
            latency: 0,
            conn: 0,
            outcome: state,
        };
        assert_eq!(a.finish(200, 100, Status::Hit)?, state == Outcome::Pending);
        assert_eq!(a.outcome, Outcome::Late(Status::Hit));
        assert!(a.finish(201, 100, Status::Hit).is_err());
        let mut counts = Counts::default();
        counts.record(&a);
        assert_eq!(
            (counts.late_answers.len(), counts.hits, counts.misses),
            (1, 0, 0)
        );
    }
    Ok(())
}

#[test]
fn nearest_rank_percentiles() {
    let sorted = (1..=1000).map(|x| x * 1000).collect::<Vec<u64>>();
    assert_eq!(quantile(&sorted, 990), Some(990.0));
    assert_eq!(quantile(&sorted, 999), Some(999.0));
    assert_eq!(quantile(&[], 500), None);
}

impl Window {
    fn feedback(&mut self, id: u64, outcome: Outcome, start: u64, period: u64, deadline: u64) {
        let a = Attempt {
            conn: 0,
            ordinal: 0,
            start,
            pre_write_ns: 0,
            latency: 0,
            outcome,
        };
        self.observe(id, &a, period, deadline, false);
    }
}

#[test]
fn floor_pacing_slows_a_sender_even_when_the_nominal_period_has_elapsed() {
    let mut w = Window::new(1, 1, 42);
    let a = Attempt {
        conn: 0,
        ordinal: 0,
        start: MS,
        pre_write_ns: 300_000,
        latency: 0,
        outcome: Outcome::Timeout,
    };
    w.sent(1);
    w.observe(1, &a, 10_000, 2 * MS, false);
    assert!(w.earliest > MS + 2 * MS);
    assert_eq!(w.timeout_delays, 1);
}

#[test]
fn only_new_feedback_can_change_the_clients_window() {
    let mut w = Window::new(16, 16, 11);
    w.sent(16);
    for id in (1..=16).rev() {
        w.feedback(id, Outcome::Timeout, 0, MS, 2 * MS);
    }
    assert_eq!((w.limit, w.timeout_cuts), (12, 1));
    w.sent(17);
    w.feedback(17, Outcome::Late(Status::Hit), 0, MS, 2 * MS);
    assert_eq!((w.limit, w.timeout_cuts), (9, 2));

    // Four complete samples of successful replies grow the window.
    for id in 18..=272 {
        w.sent(id);
        w.feedback(id, Outcome::Hit, 0, MS, 2 * MS);
    }
    assert_eq!(w.limit, 9);
    w.sent(273);
    w.feedback(273, Outcome::Miss, 0, MS, 2 * MS);
    assert_eq!((w.limit, w.increases), (10, 1));
    for id in 274..4000 {
        w.sent(id);
        w.feedback(id, Outcome::Hit, 0, MS, 2 * MS);
    }
    assert_eq!(w.limit, 16);
}

#[test]
fn a_quarter_cut_rounds_up_and_only_paces_at_the_floor() {
    let mut w = Window::new(7, 7, 42);
    for (i, expected) in [5, 3, 2, 1].into_iter().enumerate() {
        let id = i as u64 + 1;
        w.sent(id);
        w.feedback(id, Outcome::Timeout, 0, MS, 2 * MS);
        assert_eq!(
            (w.limit, w.timeout_cuts, w.timeout_delays),
            (expected, id, 0)
        );
    }
    w.sent(5);
    w.feedback(5, Outcome::Timeout, 0, MS, 2 * MS);
    assert_eq!((w.limit, w.timeout_cuts, w.timeout_delays), (1, 4, 1));
    assert!(w.earliest >= 2 * MS);
}

#[test]
fn back_off_below_one_slot_without_delaying_another_client() {
    let mut w = Window::new(16, 1, 7);
    let other = Window::new(16, 1, 8);
    let mut now = 0;
    for id in 1..=2 {
        w.sent(id);
        w.feedback(id, Outcome::Timeout, now, 4 * MS, 2 * MS);
        assert!(w.earliest > now + 4 * MS);
        assert_eq!(w.limit, 1);
        assert_eq!(other.earliest, 0);
        let first = w.earliest;
        w.feedback(id, Outcome::Late(Status::Miss), now, 4 * MS, 2 * MS);
        assert_eq!(w.earliest, first);
        now = first;
    }
    assert_eq!(w.timeout_delays, 2);
    for id in 3..80 {
        w.sent(id);
        w.feedback(id, Outcome::Hit, now, 4 * MS, 2 * MS);
        now = w.earliest.max(now + 4 * MS);
    }
    assert!(w.earliest <= now);
}

#[test]
fn a_fast_probe_accelerates_recovery_only_after_long_backoff() {
    // Identical seeds give both senders the same jitter on each step.
    let after_probe = |losses: u64, latency: u64| {
        let mut w = Window::new(1, 1, 42);
        let mut now = 0;
        for id in 1..=losses {
            w.sent(id);
            w.feedback(id, Outcome::Timeout, now, MS, 2 * MS);
            now = w.earliest;
        }
        let answer = Attempt {
            conn: 0,
            ordinal: 0,
            start: now,
            pre_write_ns: 0,
            latency,
            outcome: Outcome::Hit,
        };
        w.sent(losses + 1);
        w.observe(losses + 1, &answer, MS, 2 * MS, false);
        assert_eq!(
            w.probe_recoveries,
            u64::from(losses == 6 && latency < 125_000)
        );
        assert_eq!(w.rtt_recoveries, 0);
        w.earliest - now
    };
    // Five timeouts imply a 64 ms interval. Six imply 128 ms.
    assert_eq!(after_probe(5, 124_999), after_probe(5, 125_000));
    assert!(after_probe(6, 124_999) < after_probe(6, 125_000));
}

#[test]
fn only_a_fresh_low_mean_confirms_recovery() {
    let mut rtt = Latency::default();
    // A single quick reply can lower a high average during overload.
    assert!(!rtt.answer(MS, 800_000, 2 * MS));
    assert!(!rtt.answer(2 * MS, 20_000, 2 * MS));
    assert_eq!(rtt.estimate(2 * MS, 0), 702_500);
    // Restart after expiry. A small increase is fine while the mean stays low.
    assert!(!rtt.answer(SEC, 100_000, 2 * MS));
    assert!(rtt.answer(SEC + MS, 110_000, 2 * MS));
    assert!(!rtt.answer(SEC + 2 * MS, 900_000, 2 * MS));
    // At the exact threshold the sender stays conservative.
    assert!(!rtt.answer(2 * SEC, 125_000, 2 * MS));
    assert!(!rtt.answer(2 * SEC + MS, 125_000, 2 * MS));
}

#[test]
fn low_rtt_accelerates_only_a_timely_answer_during_backoff() {
    let after_answer = |low_rtt| {
        let mut w = Window::new(1, 1, 42);
        w.sent(1);
        w.feedback(1, Outcome::Timeout, 0, 4 * MS, 2 * MS);
        let a = Attempt {
            start: w.earliest,
            latency: 100_000,
            pre_write_ns: 0,
            outcome: Outcome::Miss,
            ordinal: 1,
            conn: 0,
        };
        w.sent(2);
        w.observe(2, &a, 4 * MS, 2 * MS, low_rtt);
        assert_eq!(w.rtt_recoveries, u64::from(low_rtt));
        assert_eq!(w.probe_recoveries, 0);
        assert_eq!(w.limit, 1);
        w.earliest - a.start
    };
    assert!(after_answer(true) < after_answer(false));
}

#[test]
fn quote_current_pacing_and_only_fresh_network_samples() {
    let mut estimate = Latency::default();
    assert_eq!(estimate.estimate(MS, 4 * MS), 3 * MS);
    estimate.answer(MS, 800_000, 2 * MS);
    assert_eq!(estimate.estimate(2 * MS, 4 * MS), 2_800_000);
    estimate.answer(3 * MS, 1_600_000, 2 * MS);
    assert_eq!(estimate.estimate(3 * MS, 4 * MS), 1_900_000);
    assert_eq!(estimate.estimate(5 * MS, 4 * MS), 900_000);
    assert_eq!(estimate.estimate(SEC, 4 * MS), 0);
    estimate.answer(SEC, 100_000, 2 * MS);
    assert_eq!(estimate.estimate(SEC, 0), 100_000);
}

#[test]
fn unlimited_reservations_still_count_the_concurrent_peak() {
    let limit = LiveLimit::new(usize::MAX);
    let barrier = Barrier::new(4);
    thread::scope(|scope| {
        let (limit, barrier) = (&limit, &barrier);
        for count in 1..=4 {
            scope.spawn(move || {
                assert!(limit.reserve(count));
                barrier.wait();
                limit.release(count);
            });
        }
    });
    assert_eq!(limit.peak_after_drain(), 10);
}

#[test]
fn simultaneous_generators_never_overspend_the_shared_limit() {
    let limit = LiveLimit::new(7);
    let barrier = Barrier::new(8);
    let acquired = thread::scope(|s| {
        let workers: Vec<_> = (0..8)
            .map(|_| {
                s.spawn(|| {
                    barrier.wait();
                    let n = usize::from(limit.reserve(3)) * 3;
                    barrier.wait();
                    limit.release(n);
                    n
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .sum::<usize>()
    });
    assert_eq!(acquired, 6);
    assert_eq!(limit.peak_after_drain(), 6);
    assert!(!limit.reserve(8));
    assert!(limit.reserve(7));
    assert!(limit.full());
    assert!(!limit.reserve(2));
    limit.release(7);
}

struct Blocked;
impl Write for Blocked {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(io::ErrorKind::WouldBlock.into())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn split_writes_commit_exactly_the_touched_frames() -> Result<()> {
    let frame = wire::QUERY;
    let bytes: Vec<_> = (0..frame * 4).map(|i| i as u8).collect();
    for split in 1..bytes.len() {
        let mut out = Output::default();
        assert_eq!(out.send(&mut Blocked, &bytes)?, 0);
        assert!(!out.pending());
        let mut prefix = vec![0; split];
        let n = out.send(&mut &mut prefix[..], &bytes)?;
        assert_eq!(n, split.div_ceil(frame));
        if out.pending() {
            out.finish(&mut Blocked)?;
            assert!(out.pending());
        }
        // Send the suffix a byte at a time. Untouched frames have not
        // been committed, so the next write can reuse those IDs.
        while out.pending() {
            let mut one = [0];
            out.finish(&mut &mut one[..])?;
            prefix.push(one[0]);
        }
        assert_eq!(prefix, bytes[..n * frame]);
        assert_eq!(out.largest, n);
    }
    let mut out = Output::default();
    assert!(out.send(&mut &mut [][..], &bytes).is_err());
    Ok(())
}

fn socket_pair(cfg: &Bench) -> Result<(Peer, TcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let tx = TcpStream::connect(listener.local_addr()?)?;
    let (rx, _) = listener.accept()?;
    tx.set_read_timeout(Some(Duration::from_secs(2)))?;
    rx.set_read_timeout(Some(Duration::from_secs(2)))?;
    Ok((Peer::new(tx, cfg, 0)?, rx))
}

fn read_get(rx: &mut TcpStream) -> Result<wire::Request> {
    let mut frame = [0; wire::QUERY];
    rx.read_exact(&mut frame)?;
    Ok(wire::request(&frame)?.unwrap().0)
}

#[test]
fn pacing_limits_allow_a_single_get_and_bound_each_write() {
    for args in [
        ["--batch-size", "0"],
        ["--batch-size", "65"],
        ["--max-live", "0"],
        ["--max-live-total", "0"],
    ] {
        let cfg = config(&[&["--rates", "100"][..], &args].concat());
        assert!(cfg.validate_pacing().is_err());
    }
    let cfg = config(&[
        "--rates",
        "700000",
        "--max-live",
        "1",
        "--max-live-total",
        "1",
    ]);
    cfg.validate_pacing().unwrap();
    assert_eq!(Pacer::new(&cfg, 0, 0).due(0), 1);
    let cfg = config(&["--rates", "700000", "--batch-size", "1"]);
    cfg.validate_pacing().unwrap();
    assert_eq!(Pacer::new(&cfg, 0, 0).due(0), 1);
    let cfg = config(&["--rates", "700000", "--max-live", "2"]);
    assert_eq!(Pacer::width(&cfg, 0), 2);
}

#[test]
fn a_stall_moves_the_next_write_forward_without_catch_up() {
    let cfg = config(&["--rates", "640000,20000", "--connections", "4"]);
    let mut pace = Pacer::new(&cfg, 0, 0);
    assert_eq!(pace.due(0), 16);
    // 16 GETs for one of four independent clients cost 100 µs.
    pace.advance(0, 16);
    assert_eq!(pace.due(99_999), 0);
    pace.blocked(100_000);
    pace.blocked(200_000);
    assert_eq!(pace.due(100 * MS), 16);
    pace.advance(100 * MS, 16);
    assert_eq!(pace.due(100 * MS + 99_999), 0);
    assert_eq!(pace.due(100 * MS + 100_000), 16);
    pace.blocked(900 * MS);
    assert_eq!(pace.due(SEC), 0);
    assert_eq!(pace.finish(), 200 * MS - 100_000);
    let mut next = Pacer::new(&cfg, 1, 0);
    assert_eq!(next.due(SEC - 1), 0);
    assert_eq!(next.due(SEC), 1);
    next.advance(SEC, 1);
    assert_eq!(next.due(SEC), 0);
    assert_eq!(next.finish(), 0);
}

#[test]
fn pacing_has_one_aggregate_budget_across_streams_and_generators() {
    for connections in ["8", "32"] {
        let cfg = config(&[
            "--rates",
            "653200",
            "--connections",
            connections,
            "--phase-ms",
            "10",
        ]);
        let mut total = 0;
        for client in 0..cfg.connections {
            let mut p = Pacer::new(&cfg, 0, client);
            for tick in (0..p.end).step_by(1000) {
                let n = p.due(tick);
                if n > 0 {
                    assert!(n <= cfg.batch_size);
                    total += n;
                    p.advance(tick, n);
                }
            }
            assert_eq!(p.due(p.end), 0);
            assert_eq!(p.finish(), 0);
        }
        assert_eq!(total, 6532);
    }
}

#[test]
fn workload_belongs_to_the_client_even_when_its_neighbors_stall() {
    let a = config(&[
        "--rates",
        "700000",
        "--connections",
        "4000",
        "--generators",
        "4",
    ]);
    let b = config(&[
        "--rates",
        "700000",
        "--connections",
        "4000",
        "--generators",
        "7",
    ]);
    for client in [0, 19, 20, 500, 3999] {
        let keys: Vec<_> = (0..200).map(|i| a.key(client, i)).collect();
        assert_eq!(keys.iter().filter(|&&k| k == a.records).count(), 10);
        assert_eq!(keys, (0..200).map(|i| b.key(client, i)).collect::<Vec<_>>());
    }
    assert_eq!(
        (0..4000).filter(|&id| a.key(id, 0) == a.records).count(),
        200
    );
}

// Advance only the test's monotonic clock. No sleep or timing-sensitive
// assertions are needed to simulate a long wait before the first write.
fn step(c: &mut Generator<'_>) -> Result<()> {
    c.start -= Duration::from_millis(10);
    c.generate(c.now())
}

fn tcp_config(extra: &[&str]) -> Bench {
    config(
        &[
            &[
                "--generators",
                "1",
                "--rates",
                "200000",
                "--phase-ms",
                "60000",
                "--deadline-us",
                "10000000",
                "--miss-every",
                "1",
            ][..],
            extra,
        ]
        .concat(),
    )
}

#[test]
#[ignore = "requires loopback TCP"]
fn no_attempt_or_budget_is_spent_while_the_shared_window_is_full() -> Result<()> {
    let cfg = tcp_config(&["--connections", "1", "--max-live-total", "2"]);
    let limit = LiveLimit::new(cfg.live_cap());
    let mut c = Generator::new(&cfg, 0, 2, &limit)?;
    let (peer, mut rx) = socket_pair(&cfg)?;
    c.peers.push(peer);
    // Another worker has used all the shared slots. Even one free slot
    // cannot yet authorize the two-GET write.
    assert!(limit.reserve(2));
    step(&mut c)?;
    limit.release(1);
    step(&mut c)?;
    assert!(c.attempts.is_empty());
    assert_eq!((c.pending, c.peers[0].output.writes), (0, 0));
    limit.release(1);
    step(&mut c)?;
    assert_eq!(c.attempts.len(), 2);
    assert_eq!(c.attempts[0].start, c.attempts[1].start);
    assert!(c.attempts[0].start >= 30 * MS);
    assert!(c.schedule.finish() >= 20 * MS);
    for i in 1..=2 {
        let req = read_get(&mut rx)?;
        assert_eq!((req.id, req.budget), (i, cfg.deadline_us));
    }
    c.expire(c.attempts[0].start + c.deadline);
    assert_eq!(limit.peak_after_drain(), 2);
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP"]
fn a_fragmented_reply_belongs_only_to_its_own_client() -> Result<()> {
    let cfg = tcp_config(&["--connections", "2", "--max-live", "1"]);
    let limit = LiveLimit::new(8);
    let mut c = Generator::new(&cfg, 0, 7, &limit)?;
    let (one, mut rx) = socket_pair(&cfg)?;
    let (two, mut other) = socket_pair(&cfg)?;
    c.peers.extend([one, two]);
    step(&mut c)?;
    step(&mut c)?;
    assert_eq!(read_get(&mut rx)?.id, 1);
    assert_eq!(read_get(&mut other)?.id, 2);
    rx.write_all(&wire::header(1, Status::Miss, 0))?;
    for _ in 0..HEADER {
        assert_eq!(c.attempts[0].outcome, Outcome::Pending);
        c.receive(0, &mut [0; 1])?;
    }
    assert_eq!(c.attempts[0].outcome, Outcome::Miss);
    assert_eq!((c.peers[0].outstanding, c.peers[1].outstanding), (0, 1));
    // With the first stream writable again, its own next GET is ID 3.
    // ID 2 is still outstanding and cannot be reassigned to stream one.
    step(&mut c)?;
    assert_eq!(read_get(&mut rx)?.id, 3);
    step(&mut c)?;
    assert_eq!((c.pending, c.attempts.len()), (2, 3));
    other.write_all(&wire::header(2, Status::Miss, 0))?;
    c.receive(1, &mut [0; HEADER])?;
    step(&mut c)?;
    assert_eq!(read_get(&mut other)?.id, 4);
    c.expire(c.now() + c.deadline);
    assert_eq!(limit.peak_after_drain(), 2);
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP"]
fn a_silent_refusal_does_not_block_the_next_reply_on_the_same_stream() -> Result<()> {
    let cfg = tcp_config(&["--connections", "1", "--max-live", "1"]);
    let limit = LiveLimit::new(1);
    let mut c = Generator::new(&cfg, 0, 2, &limit)?;
    let (peer, mut rx) = socket_pair(&cfg)?;
    c.peers.push(peer);
    step(&mut c)?;
    assert_eq!(read_get(&mut rx)?.id, 1);
    step(&mut c)?;
    assert_eq!(c.attempts.len(), 1);
    c.start -= Duration::from_nanos(c.deadline);
    c.expire(c.now());
    assert_eq!(c.peers[0].window.timeout_delays, 1);
    let wait = c.peers[0].window.earliest.saturating_sub(c.now());
    c.start -= Duration::from_nanos(wait);
    step(&mut c)?;
    assert_eq!(read_get(&mut rx)?.id, 2);
    rx.write_all(&wire::header(2, Status::Miss, 0))?;
    assert!(!c.receive(0, &mut [0; HEADER])?);
    assert_eq!(c.attempts[0].outcome, Outcome::Timeout);
    assert_eq!(c.attempts[1].outcome, Outcome::Miss);
    assert_eq!((c.pending, c.unanswered, c.peak_pending), (0, 1, 1));
    assert_eq!(limit.peak_after_drain(), 1);
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP"]
fn a_late_reply_after_timeout_cannot_release_a_new_slot() -> Result<()> {
    let cfg = tcp_config(&["--connections", "2", "--max-live-total", "1"]);
    let limit = LiveLimit::new(1);
    let mut c = Generator::new(&cfg, 0, 2, &limit)?;
    let (one, mut rx) = socket_pair(&cfg)?;
    let (two, mut other) = socket_pair(&cfg)?;
    c.peers.extend([one, two]);
    step(&mut c)?;
    assert_eq!(read_get(&mut rx)?.id, 1);
    step(&mut c)?;
    assert_eq!(c.attempts.len(), 1);
    c.start -= Duration::from_nanos(c.deadline);
    c.expire(c.now());
    assert_eq!(c.attempts[0].outcome, Outcome::Timeout);
    step(&mut c)?;
    assert_eq!(read_get(&mut other)?.id, 2);
    rx.write_all(&wire::header(1, Status::Miss, 0))?;
    c.receive(0, &mut [0; HEADER])?;
    assert_eq!(c.attempts[0].outcome, Outcome::Late(Status::Miss));
    assert_eq!(
        (c.verified_misses, c.peers[0].window.timeout_delays),
        (1, 1)
    );
    assert!(limit.full());
    other.write_all(&wire::header(2, Status::Miss, 0))?;
    c.receive(1, &mut [0; HEADER])?;
    assert_eq!(limit.peak_after_drain(), 1);
    assert_eq!((c.pending, c.unanswered), (0, 0));
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP"]
fn partial_frame_resumes_only_on_write_readiness() -> Result<()> {
    let cfg = tcp_config(&["--connections", "1"]);
    let limit = LiveLimit::new(cfg.live_cap());
    let mut c = Generator::new(&cfg, 0, 1, &limit)?;
    let (mut peer, mut rx) = socket_pair(&cfg)?;
    peer.stream.set_nonblocking(true)?;
    c.reactor.add(&peer.stream, 0)?;

    // Simulate the first three bytes being accepted by the socket.
    let mut prefix = [0; 3];
    let frame = wire::query(1, 42, 123);
    assert_eq!(peer.output.send(&mut &mut prefix[..], &frame)?, 1);
    peer.stream.write_all(&prefix)?;
    c.reactor
        .change(&peer.stream, 0, Interest::IN | Interest::OUT)?;
    c.peers.push(peer);
    c.partial = 1;

    let mut events = Vec::with_capacity(1);
    c.reactor.wait(
        &mut events,
        Some(&rustix::event::Timespec {
            tv_sec: 1,
            tv_nsec: 0,
        }),
    )?;
    assert_eq!(events.len(), 1);
    assert!({ events[0].flags }.contains(Interest::OUT));
    c.finish_write(0)?;
    let request = read_get(&mut rx)?;
    assert_eq!(
        (request.id, request.key, request.budget),
        (1, Some(123), 42)
    );
    assert_eq!(c.partial, 0);
    c.reactor
        .wait(&mut events, Some(&rustix::event::Timespec::default()))?;
    assert!(
        events.is_empty(),
        "finished stream still watches writable events"
    );
    Ok(())
}

#[test]
fn batching_depends_on_one_clients_rate_and_never_on_generator_count() {
    for generators in ["1", "4", "8"] {
        for (clients, size) in [("8", 16), ("32", 16), ("128", 1), ("4000", 1)] {
            let cfg = config(&[
                "--connections",
                clients,
                "--generators",
                generators,
                "--rates",
                "700000,20000",
            ]);
            assert_eq!(Pacer::new(&cfg, 0, 0).due(0), size);
            assert_eq!(Pacer::new(&cfg, 1, 0).due(SEC), 1);
            assert!(cfg.max_live_total.is_none());
        }
    }
}

#[test]
fn a_parked_client_never_lends_its_starts_to_another_client() {
    let cfg = config(&[
        "--connections",
        "4000",
        "--generators",
        "4",
        "--rates",
        "40000",
        "--phase-ms",
        "100",
    ]);
    let mut schedule = Schedule::new(&cfg, 0, 0);
    assert_eq!(schedule.due(0), Some((0, 1)));
    schedule.park(0, 0);
    assert_eq!(schedule.due(99_999), None);
    for client in 1..1000 {
        assert_eq!(schedule.due(100 * MS - 1), Some((client, 1)));
        schedule.advance(client, 100 * MS - 1, 1);
    }
    assert_eq!(schedule.due(100 * MS - 1), None);
    schedule.wake(0);
    schedule.wake(0);
    assert_eq!(schedule.due(100 * MS - 1), Some((0, 1)));
    schedule.advance(0, 100 * MS - 1, 1);
    assert_eq!(schedule.due(100 * MS - 1), None);
    assert_eq!(schedule.finish(), 100 * MS - 1);
}

#[test]
#[ignore = "requires loopback TCP"]
fn sizing_a_write_respects_the_tcp_payload_hint_and_timeout_window() -> Result<()> {
    let cfg = tcp_config(&[
        "--connections",
        "1",
        "--max-live",
        "64",
        "--batch-size",
        "64",
    ]);
    let (mut peer, _rx) = socket_pair(&cfg)?;
    assert!(peer.send_mss >= FRAME);
    peer.send_mss = 1448;
    assert_eq!(peer.width(64), 55);
    assert_eq!(peer.width(16), 16);
    peer.window.sent(64);
    for id in 1..=64 {
        peer.window.feedback(id, Outcome::Timeout, 0, MS, 2 * MS);
    }
    assert_eq!(peer.width(64), peer.window.limit as usize);
    assert_eq!(peer.width(64), 48);
    peer.send_mss = FRAME - 1;
    assert_eq!(peer.width(64), 1);
    Ok(())
}

#[test]
fn late_answers_are_separate_from_silence_and_included_in_wire_latency() {
    let mut counts = Counts::default();
    for (outcome, latency) in [
        (Outcome::Timeout, 0),
        (Outcome::Hit, 6_000),
        (Outcome::Late(Status::Miss), 2_100_000),
    ] {
        counts.record(&Attempt {
            ordinal: 0,
            start: 0,
            pre_write_ns: 0,
            latency,
            conn: 0,
            outcome,
        });
    }
    assert_eq!(counts.unanswered, 1);
    assert_eq!(counts.latency, [6_000]);
    assert_eq!(counts.late_answers, [2_100_000]);
    assert_eq!(counts.wire_answers, [6_000, 2_100_000]);
}

#[test]
#[ignore = "requires loopback TCP"]
fn reject_an_impossible_submission_before_allocating_an_id_or_writing() -> Result<()> {
    let cfg = tcp_config(&["--connections", "1", "--batch-size", "1"]);
    let limit = LiveLimit::new(1);
    let mut g = Generator::new(&cfg, 0, 1, &limit)?;
    let (mut peer, mut rx) = socket_pair(&cfg)?;
    // The remaining pacing time alone exceeds the budget.
    peer.window.earliest = 2 * g.deadline;
    g.peers.push(peer);
    step(&mut g)?;
    // A measured round trip can put an otherwise affordable pause over budget.
    let now = g.now();
    g.peers[0].latency.answer(now, 6 * SEC, g.deadline);
    g.peers[0].window.earliest = now + 5 * SEC;
    step(&mut g)?;
    assert_eq!(
        g.local_rejected.values().map(|v| v.rejected).sum::<usize>(),
        2
    );
    assert_eq!(
        g.local_rejected
            .values()
            .map(|v| v.rtt_rejected)
            .sum::<usize>(),
        1
    );
    assert!(g.paced_deadlines.is_empty() && g.attempts.is_empty());
    assert_eq!(g.peers[0].output.writes, 0);
    assert_eq!(limit.peak_after_drain(), 0);
    // A stale over-budget estimate cannot prevent future probes.
    g.peers[0].latency.answer(now, 50 * SEC, g.deadline);
    g.start -= Duration::from_secs(41);
    step(&mut g)?;
    assert_eq!(read_get(&mut rx)?.id, 1);
    assert_eq!(g.attempts.len(), 1);
    g.expire(g.now() + g.deadline);
    assert_eq!(limit.peak_after_drain(), 1);
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP"]
fn a_late_answer_can_change_the_estimate_before_the_next_send() -> Result<()> {
    let cfg = tcp_config(&["--connections", "1", "--max-live", "1"]);
    let limit = LiveLimit::new(cfg.live_cap());
    let mut g = Generator::new(&cfg, 0, 2, &limit)?;
    let (peer, mut rx) = socket_pair(&cfg)?;
    g.peers.push(peer);
    step(&mut g)?;
    assert_eq!(read_get(&mut rx)?.id, 1);
    g.start -= Duration::from_nanos(g.deadline);
    g.expire(g.now());
    assert_eq!(g.peers[0].window.timeout_delays, 1);

    // Fix the wakeup time for this test independently of the random jitter.
    let now = g.now();
    g.peers[0].window.earliest = now + SEC;
    g.generate(now)?;
    assert_eq!(g.schedule.offered(0), Some(now));
    assert_eq!(g.pending, 0);

    rx.write_all(&wire::header(1, Status::Miss, 0))?;
    g.receive(0, &mut [0; HEADER])?;
    assert_eq!(g.attempts[0].outcome, Outcome::Late(Status::Miss));
    assert!(g.peers[0].estimate_ns(g.now()) >= g.deadline);
    g.start -= Duration::from_secs(1);
    step(&mut g)?;
    assert_eq!(g.schedule.offered(0), None);
    assert_eq!(g.local_rejected.values().next().unwrap().rtt_rejected, 1);
    assert_eq!(g.peers[0].window.timeout_delays, 1);
    assert_eq!(g.peers[0].output.writes, 1);
    assert_eq!((g.pending, g.unanswered), (0, 0));
    assert_eq!(limit.peak_after_drain(), 1);
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP"]
fn paced_submission_spends_its_original_budget_and_can_expire_first() -> Result<()> {
    let cfg = tcp_config(&["--connections", "2", "--max-live", "1"]);
    let limit = LiveLimit::new(2);
    let mut g = Generator::new(&cfg, 0, 2, &limit)?;
    let (mut first, mut a) = socket_pair(&cfg)?;
    let (second, mut b) = socket_pair(&cfg)?;
    first.window.earliest = SEC;
    g.peers.extend([first, second]);
    g.generate(0)?;
    let offered = g.schedule.offered(0).unwrap();
    assert!(g.attempts.is_empty());
    assert_eq!(limit.peak_after_drain(), 0);
    // The second client sends immediately even though it shares the thread.
    step(&mut g)?;
    assert_eq!(read_get(&mut b)?.budget, cfg.deadline_us);
    g.start -= Duration::from_secs(1);
    step(&mut g)?;
    let deferred = read_get(&mut a)?;
    assert!(deferred.budget < cfg.deadline_us - 900_000);
    assert_eq!(
        deferred.budget,
        (g.deadline - g.attempts[1].pre_write_ns) / 1000
    );
    assert_eq!(deferred.id, 2);
    assert_eq!(g.attempts[1].start - g.attempts[1].pre_write_ns, offered);
    // Order on the wire is the reverse of deadline order.
    g.expire(offered + g.deadline);
    assert_eq!(g.attempts[0].outcome, Outcome::Pending);
    assert_eq!(g.attempts[1].outcome, Outcome::Timeout);
    assert_eq!(g.pending, 1);
    assert_eq!(g.peers[0].window.timeout_delays, 1);
    assert_eq!(g.peers[1].window.timeout_delays, 0);
    a.write_all(&wire::header(2, Status::Miss, 0))?;
    g.receive(0, &mut [0; HEADER])?;
    assert_eq!(g.peers[0].window.timeout_delays, 1);
    assert_eq!(g.pending, 1);
    g.expire(g.attempts[0].start + g.deadline);
    assert_eq!(limit.peak_after_drain(), 2);
    Ok(())
}

#[test]
fn the_wire_estimator_excludes_pacing_but_the_budget_includes_it() -> Result<()> {
    let mut attempt = Attempt {
        ordinal: 0,
        start: 2 * MS,
        pre_write_ns: 1_500_000,
        latency: 0,
        conn: 0,
        outcome: Outcome::Pending,
    };
    assert!(attempt.finish(2 * MS + 500_000, 2 * MS, Status::Miss)?);
    assert_eq!(attempt.outcome, Outcome::Late(Status::Miss));
    let mut counts = Counts::default();
    counts.record(&attempt);
    assert_eq!(counts.delayed_gets, 1);
    assert_eq!(counts.wire_answers, [500_000]);
    assert_eq!(counts.late_answers, [2 * MS]);
    assert_eq!(counts.misses, 0);
    Ok(())
}

#[test]
fn stochastic_replay_owns_its_client_and_keeps_offers_in_time_order() -> Result<()> {
    let collect = |workers: &str| -> Result<Vec<Vec<(u64, u32)>>> {
        let cfg = config(&[
            "--demand",
            "combined",
            "--connections",
            "11",
            "--rates",
            "15000,29000",
            "--generators",
            workers,
            "--seed",
            "197",
        ]);
        let trace = Trace::build(&cfg)?;
        let mut streams = vec![Vec::new(); cfg.connections];
        for (shard, events) in trace.shards.iter().enumerate() {
            assert!(events.windows(2).all(|pair| pair[0].at <= pair[1].at));
            for a in events {
                let client = a.conn as usize * cfg.generators + shard;
                assert!(a.at < 2 * SEC);
                assert_eq!(a.ordinal as usize, streams[client].len());
                streams[client].push((a.at, a.ordinal));
            }
        }
        Ok(streams)
    };
    let streams = collect("1")?;
    assert_eq!(streams, collect("3")?);
    assert_eq!(streams, collect("11")?);
    Ok(())
}

#[test]
fn rotating_clients_switch_at_250ms_across_phase_boundaries() -> Result<()> {
    let cfg = config(&[
        "--demand",
        "poisson",
        "--traffic-profile",
        "rotating",
        "--connections",
        "48",
        "--generators",
        "6",
        "--rates",
        "100000,100000,100000,100000,100000",
        "--phase-ms",
        "200",
    ]);
    let trace = Trace::build(&cfg)?;
    let mut counts = [[0u32; 48]; 4];
    for (shard, events) in trace.shards.iter().enumerate() {
        for event in events {
            let client = event.conn as usize * 6 + shard;
            counts[(event.at / (250 * MS)) as usize][client] += 1;
        }
    }
    for (period, offers) in counts.iter().enumerate() {
        let first = 12 * (period % 2);
        let total = offers.iter().sum::<u32>();
        let active = offers[first..first + 12].iter().sum::<u32>();
        assert!((0.78..0.82).contains(&(active as f64 / total as f64)));
        // Two active clients per generator share the heavy portion, and
        // clients in the previous active group still get background offers.
        for (client, &n) in offers.iter().enumerate() {
            let expected = if (first..first + 12).contains(&client) {
                0.8 / 12.
            } else {
                0.2 / 36.
            };
            let share = n as f64 / total as f64;
            assert!((share / expected - 1.).abs() < 0.4);
        }
    }
    Ok(())
}

#[test]
fn stale_arrivals_stay_in_their_original_bins_and_do_not_catch_up() -> Result<()> {
    let cfg = config(&[
        "--demand",
        "poisson",
        "--rates",
        "1000,1000",
        "--connections",
        "1",
        "--generators",
        "1",
        "--sample-ms",
        "100",
        "--max-lag-us",
        "50",
    ]);
    let limit = LiveLimit::new(1);
    let mut g = Generator::new(&cfg, 0, 1, &limit)?;
    g.arrivals = [0, MS, 100 * MS, 999 * MS, SEC - 1, SEC, SEC + 1]
        .into_iter()
        .enumerate()
        .map(|(i, at)| Arrival {
            at,
            conn: 0,
            ordinal: i as u32,
        })
        .collect::<Vec<_>>()
        .into_iter();
    // A stall can span several bins. No need for even a socket to skip them.
    g.generate(200 * MS)?;
    assert_eq!(g.local_rejected[&0].generator_late, 2);
    assert_eq!(g.local_rejected[&1].generator_late, 1);
    g.discard_before(SEC);
    assert_eq!(g.local_rejected[&9].generator_late, 2);
    assert_eq!(g.late_offers(), 5);
    assert_eq!(g.arrivals.as_slice()[0].at, SEC);
    assert_eq!(g.arrivals.len(), 2);
    assert!(g.attempts.is_empty() && g.paced_deadlines.is_empty());
    assert_eq!(limit.peak_after_drain(), 0);
    Ok(())
}

#[test]
fn skipping_a_long_stall_preserves_the_exact_cutoff() -> Result<()> {
    let cfg = config(&[
        "--demand",
        "poisson",
        "--rates",
        "1000",
        "--generators",
        "1",
    ]);
    let limit = LiveLimit::new(usize::MAX);
    let mut g = Generator::new(&cfg, 0, 0, &limit)?;
    g.arrivals = (0..1000)
        .map(|ordinal| Arrival {
            at: ordinal as u64 * MS,
            conn: 0,
            ordinal,
        })
        .collect::<Vec<_>>()
        .into_iter();
    g.discard_before(308 * MS);
    assert_eq!(g.late_offers(), 308);
    assert_eq!(g.local_rejected[&2].generator_late, 100);
    assert_eq!(g.local_rejected[&3].generator_late, 8);
    assert_eq!(g.arrivals.as_slice()[0].ordinal, 308);
    g.discard_before(SEC);
    assert_eq!(g.late_offers(), 1000);
    assert_eq!(g.arrivals.len(), 0);
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP"]
fn trace_expiry_handles_ties_partial_replies_and_late_answers() -> Result<()> {
    let cfg = tcp_config(&[
        "--connections",
        "1",
        "--demand",
        "poisson",
        "--max-lag-us",
        "1000000",
    ]);
    let limit = LiveLimit::new(cfg.live_cap());
    let mut g = Generator::new(&cfg, 0, 4, &limit)?;
    let (peer, mut rx) = socket_pair(&cfg)?;
    g.peers.push(peer);
    g.start -= Duration::from_millis(10);
    g.arrivals = [MS, MS, 2 * MS, 3 * MS]
        .into_iter()
        .enumerate()
        .map(|(ordinal, at)| Arrival {
            at,
            conn: 0,
            ordinal: ordinal as u32,
        })
        .collect::<Vec<_>>()
        .into_iter();
    for i in 1..=4 {
        g.generate(4 * MS + i)?;
        assert_eq!(read_get(&mut rx)?.id, i);
    }
    // Reply to #2 and part of #4 before #1's timeout. TCP can split this
    // write further, so keep reading until the partial frame is buffered.
    let fourth = wire::header(4, Status::Miss, 0);
    rx.write_all(&[&wire::header(2, Status::Miss, 0)[..], &fourth[..5]].concat())?;
    let mut buf = [0; 2 * HEADER];
    while g.pending == 4 || g.peers[0].input.len() < 5 {
        g.receive(0, &mut buf)?;
    }
    assert!(!g.expire(MS + g.deadline - 1));
    assert!(g.expire(MS + g.deadline));
    assert_eq!((g.next_expiry, g.pending), (2, 2));
    assert_eq!(g.attempts[0].outcome, Outcome::Timeout);
    assert_eq!(g.attempts[1].outcome, Outcome::Miss);
    assert!(!g.expire(MS + g.deadline));
    rx.write_all(&[&fourth[5..], &wire::header(1, Status::Miss, 0)].concat())?;
    while g.unanswered > 1 {
        g.receive(0, &mut buf)?;
    }
    assert!(g.peers[0].input.is_empty());
    assert_eq!(g.attempts[0].outcome, Outcome::Late(Status::Miss));
    assert_eq!(g.pending, 1);
    assert!(g.expire(3 * MS + g.deadline));
    assert_eq!((g.next_expiry, g.pending), (4, 0));
    assert_eq!(limit.peak_after_drain(), 4);
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP"]
fn stochastic_demand_is_consumed_once_at_each_gate() -> Result<()> {
    let cfg = tcp_config(&[
        "--demand",
        "poisson",
        "--max-lag-us",
        "1000000",
        "--connections",
        "1",
        "--max-live",
        "1",
    ]);
    let limit = LiveLimit::new(1);
    let mut g = Generator::new(&cfg, 0, 7, &limit)?;
    let (peer, mut rx) = socket_pair(&cfg)?;
    g.peers.push(peer);
    g.start -= Duration::from_millis(20);
    g.arrivals = (0..7)
        .map(|ordinal| Arrival {
            at: (1 + ordinal as u64) * MS,
            conn: 0,
            ordinal,
        })
        .collect::<Vec<_>>()
        .into_iter();
    // Run the next opportunity through a different gate each time.
    assert!(limit.reserve(1));
    g.generate(g.now())?;
    limit.release(1);
    g.peers[0].window.earliest = SEC;
    g.generate(g.now())?;
    g.peers[0].window.earliest = 0;
    g.peers[0].writable = false;
    g.generate(g.now())?;
    g.peers[0].writable = true;
    g.peers[0].latency.answer(0, 11 * SEC, g.deadline);
    g.generate(g.now())?;
    g.peers[0].latency = Latency::default();
    assert!(g.attempts.is_empty() && g.paced_deadlines.is_empty());
    g.generate(g.now())?;
    let req = read_get(&mut rx)?;
    assert_eq!(req.id, 1);
    let a = &g.attempts[0];
    assert_eq!(a.ordinal, 4);
    assert_eq!(a.start - a.pre_write_ns, 5 * MS);
    assert_eq!(req.budget, (g.deadline - a.pre_write_ns) / 1000);
    assert!(g.paced_deadlines.is_empty());
    assert!(!g.expire(5 * MS + g.deadline - 1));
    g.generate(g.now())?;
    assert_eq!(g.attempts.len(), 1);
    rx.write_all(&wire::header(1, Status::Miss, 0))?;
    g.receive(0, &mut [0; HEADER])?;
    g.generate(g.now())?;
    // The blocked sixth opportunity never gets replayed or assigned an ID.
    assert_eq!(read_get(&mut rx)?.id, 2);
    assert_eq!(g.attempts[1].ordinal, 6);
    assert_eq!(g.arrivals.len(), 0);
    let mut summary = Local::default();
    for counts in g.local_rejected.values() {
        summary.add(*counts);
    }
    assert_eq!(
        (
            summary.window_full,
            summary.backoff,
            summary.shared_full,
            summary.socket_blocked
        ),
        (1, 1, 1, 1)
    );
    assert_eq!(
        (
            summary.generator_late,
            summary.rejected,
            summary.rtt_rejected
        ),
        (0, 1, 1)
    );
    g.expire(g.now() + g.deadline);
    assert_eq!(limit.peak_after_drain(), 1);
    Ok(())
}
