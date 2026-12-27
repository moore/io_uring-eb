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
fn reject_ambiguous_schedules_before_connecting() {
    for (args, message) in [
        (
            ["--rates", "200", "--generators", "3"],
            "evenly divide connections",
        ),
        (["--rates", "201", "--generators", "2"], "starts per phase"),
        (
            ["--windows", "1", "--generators", "2"],
            "fixed-rate scheduling",
        ),
        (
            ["--rates", "200", "--max-unanswered", "4"],
            "replies to every GET",
        ),
        (["--windows", "4", "--max-live", "4"], "fixed-rate schedule"),
    ] {
        assert!(
            bench(config(&args))
                .unwrap_err()
                .to_string()
                .contains(message)
        );
    }
}

#[test]
#[ignore = "requires loopback TCP"]
fn expired_redis_get_retains_its_slot_and_id_until_the_reply() -> Result<()> {
    let cfg = config(&[
        "--redis",
        "--max-unanswered",
        "1",
        "--rates",
        "100",
        "--deadline-us",
        "10000000",
        "--miss-every",
        "1",
        "--generators",
        "2",
    ]);
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let stream = TcpStream::connect(listener.local_addr()?)?;
    stream.set_read_timeout(Some(Duration::from_secs(1)))?;
    let (mut server, _) = listener.accept()?;
    let limit = LiveLimit::new(0);
    let mut c = Client::new(&cfg, 1, 3, &limit);
    c.peers.push(Peer::new(stream));
    c.offer(0, 0)?;
    c.expire(c.deadline);
    assert_eq!(
        (c.pending, c.peers[0].outstanding, c.peers[0].owed),
        (0, 0, 1)
    );
    c.offer(0, c.now())?;
    assert_eq!(c.attempts[1].outcome, Outcome::Limited);
    assert_eq!(c.peers[0].redis_ids, [2]);
    for index in [0, 2] {
        if index == 2 {
            c.offer(0, c.now())?;
            assert_eq!(c.peers[0].redis_ids, [6]);
        }
        server.write_all(b"$-1\r\n")?;
        while c.unanswered > 0 {
            c.receive(0, &mut [0; 2])?;
        }
        assert_eq!((c.pending, c.peers[0].owed), (0, 0));
    }
    let mut counts = Counts::default();
    for a in &c.attempts {
        counts.record(a);
    }
    assert_eq!(
        (counts.offered, counts.limited, counts.late, counts.misses),
        (3, 1, 1, 1)
    );
    assert_eq!(
        (counts.lag.len(), c.verified_misses, c.peak_unanswered),
        (2, 2, 1)
    );
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP"]
fn live_cap_releases_on_timeout_without_losing_redis_reply_order() -> Result<()> {
    let cfg = config(&[
        "--redis",
        "--max-live",
        "1",
        "--rates",
        "100",
        "--deadline-us",
        "10000000",
        "--miss-every",
        "3",
        "--bytes",
        "0",
    ]);
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let stream = TcpStream::connect(listener.local_addr()?)?;
    stream.set_read_timeout(Some(Duration::from_secs(1)))?;
    let (mut server, _) = listener.accept()?;
    let limit = LiveLimit::new(0);
    let mut c = Client::new(&cfg, 0, 3, &limit);
    c.peers.push(Peer::new(stream));
    c.offer(0, 0)?;
    c.offer(0, c.now())?;
    c.expire(c.deadline);
    c.offer(0, c.now())?;
    assert_eq!(c.attempts[1].outcome, Outcome::Limited);
    assert_eq!(c.peers[0].redis_ids, [1, 3]);
    assert_eq!((c.peak_live_per_stream, c.peak_unanswered), (1, 2));
    server.write_all(b"$0\r\n\r\n$-1\r\n")?;
    while c.unanswered > 1 {
        c.receive(0, &mut [0; 1])?;
    }
    assert_eq!((c.attempts[0].outcome, c.pending), (Outcome::Late, 1));
    while c.unanswered > 0 {
        c.receive(0, &mut [0; 1])?;
    }
    assert_eq!((c.attempts[2].outcome, c.pending), (Outcome::Miss, 0));
    assert_eq!((c.verified_hits, c.verified_misses), (1, 1));
    Ok(())
}

#[test]
fn late_reply_never_releases_a_second_slot_or_becomes_goodput() -> Result<()> {
    for state in [Outcome::Pending, Outcome::Timeout] {
        let mut a = Attempt {
            start: 100,
            lag: 0,
            queue_ns: None,
            latency: 0,
            conn: 0,
            outcome: state,
        };
        assert_eq!(a.finish(200, 100, Status::Hit)?, state == Outcome::Pending);
        assert_eq!(a.outcome, Outcome::Late);
        assert!(a.finish(201, 100, Status::Hit).is_err());
        let mut counts = Counts::default();
        counts.record(&a);
        assert_eq!((counts.late, counts.hits, counts.misses), (1, 0, 0));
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

#[test]
fn invalid_pacing_combinations() {
    for args in [
        &["--batch-size", "0"][..],
        &["--batch-size", "65"],
        &["--backlog", "4097"],
        &["--batch-wait-us", "1", "--batch-size", "1"],
        &[
            "--batch-wait-us",
            "50",
            "--backlog",
            "3",
            "--batch-size",
            "4",
        ],
    ] {
        let cfg = config(&[&["--rates", "100"][..], args].concat());
        assert!(cfg.validate_pacing().is_err());
    }
    for args in [
        ["--windows", "3", "--backlog", "2"],
        ["--windows", "3", "--max-live-total", "4"],
        ["--max-unanswered", "4", "--batch-size", "8"],
    ] {
        let base = if args[0] == "--windows" {
            &[][..]
        } else {
            &["--rates", "10"][..]
        };
        assert!(
            crate::Cli::try_parse_from(
                ["test", "bench"]
                    .into_iter()
                    .chain(base.iter().copied())
                    .chain(args)
            )
            .is_err()
        );
    }
}

#[test]
fn collection_stops_at_size_timer_or_half_budget() {
    let mut cfg = config(&[
        "--rates",
        "100",
        "--deadline-us",
        "501",
        "--batch-wait-us",
        "500",
        "--batch-size",
        "4",
    ]);
    assert_eq!(cfg.queue_capacity(), 4);
    let mut q = Queue::default();
    q.ids.push_back(0);
    assert!(!q.should_flush(&cfg, 250_499, cfg.batch_size, 1));
    assert!(q.should_flush(&cfg, 250_500, cfg.batch_size, 1));
    cfg.batch_wait_us = 150;
    assert!(!q.should_flush(&cfg, 149_999, cfg.batch_size, 1));
    assert!(q.should_flush(&cfg, 150_000, cfg.batch_size, 1));
    q.ids.extend([1, 2, 3]);
    assert!(q.should_flush(&cfg, 0, cfg.batch_size, 1));
    q.ready = true;
    assert_eq!(q.pop(), 0);
    assert!(q.should_flush(&cfg, 0, cfg.batch_size, 1));
    for _ in 0..3 {
        q.pop();
    }
    q.ids.push_back(4);
    assert!(!q.should_flush(&cfg, 0, cfg.batch_size, 1));
    cfg.batch_wait_us = 0;
    assert!(q.should_flush(&cfg, 0, cfg.batch_size, 1));
}

#[test]
#[ignore = "requires loopback TCP"]
fn idle_stream_flushes_at_half_the_original_budget_without_a_new_arrival() -> Result<()> {
    let cfg = config(&[
        "--rates",
        "10",
        "--deadline-us",
        "10000000",
        "--batch-size",
        "4",
        "--batch-wait-us",
        "7000000",
    ]);
    let limit = LiveLimit::new(1);
    let mut client = Client::new(&cfg, 0, 1, &limit);
    let (peer, mut rx) = socket_pair()?;
    client.peers.push(peer);
    // The generator was already one second late. Collection must end five
    // seconds after the scheduled start, even if nothing else is received.
    client.start = Instant::now() - Duration::from_secs(1);
    client.offer(0, 0)?;
    client.refill(client.deadline / 2 - 1, false)?;
    assert_eq!((client.waiting, client.pending), (1, 0));
    client.start = Instant::now() - Duration::from_secs(5);
    client.refill(client.deadline / 2, false)?;
    let req = read_get(&mut rx)?;
    assert!(req.id == 1 && req.budget <= cfg.deadline_us / 2);
    assert_eq!((client.waiting, client.pending), (0, 1));
    client.expire(client.deadline);
    assert_eq!(limit.peak_after_drain(), Some(1));
    Ok(())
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
                    let n = limit.reserve(3);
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
    assert_eq!(acquired, 7);
    assert_eq!(limit.peak_after_drain(), Some(7));
    assert_eq!(limit.reserve(10), 7);
    assert!(limit.full());
    assert_eq!(limit.reserve(2), 0);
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
    for frame in [wire::QUERY, resp::QUERY] {
        let bytes: Vec<_> = (0..frame * 4).map(|i| i as u8).collect();
        for split in 1..bytes.len() {
            let mut out = Output::default();
            assert_eq!(out.send(&mut Blocked, &bytes, frame)?, 0);
            assert!(!out.pending());
            let mut prefix = vec![0; split];
            let n = out.send(&mut &mut prefix[..], &bytes, frame)?;
            assert_eq!(n, split.div_ceil(frame));
            if out.pending() {
                out.finish(&mut Blocked)?;
                assert!(out.pending());
            }
            // Send the suffix a byte at a time. Untouched frames have not
            // been copied, so they can still be rebuilt with fresh budgets.
            while out.pending() {
                let mut one = [0];
                out.finish(&mut &mut one[..])?;
                prefix.push(one[0]);
            }
            assert_eq!(prefix, bytes[..n * frame]);
            assert_eq!(out.largest, n);
        }
        let mut out = Output::default();
        assert!(out.send(&mut &mut [][..], &bytes, frame).is_err());
    }
    Ok(())
}

fn socket_pair() -> Result<(Peer, TcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let tx = TcpStream::connect(listener.local_addr()?)?;
    let (rx, _) = listener.accept()?;
    tx.set_read_timeout(Some(Duration::from_secs(2)))?;
    rx.set_read_timeout(Some(Duration::from_secs(2)))?;
    Ok((Peer::new(tx), rx))
}

fn read_get(rx: &mut TcpStream) -> Result<wire::Request> {
    let mut frame = [0; wire::QUERY];
    rx.read_exact(&mut frame)?;
    Ok(wire::request(&frame)?.unwrap().0)
}

#[test]
#[ignore = "requires loopback TCP"]
fn grouped_refill_is_fifo_and_preserves_original_deadlines() -> Result<()> {
    let cfg = config(&[
        "--rates",
        "100",
        "--max-live",
        "2",
        "--backlog",
        "3",
        "--batch-size",
        "2",
        "--deadline-us",
        "10000000",
        "--miss-every",
        "1",
    ]);
    let limit = LiveLimit::new(2);
    let mut c = Client::new(&cfg, 0, 6, &limit);
    let (peer, mut rx) = socket_pair()?;
    c.peers.push(peer);
    c.start = Instant::now() - Duration::from_millis(10);
    for _ in 0..6 {
        c.offer(0, 0)?;
    }
    assert_eq!((c.pending, c.waiting, c.peak_waiting), (2, 3, 3));
    assert_eq!(c.attempts[5].outcome, Outcome::Limited);
    c.refill(c.now(), false)?;
    assert_eq!(c.peers[0].output.writes, 2);
    // A fragmented rejection frees its slot only at the end of the frame.
    rx.write_all(&wire::header(2, Status::Rejected, 0))?;
    for _ in 0..HEADER {
        assert!(limit.full());
        c.receive(0, &mut [0; 1])?;
    }
    assert_eq!(c.attempts[1].outcome, Outcome::Rejected);
    assert!(!limit.full());
    c.refill(c.now(), false)?;
    assert_eq!((c.pending, c.waiting, c.peers[0].output.writes), (2, 2, 3));
    for id in [3, 1] {
        rx.write_all(&wire::header(id, Status::Miss, 0))?;
        while c.attempts[id as usize - 1].outcome == Outcome::Pending {
            c.receive(0, &mut [0; HEADER])?;
        }
    }
    c.start = Instant::now() - Duration::from_millis(25);
    c.refill(c.now(), false)?;
    assert_eq!((c.pending, c.waiting, c.peers[0].output.writes), (2, 0, 4));
    assert_eq!(c.peers[0].output.grouped, 2);
    for id in 1..=5 {
        let req = read_get(&mut rx)?;
        assert_eq!(req.id, id);
        assert!(req.budget <= cfg.deadline_us - if id > 3 { 25000 } else { 10000 });
    }
    c.expire(c.deadline);
    assert_eq!(limit.peak_after_drain(), Some(2));
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP"]
fn silence_expires_waiting_and_late_id_cannot_release_a_new_slot() -> Result<()> {
    let cfg = config(&[
        "--rates",
        "100",
        "--max-live-total",
        "1",
        "--backlog",
        "2",
        "--deadline-us",
        "10000000",
        "--miss-every",
        "1",
    ]);
    let limit = LiveLimit::new(cfg.max_live_total);
    let mut c = Client::new(&cfg, 0, 4, &limit);
    let (one, mut rx) = socket_pair()?;
    let (two, mut other) = socket_pair()?;
    c.peers.extend([one, two]);
    c.start = Instant::now() - Duration::from_secs(2);
    c.offer(0, 0)?;
    c.offer(0, 0)?;
    c.offer(1, 1_000_000_000)?;
    assert_eq!((c.pending, c.waiting), (1, 2));
    c.start = Instant::now() - Duration::from_secs(10);
    c.expire(c.deadline);
    assert_eq!(c.attempts[1].outcome, Outcome::Unsent);
    let mut counts = Counts::default();
    counts.record(&c.attempts[1]);
    assert_eq!((counts.queue_expired, counts.unsent), (1, 1));
    c.refill(c.now(), false)?;
    assert_eq!(read_get(&mut other)?.id, 3);
    assert!(limit.full());
    rx.write_all(&wire::header(1, Status::Miss, 0))?;
    c.receive(0, &mut [0; HEADER])?;
    assert_eq!(c.attempts[0].outcome, Outcome::Late);
    assert!(limit.full());
    other.write_all(&wire::header(3, Status::Miss, 0))?;
    c.receive(1, &mut [0; HEADER])?;
    assert_eq!(limit.peak_after_drain(), Some(1));
    assert_eq!((c.pending, c.waiting, c.unanswered), (0, 0, 0));
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP"]
fn redis_timer_ends_early_for_capacity_backlog_and_drains_partial_group() -> Result<()> {
    let cfg = config(&[
        "--rates",
        "100",
        "--redis",
        "--max-live",
        "2",
        "--batch-size",
        "2",
        "--batch-wait-us",
        "5000000",
        "--deadline-us",
        "10000000",
        "--miss-every",
        "1",
    ]);
    let limit = LiveLimit::new(2);
    let mut c = Client::new(&cfg, 0, 4, &limit);
    let (peer, mut rx) = socket_pair()?;
    c.peers.push(peer);
    c.offer(0, 0)?;
    assert_eq!(c.peers[0].output.writes, 0);
    c.offer(0, 0)?;
    c.offer(0, 0)?;
    assert_eq!((c.peers[0].output.writes, c.waiting), (1, 1));
    rx.write_all(b"$-1\r\n")?;
    while c.pending == 2 {
        c.receive(0, &mut [0; 2])?;
    }
    c.refill(c.now(), false)?;
    assert_eq!(c.peers[0].redis_ids, [2, 3]);
    rx.write_all(b"$-1\r\n$-1\r\n")?;
    while c.pending > 0 {
        c.receive(0, &mut [0; 10])?;
    }
    c.offer(0, 0)?;
    c.refill(c.now(), true)?;
    assert_eq!(c.peers[0].redis_ids, [4]);
    let mut data = [0; resp::QUERY * 4];
    rx.read_exact(&mut data)?;
    for (i, frame) in data.as_chunks::<{ resp::QUERY }>().0.iter().enumerate() {
        assert_eq!(*frame, resp::get(cfg.key(i as u64 + 1)));
    }
    c.expire(c.deadline);
    assert_eq!(limit.peak_after_drain(), Some(2));
    Ok(())
}

#[test]
fn retirement_preset_selects_the_adaptive_client_and_accepts_smaller_limits() {
    let cfg = config(&["--rates", "20000", "--preset", "retire", "--client-trace"]);
    cfg.validate_pacing().unwrap();
    assert!(cfg.adaptive_client && cfg.client_trace);
    assert_eq!(
        (cfg.connections, cfg.generators, cfg.deadline_us),
        (8, 4, 2000)
    );
    assert_eq!(
        (
            cfg.max_live,
            cfg.max_live_total,
            cfg.queue_capacity(),
            cfg.batch_size,
            cfg.batch_wait_us
        ),
        (16, 256, 16, 16, 1000)
    );
    let short = config(&[
        "--preset",
        "retire",
        "--rates",
        "100000",
        "--deadline-us",
        "500",
        "--max-live",
        "8",
        "--batch-size",
        "4",
        "--backlog",
        "4",
    ]);
    short.validate_pacing().unwrap();
    assert_eq!(
        (
            short.deadline_us,
            short.max_live,
            short.batch_size,
            short.queue_capacity()
        ),
        (500, 8, 4, 4)
    );
    for args in [
        vec!["--windows", "1"],
        vec!["--rates", "10", "--full-refill"],
    ] {
        assert!(
            crate::Cli::try_parse_from(
                ["test", "bench", "--preset", "retire"]
                    .into_iter()
                    .chain(args)
            )
            .is_err()
        );
    }
}

#[test]
fn feedback_is_opt_in_and_respects_cli_bounds() {
    let fixed = config(&["--rates", "1"]);
    assert!(!fixed.adaptive_client);
    assert_eq!(
        (
            fixed.max_live,
            fixed.batch_size,
            fixed.batch_wait_us,
            fixed.queue_capacity()
        ),
        (0, 8, 0, 0)
    );
    let auto = config(&["--rates", "1", "--adaptive-client"]);
    assert_eq!(
        (
            auto.max_live,
            auto.batch_size,
            auto.batch_wait_us,
            auto.queue_capacity()
        ),
        (32, 16, 1000, 16)
    );
    for extra in [
        ["--max-live", "0"],
        ["--batch-wait-us", "0"],
        ["--batch-size", "1"],
        ["--backlog", "15"],
    ] {
        let args = [&["--rates", "10", "--adaptive-client"][..], &extra].concat();
        assert!(config(&args).validate_pacing().is_err());
    }
    for args in [
        &["--windows", "4", "--adaptive-client"][..],
        &[
            "--rates",
            "40",
            "--adaptive-client",
            "--max-unanswered",
            "8",
        ],
        &["--rates", "40", "--client-trace"],
    ] {
        assert!(
            crate::Cli::try_parse_from(["test", "bench"].into_iter().chain(args.iter().copied()))
                .is_err()
        );
    }
}

#[test]
fn feedback_adjusts_after_observations_and_ignores_future_rates() {
    let cfg = config(&[
        "--adaptive-client",
        "--rates",
        "1",
        "--connections",
        "1",
        "--client-trace",
    ]);
    let mut f = Feedback::new(&cfg);
    let single = Pace { live: 8, batch: 1 };
    assert_eq!(f.pace, single);
    f.events.good = 440;
    f.tick(&cfg, 20 * MS - 1, 500, false);
    assert_eq!(f.pace, single);
    f.tick(&cfg, 20 * MS, 500, false);
    assert_eq!(
        f.pace,
        Pace {
            live: 32,
            batch: 16
        }
    );
    for _ in 0..24 {
        f.written(16, 0);
    }
    f.tick(&cfg, 40 * MS, 1000, false);
    assert_eq!(f.pace.live, 16);
    // A timely stream can expand again after a stall.
    f.events.good = 428;
    f.tick(&cfg, 60 * MS, 1500, false);
    assert_eq!(
        f.pace,
        Pace {
            live: 32,
            batch: 16
        }
    );
    f.tick(&cfg, 80 * MS, 1650, false);
    assert_eq!(f.pace, single);
    f.tick(&cfg, 81 * MS, 1652, true);
    let t = json!(f.trace);
    assert_eq!(t["count"], 5);
    assert_eq!(t["windows"][1]["good"], 0);
    assert_eq!(t["windows"][1]["sent"], 384);
    assert_eq!(t["windows"][4]["offered"], 2);
}

#[test]
fn feedback_uses_the_deadline_fill_ratio_and_wait_time() {
    let cfg = config(&[
        "--adaptive-client",
        "--rates",
        "1",
        "--connections",
        "1",
        "--deadline-us",
        "500",
    ]);
    let mut f = Feedback::new(&cfg);
    f.events.good = 240;
    f.tick(&cfg, 20 * MS, 250, false);
    assert_eq!(f.pace, Pace { live: 8, batch: 4 });
    for (i, wait_ns) in [0, 200_000].into_iter().enumerate() {
        f.events.good = 220;
        for _ in 0..120 {
            f.written(2, 0);
        }
        f.events.queue_ns = 240 * wait_ns;
        f.tick(&cfg, (i as u64 + 2) * 20 * MS, (i + 2) * 250, false);
        assert_eq!(f.pace.live, [8, 10][i]);
    }
    let tight = config(&[
        "--adaptive-client",
        "--rates",
        "1",
        "--connections",
        "1",
        "--max-live",
        "3",
        "--batch-size",
        "4",
    ]);
    let mut f = Feedback::new(&tight);
    f.events.good = 600;
    f.tick(&tight, 20 * MS, 600, false);
    assert_eq!(f.pace, Pace { live: 3, batch: 3 });
}

#[test]
fn full_refills_need_capacity_or_an_expired_timer() {
    for flags in [
        &["--rates", "10", "--adaptive-client", "--batch-size", "4"][..],
        &[
            "--rates",
            "10",
            "--full-refill",
            "--batch-size",
            "4",
            "--batch-wait-us",
            "1000",
        ],
    ] {
        let cfg = config(flags);
        let mut q = Queue {
            ids: (0..4).collect(),
            ready: true,
        };
        assert!(!q.should_flush(&cfg, 200_000, 4, 3));
        assert!(q.should_flush(&cfg, 200_000, 4, 4));
        q.pop();
        assert!(!q.should_flush(&cfg, 200_000, 4, 4));
        assert!(q.should_flush(&cfg, 1_000_000, 4, 1));
    }
    assert!(
        config(&["--rates", "10", "--full-refill"])
            .validate_pacing()
            .is_err()
    );
}

#[test]
#[ignore = "requires loopback TCP"]
fn shrinking_the_window_preserves_old_slots_and_releases_on_reply() -> Result<()> {
    let cfg = config(&[
        "--rates",
        "10",
        "--adaptive-client",
        "--deadline-us",
        "10000000",
        "--batch-wait-us",
        "1000000",
        "--miss-every",
        "1",
    ]);
    let limit = LiveLimit::new(4);
    let mut c = Client::new(&cfg, 0, 5, &limit);
    let (peer, mut rx) = socket_pair()?;
    c.peers.push(peer);
    c.feedback.pace = Pace { live: 4, batch: 4 };
    for _ in 0..4 {
        c.offer(0, 0)?;
    }
    assert_eq!(c.peers[0].output.grouped, 4);
    c.feedback.pace = Pace { live: 2, batch: 1 };
    c.offer(0, 0)?;
    assert_eq!((c.pending, c.waiting), (4, 1));
    for id in 1..=3 {
        assert_eq!(read_get(&mut rx)?.id, id);
        rx.write_all(&wire::header(id, Status::Miss, 0))?;
        while c.attempts[id as usize - 1].outcome == Outcome::Pending {
            c.receive(0, &mut [0; HEADER])?;
        }
        c.refill(c.now(), false)?;
        assert_eq!(c.waiting, usize::from(id < 3));
    }
    assert_eq!(c.pending, 2);
    assert_eq!(read_get(&mut rx)?.id, 4);
    assert_eq!(read_get(&mut rx)?.id, 5);
    c.expire(c.deadline);
    assert_eq!(limit.peak_after_drain(), Some(4));
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP"]
fn a_sparse_stream_stops_collecting_before_the_next_tick() -> Result<()> {
    let cfg = config(&[
        "--rates",
        "10",
        "--adaptive-client",
        "--deadline-us",
        "10000000",
        "--batch-wait-us",
        "1000000",
    ]);
    let limit = LiveLimit::new(32);
    let mut c = Client::new(&cfg, 0, 2, &limit);
    let (peer, mut rx) = socket_pair()?;
    c.peers.push(peer);
    c.feedback.pace = Pace {
        live: 32,
        batch: 16,
    };
    c.offer(0, 0)?;
    c.refill(adaptive::IDLE_NS - 1, false)?;
    assert_eq!(c.waiting, 1);
    c.start = Instant::now() - Duration::from_millis(1);
    c.refill(adaptive::IDLE_NS, false)?;
    assert_eq!(read_get(&mut rx)?.id, 1);
    c.offer(0, 1_000_000)?;
    assert_eq!((c.pending, c.waiting), (2, 0));
    assert_eq!(read_get(&mut rx)?.id, 2);
    assert_eq!(c.feedback.pace.batch, 16);
    c.expire(c.deadline + 1_000_000);
    assert_eq!(limit.peak_after_drain(), Some(2));
    Ok(())
}
