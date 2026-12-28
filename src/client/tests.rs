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
        &["--batch-wait-us", "0"],
        &["--max-live", "1"],
        &["--max-live-total", "0"],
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
}

#[test]
fn adaptive_client_defaults_and_queue_bounds() {
    let cfg = config(&["--rates", "20000"]);
    cfg.validate_pacing().unwrap();
    assert_eq!(
        (cfg.connections, cfg.generators, cfg.deadline_us),
        (8, 4, 2000)
    );
    assert_eq!(
        (
            cfg.max_live,
            cfg.queue_capacity(cfg.max_live),
            cfg.batch_size,
            cfg.batch_wait_us
        ),
        (16, 16, 16, 1000)
    );
    assert_eq!(cfg.queue_capacity(3), 3);
    assert_eq!(cfg.queue_capacity(32), 16);
    let fixed = config(&["--rates", "20000", "--backlog", "32"]);
    assert_eq!(fixed.queue_capacity(3), 32);
}

#[test]
fn full_refills_need_capacity_or_an_expired_timer() {
    let mut cfg = config(&["--rates", "10", "--batch-size", "4", "--deadline-us", "501"]);
    let mut q = Queue {
        ids: (0..4).collect(),
    };
    assert!(!q.should_flush(&cfg, 200_000, 4, 3));
    assert!(q.should_flush(&cfg, 200_000, 4, 4));
    q.pop();
    assert!(!q.should_flush(&cfg, 250_499, 4, 4));
    assert!(q.should_flush(&cfg, 250_500, 4, 1));
    cfg.batch_wait_us = 150;
    assert!(!q.should_flush(&cfg, 149_999, 4, 1));
    assert!(q.should_flush(&cfg, 150_000, 4, 1));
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
    assert_eq!(limit.peak_after_drain(), 7);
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
    assert!(out.send(&mut &mut [][..], &bytes).is_err());
    Ok(())
}

fn socket_pair(cfg: &Bench) -> Result<(Peer, TcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let tx = TcpStream::connect(listener.local_addr()?)?;
    let (rx, _) = listener.accept()?;
    tx.set_read_timeout(Some(Duration::from_secs(2)))?;
    rx.set_read_timeout(Some(Duration::from_secs(2)))?;
    Ok((Peer::new(tx, cfg.max_live), rx))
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
        "--generators",
        "1",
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
    let (peer, mut rx) = socket_pair(&cfg)?;
    c.peers.push(peer);
    c.start = Instant::now() - Duration::from_millis(10);
    for _ in 0..6 {
        c.offer(0, 0)?;
    }
    assert_eq!((c.pending, c.waiting, c.peak_waiting), (2, 3, 3));
    assert_eq!(c.attempts[5].outcome, Outcome::Limited);
    c.refill(c.now(), false)?;
    assert_eq!(c.peers[0].output.writes, 2);
    // A fragmented reply frees its slot only at the end of the frame.
    rx.write_all(&wire::header(2, Status::Miss, 0))?;
    for _ in 0..HEADER {
        assert!(limit.full());
        c.receive(0, &mut [0; 1])?;
    }
    assert_eq!(c.attempts[1].outcome, Outcome::Miss);
    assert!(!limit.full());
    c.refill(c.now(), false)?;
    assert_eq!((c.pending, c.waiting, c.peers[0].output.writes), (2, 2, 3));
    for id in [3, 1] {
        rx.write_all(&wire::header(id, Status::Miss, 0))?;
        while c.attempts[id as usize - 1].outcome == Outcome::Pending {
            c.receive(0, &mut [0; HEADER])?;
        }
    }
    c.feedback.pace.batch = 2;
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
    assert_eq!(limit.peak_after_drain(), 2);
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP"]
fn silence_expires_waiting_and_late_id_cannot_release_a_new_slot() -> Result<()> {
    let cfg = config(&[
        "--generators",
        "1",
        "--rates",
        "100",
        "--max-live-total",
        "1",
        "--batch-size",
        "2",
        "--backlog",
        "2",
        "--deadline-us",
        "10000000",
        "--miss-every",
        "1",
    ]);
    let limit = LiveLimit::new(cfg.max_live_total);
    let mut c = Client::new(&cfg, 0, 4, &limit);
    let (one, mut rx) = socket_pair(&cfg)?;
    let (two, mut other) = socket_pair(&cfg)?;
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
    rx.write_all(&wire::header(1, Status::Rejected, 0))?;
    while c.unanswered > 1 {
        c.receive(0, &mut [0; HEADER])?;
    }
    assert_eq!(c.attempts[0].outcome, Outcome::Late);
    assert_eq!((c.peers[0].window.naks, c.peers[0].window.cuts), (1, 1));
    assert_eq!(c.feedback.events.good, 0);
    assert!(limit.full());
    other.write_all(&wire::header(3, Status::Miss, 0))?;
    c.receive(1, &mut [0; HEADER])?;
    assert_eq!(limit.peak_after_drain(), 1);
    assert_eq!((c.pending, c.waiting, c.unanswered), (0, 0, 0));
    Ok(())
}

#[test]
fn feedback_adjusts_after_observations_and_ignores_future_rates() {
    let cfg = config(&[
        "--generators",
        "1",
        "--rates",
        "1",
        "--connections",
        "1",
        "--max-live",
        "32",
    ]);
    let mut f = Feedback::new(&cfg);
    let single = Pace { live: 8, batch: 1 };
    assert_eq!(f.pace, single);
    f.events.good = 440;
    f.tick(&cfg, 20 * MS - 1, 500);
    assert_eq!(f.pace, single);
    f.tick(&cfg, 20 * MS, 500);
    assert_eq!(
        f.pace,
        Pace {
            live: 32,
            batch: 16
        }
    );
    for _ in 0..24 {
        f.written(16);
    }
    f.tick(&cfg, 40 * MS, 1000);
    assert_eq!(f.pace.live, 16);
    // A timely stream can expand again after a stall.
    f.events.good = 428;
    f.tick(&cfg, 60 * MS, 1500);
    assert_eq!(
        f.pace,
        Pace {
            live: 32,
            batch: 16
        }
    );
    f.tick(&cfg, 80 * MS, 1650);
    assert_eq!(f.pace, single);
}

#[test]
fn feedback_uses_the_deadline_fill_ratio_and_wait_time() {
    let cfg = config(&[
        "--generators",
        "1",
        "--rates",
        "1",
        "--connections",
        "1",
        "--deadline-us",
        "500",
    ]);
    let mut f = Feedback::new(&cfg);
    f.events.good = 240;
    f.tick(&cfg, 20 * MS, 250);
    assert_eq!(f.pace, Pace { live: 8, batch: 4 });
    for (i, wait_ns) in [0, 200_000].into_iter().enumerate() {
        f.events.good = 220;
        for _ in 0..120 {
            f.written(2);
        }
        f.events.queue_ns = 240 * wait_ns;
        f.tick(&cfg, (i as u64 + 2) * 20 * MS, (i + 2) * 250);
        assert_eq!(f.pace.live, [8, 10][i]);
    }
    let tight = config(&[
        "--generators",
        "1",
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
    f.tick(&tight, 20 * MS, 600);
    assert_eq!(f.pace, Pace { live: 3, batch: 3 });
}

#[test]
#[ignore = "requires loopback TCP"]
fn shrinking_the_window_preserves_old_slots_and_releases_on_reply() -> Result<()> {
    let cfg = config(&[
        "--generators",
        "1",
        "--rates",
        "10",
        "--deadline-us",
        "10000000",
        "--batch-wait-us",
        "1000000",
        "--miss-every",
        "1",
    ]);
    let limit = LiveLimit::new(4);
    let mut c = Client::new(&cfg, 0, 5, &limit);
    let (peer, mut rx) = socket_pair(&cfg)?;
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
    assert_eq!(limit.peak_after_drain(), 4);
    Ok(())
}

#[test]
#[ignore = "requires loopback TCP"]
fn a_sparse_stream_stops_collecting_before_the_next_tick() -> Result<()> {
    let cfg = config(&[
        "--generators",
        "1",
        "--rates",
        "10",
        "--deadline-us",
        "10000000",
        "--batch-wait-us",
        "1000000",
    ]);
    let limit = LiveLimit::new(32);
    let mut c = Client::new(&cfg, 0, 2, &limit);
    let (peer, mut rx) = socket_pair(&cfg)?;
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
    assert_eq!(limit.peak_after_drain(), 2);
    Ok(())
}

#[test]
fn a_nak_only_cuts_once_for_everything_already_in_flight() {
    let demand = Pace {
        live: 16,
        batch: 16,
    };
    let mut w = Window::new(16);
    w.sent(42);
    w.nak(31, demand);
    let after = w.pace(demand);
    assert_eq!((after.live, after.batch), (12, 12));
    // The last response in this burst can be for an older GET. Even if
    // more GETs have started, old replies neither cut nor earn recovery.
    w.sent(60);
    w.nak(42, demand);
    w.nak(22, demand);
    for id in 1..22 {
        w.success(id);
    }
    assert_eq!(w.pace(demand), after);
    assert_eq!((w.naks, w.cuts, w.increases), (3, 1, 0));
    w.nak(43, demand);
    assert!(w.pace(demand).live < after.live);
    assert_eq!(w.cuts, 2);
    // A change in generator demand cannot undo a cut.
    let sparse = Pace { live: 1, batch: 1 };
    assert_eq!(w.pace(sparse), sparse);
    assert!(w.pace(demand).live < after.live);
    // Repeated pressure still permits one probe. Sustained useful replies
    // can restore the original cap but never exceed it.
    for id in 61..=100 {
        w.sent(id);
        w.nak(id, demand);
    }
    assert_eq!(w.pace(demand), sparse);
    for id in 101..=115 {
        w.sent(id);
        w.success(id);
    }
    assert_eq!(w.pace(demand), sparse);
    w.sent(116);
    w.success(116);
    assert_eq!(w.limit, 2);
    for id in 117..=400 {
        w.sent(id);
        w.success(id);
    }
    assert_eq!(w.increases, 15);
    assert_eq!(w.pace(demand), demand);
}

#[test]
fn responsive_naks_do_not_trigger_the_shared_stall_rule() {
    let cfg = config(&["--connections", "2", "--generators", "1", "--rates", "100"]);
    let mut f = Feedback::new(&cfg);
    f.written(1000);
    f.events.naks = 900;
    f.events.good = 100;
    f.tick(&cfg, 20 * MS, 1000);
    assert_eq!((f.pace.live, f.pace.batch), (16, 16));
}

#[test]
#[ignore = "requires loopback TCP"]
fn a_fragmented_nak_clips_refills_only_on_the_affected_stream() -> Result<()> {
    let cfg = config(&[
        "--generators",
        "1",
        "--connections",
        "2",
        "--rates",
        "100",
        "--max-live",
        "2",
        "--batch-size",
        "2",
        "--deadline-us",
        "10000000",
        "--batch-wait-us",
        "1000000",
        "--miss-every",
        "1",
    ]);
    let limit = LiveLimit::new(4);
    let mut c = Client::new(&cfg, 0, 7, &limit);
    let (one, mut rx) = socket_pair(&cfg)?;
    let (two, mut other) = socket_pair(&cfg)?;
    c.peers.extend([one, two]);
    c.feedback.pace = Pace { live: 2, batch: 2 };
    for conn in [0, 0, 1, 1, 0, 0] {
        c.offer(conn, 0)?;
    }
    for id in 1..=4 {
        assert_eq!(read_get(if id < 3 { &mut rx } else { &mut other })?.id, id);
    }
    rx.write_all(&wire::header(2, Status::Rejected, 0))?;
    for _ in 0..HEADER {
        assert!(limit.full());
        assert_eq!(c.peers[0].window.limit, 2);
        c.receive(0, &mut [0; 1])?;
    }
    assert_eq!(c.attempts[1].outcome, Outcome::Rejected);
    assert_eq!(c.peers[0].window.limit, 1);
    assert_eq!(c.peers[1].window.limit, 2);
    c.offer(0, 0)?;
    assert_eq!(c.attempts[6].outcome, Outcome::Limited);
    c.refill(0, false)?;
    assert_eq!((c.pending, c.waiting), (3, 2));
    // No retransmit. Once the old GET finishes, the reduced batch target
    // permits the queued ID to go immediately, before any timer fires.
    rx.write_all(&wire::header(1, Status::Miss, 0))?;
    while c.peers[0].outstanding > 0 {
        c.receive(0, &mut [0; HEADER])?;
    }
    c.refill(0, false)?;
    assert_eq!(read_get(&mut rx)?.id, 5);
    assert_eq!((c.pending, c.waiting), (3, 1));
    assert_eq!(c.feedback.events.good, 1);
    rx.write_all(&wire::header(5, Status::Miss, 0))?;
    while c.peers[0].outstanding > 0 {
        c.receive(0, &mut [0; HEADER])?;
    }
    c.refill(0, false)?;
    assert_eq!(read_get(&mut rx)?.id, 6);
    assert_eq!((c.pending, c.waiting), (3, 0));
    c.expire(c.deadline);
    assert_eq!(limit.peak_after_drain(), 4);
    Ok(())
}
