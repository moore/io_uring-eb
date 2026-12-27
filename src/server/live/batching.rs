//! Live checks of the server-side group boundaries. Inject complete or
//! partial byte strings at the parser when a test needs a precise TCP split.
use super::*;
use anyhow::Context;
use clap::Parser;

fn grouped(bytes: u32, stage: ServerBatch, opts: &str) -> Result<(tempfile::TempDir, Server)> {
    buffered(bytes, stage, "receive", opts)
}

fn buffered(
    bytes: u32,
    stage: ServerBatch,
    clock: &str,
    opts: &str,
) -> Result<(tempfile::TempDir, Server)> {
    let root = tempfile::tempdir_in("target")?;
    let dir = root.path().join("db");
    fixture::build(&dir, 4, bytes)?;
    let cli = crate::Cli::try_parse_from(
        [
            "test",
            "serve",
            dir.to_str().unwrap(),
            "--addr",
            "127.0.0.1:0",
            "--clock",
            clock,
            "--transfer",
            "buffer",
            "--write-mode",
            "direct",
            "--writes",
            "batch",
            "--no-pipe-probe",
        ]
        .into_iter()
        .chain(opts.split_whitespace()),
    )?;
    let crate::Command::Serve(mut cfg) = cli.command else {
        unreachable!()
    };
    cfg.server_batch = stage;
    let s = Server::new(cfg)?;
    Ok((root, s))
}

const MODES: [ServerBatch; 3] = [ServerBatch::Queue, ServerBatch::Clock, ServerBatch::Full];
const BUDGET: u64 = 2_000_000;

fn inject(s: &mut Server, conn: usize, bytes: &[u8]) -> Result<()> {
    s.conns[conn].input.extend_from_slice(bytes);
    s.parse_input(conn)
}

fn reap_reads(s: &mut Server) -> Result<()> {
    s.ring.flush()?;
    let started = Instant::now();
    while s.reads != 0 {
        ensure!(
            started.elapsed() < Duration::from_secs(2),
            "unfinished reads"
        );
        wait(&mut [interest(s.ring.fd(), libc::POLLIN)], 100)?;
        s.complete()?;
    }
    Ok(())
}

fn drained(s: &Server) {
    assert_eq!(
        (s.get_count(), s.queued(), s.reads, s.outbound),
        (0, 0, 0, 0)
    );
    assert_eq!((s.groups.live(), s.groups.len(), s.jobs.len()), (0, 0, 0));
    assert_eq!(s.groups.stats.released, s.groups.stats.enqueued);
    assert_eq!(s.free.len(), s.cfg.pipes);
    assert!(s.conns.iter().all(|(_, c)| c.ready.is_empty()
        && c.writer.is_none()
        && c.outstanding == 0
        && c.bytes == 0));
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn admission_only_uses_capacity_even_after_positive_budgets_elapse() -> Result<()> {
    for stage in [ServerBatch::Off, ServerBatch::Queue, ServerBatch::Full] {
        let (_root, mut s) = buffered(
            4096,
            stage,
            "admission",
            "--target-us 700 --initial-limit 5 --max-outstanding 8 --control-trace --clients 1",
        )?;
        let mut client = connect(&s)?;
        s.accept()?;
        assert!(s.start.is_none());
        inject(&mut s, 0, &query(99, 0, 0))?;
        let frames = (0..6)
            .flat_map(|i| query(i, if i == 2 { u64::MAX } else { 1 }, i % 5))
            .collect::<Vec<_>>();
        inject(&mut s, 0, &frames)?;
        assert_eq!((s.stats.expired_on_arrival, s.stats.infeasible), (1, 0));
        assert_eq!(
            (s.queued(), s.stats.limited, s.stats.untimed_drops),
            (5, 1, 1)
        );
        // A tick with no exits reduces admission. Already admitted GETs
        // retain their slots, including the four delayed hits and a miss.
        let began = Instant::now();
        while s.limit() == Some(5) && began.elapsed() < Duration::from_secs(2) {
            thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(s.limit(), Some(3));
        inject(&mut s, 0, &query(100, 1, 0))?;
        assert_eq!((s.queued(), s.stats.dropped_full), (5, 2));
        s.dispatch()?;
        reap_reads(&mut s)?;
        s.write_ready(0)?;
        s.complete()?;
        let mut ids = (0..5)
            .map(|_| read_member(&mut client, 0, 4096))
            .collect::<Result<Vec<_>>>()?;
        ids.sort_unstable();
        assert_eq!(ids, [0, 1, 2, 3, 4]);
        assert_eq!((s.stats.file_reads, s.stats.completed), (4, 5));
        assert_eq!((s.stats.dropped_dispatch, s.stats.dropped_output), (0, 0));
        assert_eq!((s.clock_reads.get(), s.stats.queue_us), (0, 0));
        drained(&s);
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn admission_only_rejections_do_not_consume_get_slots() -> Result<()> {
    let (_root, mut s) = buffered(
        4096,
        ServerBatch::Full,
        "admission",
        "--target-us 700 --initial-limit 1 --max-outstanding 8 --reject-overload",
    )?;
    let mut client = connect(&s)?;
    s.accept()?;
    let frames = (1..=3).flat_map(|id| query(id, 1, 1)).collect::<Vec<_>>();
    inject(&mut s, 0, &frames)?;
    assert_eq!(
        (s.get_count(), s.rejections, s.stats.dropped_full),
        (1, 1, 1)
    );
    s.write_ready(0)?;
    s.complete()?;
    let mut header = [0; HEADER];
    client.read_exact(&mut header)?;
    assert_eq!(header, wire::header(2, Status::Rejected, 0));
    assert_eq!((s.get_count(), s.rejections, s.stats.file_reads), (1, 0, 0));
    s.dispatch()?;
    reap_reads(&mut s)?;
    s.write_ready(0)?;
    s.complete()?;
    check(&mut client, 1, 1, 4096)?;
    assert_eq!(
        (s.stats.rejected, s.stats.admitted, s.clock_reads.get()),
        (1, 1, 0)
    );
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn grouped_clocks_and_publications_are_per_slice() -> Result<()> {
    for mode in MODES {
        let (_root, mut s) = grouped(4096, mode, "--clients 1")?;
        let client = connect(&s)?;
        s.accept()?;
        let gets = (0..16)
            .flat_map(|i| query(i, BUDGET, i % 4))
            .collect::<Vec<_>>();
        inject(&mut s, 0, &gets)?;
        assert_eq!(
            (
                s.groups.len(),
                s.queued(),
                s.get_count(),
                s.clock_reads.get()
            ),
            (1, 16, 16, 1)
        );
        s.dispatch()?;
        assert_eq!(
            s.clock_reads.get(),
            if mode == ServerBatch::Queue { 33 } else { 3 }
        );
        assert_eq!((s.reads, s.queued(), s.get_count()), (16, 0, 16));
        assert_eq!((s.groups.stats.slices, s.groups.stats.dequeued), (1, 1));
        let counters = serde_json::to_value(&s.ring.counters)?;
        assert_eq!(counters["sqes"], 16);
        assert_eq!(
            counters["pushes"],
            if mode == ServerBatch::Full { 1 } else { 16 }
        );
        assert_eq!(counters["enters"], 0);
        reap_reads(&mut s)?;
        assert_eq!(
            s.conns[0].ready.len(),
            if mode == ServerBatch::Full { 1 } else { 16 }
        );
        let counters = serde_json::to_value(&s.ring.counters)?;
        assert_eq!(counters["cqes"], 16);
        assert_eq!(s.stats.dequeued, 16);
        s.disconnect(0)?;
        drop(client);
        drained(&s);
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn split_frames_capacity_and_fifo_are_counted_in_gets() -> Result<()> {
    for mode in MODES {
        let (_root, mut s) = grouped(
            4096,
            mode,
            "--clients 2 --max-outstanding 5 --queue 5 --server-batch-size 2",
        )?;
        let _a = connect(&s)?;
        let _b = connect(&s)?;
        s.accept()?;
        let bytes = (1..=5)
            .flat_map(|i| query(i, BUDGET, i % 4))
            .collect::<Vec<_>>();
        inject(&mut s, 0, &bytes[..31])?;
        assert_eq!(
            (s.groups.len(), s.queued(), s.conns[0].input.len()),
            (1, 1, 5)
        );
        inject(&mut s, 1, &query(6, BUDGET, 0))?;
        inject(&mut s, 0, &bytes[31..])?;
        assert_eq!(
            (s.groups.len(), s.get_count(), s.stats.dropped_full),
            (4, 5, 1)
        );
        assert_eq!(s.stats.untimed_drops, 1);
        assert_eq!(s.clock_reads.get(), 3);
        assert!(s.conns[0].input.is_empty());
        s.disconnect(0)?;
        assert_eq!(
            (s.groups.len(), s.get_count(), s.groups.stats.canceled_gets),
            (1, 1, 4)
        );
        s.dispatch()?;
        assert_eq!(s.conns[1].outstanding, 1);
        s.disconnect(1)?;
        reap_reads(&mut s)?;
        drained(&s);
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn partial_dispatch_keeps_suffix_in_order_with_original_deadlines() -> Result<()> {
    for mode in MODES {
        let (_root, mut s) = grouped(4096, mode, "--clients 2 --depth 2")?;
        let _a = connect(&s)?;
        let _b = connect(&s)?;
        s.accept()?;
        let first = [
            query(1, BUDGET, 0),
            query(2, BUDGET, 1),
            query(3, 100_000, 2),
            query(4, BUDGET, 3),
        ]
        .concat();
        inject(&mut s, 0, &first)?;
        inject(&mut s, 1, &query(5, BUDGET, 1))?;
        s.dispatch()?;
        assert_eq!(
            (s.groups.len(), s.queued(), s.reads, s.groups.stats.slices),
            (2, 3, 2, 1)
        );
        assert_eq!((s.conns[0].outstanding, s.conns[1].outstanding), (4, 1));
        reap_reads(&mut s)?;
        assert!(s.conns[1].ready.is_empty());
        *s.start.as_mut().unwrap() -= Duration::from_millis(200);
        s.dispatch()?;
        assert_eq!((s.groups.stats.slices, s.groups.stats.dequeued), (3, 2));
        assert_eq!(
            (
                s.stats.dequeued,
                s.stats.file_reads,
                s.stats.dropped_dispatch
            ),
            (5, 4, 1)
        );
        assert_eq!((s.queued(), s.reads, s.get_count()), (0, 2, 4));
        assert!(s.stats.queue_us >= 3 * 200_000);
        reap_reads(&mut s)?;
        s.disconnect(0)?;
        s.disconnect(1)?;
        drained(&s);
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn disconnect_cancels_only_the_unscheduled_suffix() -> Result<()> {
    for mode in MODES {
        let (_root, mut s) = grouped(4096, mode, "--clients 1 --depth 1")?;
        let _a = connect(&s)?;
        s.accept()?;
        inject(
            &mut s,
            0,
            &[
                query(1, BUDGET, 0),
                query(2, BUDGET, 1),
                query(3, BUDGET, 2),
            ]
            .concat(),
        )?;
        s.dispatch()?;
        s.disconnect(0)?;
        assert_eq!(
            (
                s.queued(),
                s.get_count(),
                s.reads,
                s.groups.stats.canceled_gets
            ),
            (0, 1, 1, 2)
        );
        assert_eq!(s.groups.live(), usize::from(mode == ServerBatch::Full));
        reap_reads(&mut s)?;
        drained(&s);
        assert_eq!(s.stats.completed, 0);
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn malformed_frame_unwinds_the_unfinished_receive() -> Result<()> {
    for invalid in [vec![0; wire::REQUEST], query(2, u64::MAX, 0).to_vec()] {
        let (_root, mut s) = grouped(1, ServerBatch::Full, "--clients 1")?;
        let _a = connect(&s)?;
        s.accept()?;
        *s.start.as_mut().unwrap() -= Duration::from_secs(1);
        inject(&mut s, 0, &[query(1, BUDGET, 1).to_vec(), invalid].concat())?;
        assert!(s.conns[0].closed);
        assert_eq!(
            (
                s.stats.framing_errors,
                s.stats.admitted,
                s.groups.stats.canceled_gets
            ),
            (1, 1, 1)
        );
        drained(&s);
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn full_group_is_independent_under_slow_io() -> Result<()> {
    let (_root, mut s) = grouped(4096, ServerBatch::Full, "--clients 1")?;
    let (gate, mut release) = io::pipe()?;
    s.ring.gate = Some((4096, gate));
    let mut client = connect(&s)?;
    s.accept()?;
    inject(
        &mut s,
        0,
        &[
            query(1, BUDGET, 1),
            query(2, BUDGET, 2),
            query(3, BUDGET, 4),
        ]
        .concat(),
    )?;
    assert_eq!(s.groups.len(), 1);
    s.dispatch()?;
    s.write_ready(0)?;
    s.ring.flush()?;
    let worker = thread::spawn(move || s.run());
    check(&mut client, 3, 4, 0)?;
    check(&mut client, 2, 2, 4096)?;
    release.write_all(&[1])?;
    check(&mut client, 1, 1, 4096)?;
    drop(client);
    let stats = worker.join().unwrap()?;
    assert_eq!(
        (stats.completed, stats.file_reads, stats.io_errors),
        (3, 2, 0)
    );
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn short_write_spans_two_groups_and_expired_partial_frame_must_finish() -> Result<()> {
    let (_root, mut s) = grouped(0, ServerBatch::Full, "--clients 1 --server-batch-size 2")?;
    let mut c = connect(&s)?;
    s.accept()?;
    inject(
        &mut s,
        0,
        &[
            query(1, BUDGET, 4),
            query(2, BUDGET, 1),
            query(3, BUDGET, 2),
            query(4, BUDGET, 3),
        ]
        .concat(),
    )?;
    s.dispatch()?;
    assert_eq!((s.conns[0].ready.len(), s.groups.stats.ready_gets), (2, 4));
    let slots = s.conns[0]
        .ready
        .iter()
        .flat_map(|head| s.ready_run(head))
        .copied()
        .collect::<Vec<_>>();
    let frames = slots
        .iter()
        .flat_map(|slot| s.ring.frame(*slot, HEADER).iter().copied())
        .collect::<Vec<_>>();
    s.conns[0].writer = s.pop_ready(0);
    let n = 2 * HEADER + 5;
    s.conns[0].stream.write_all(&frames[..n])?;
    s.record_batch(0, &slots, n);
    s.complete()?;
    assert_eq!(s.groups.live(), 1);
    assert_eq!(s.conns[0].writer, Some(slots[2]));
    s.jobs[slots[2]].end = Deadline(0);
    s.write_ready(0)?;
    s.complete()?;
    s.write_ready(0)?;
    s.complete()?;
    for key in [4, 1, 2, 3] {
        check(&mut c, if key == 4 { 1 } else { key + 1 }, key, 0)?;
    }
    assert_eq!((s.stats.completed, s.stats.file_reads), (4, 0));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn overload_and_infeasible_rejections_never_spend_get_or_read_slots() -> Result<()> {
    for mode in MODES {
        let (_root, mut s) = grouped(
            4096,
            mode,
            "--clients 2 --max-outstanding 4 --fair-share --reject-overload",
        )?;
        let _a = connect(&s)?;
        let _b = connect(&s)?;
        s.accept()?;
        s.contenders = 2;
        inject(
            &mut s,
            0,
            &[
                query(1, 0, 0),
                query(2, 1, 0),
                query(3, BUDGET, 0),
                query(4, BUDGET, 0),
                query(5, BUDGET, 0),
                query(6, BUDGET, 0),
            ]
            .concat(),
        )?;
        // An infeasible reply is already pending, so excess work is silent.
        assert_eq!(
            (
                s.stats.expired_on_arrival,
                s.stats.infeasible,
                s.stats.untimed_drops
            ),
            (1, 1, 2)
        );
        assert_eq!(
            (s.get_count(), s.conns[0].outstanding, s.rejections),
            (2, 3, 1)
        );
        inject(
            &mut s,
            1,
            &[
                query(7, BUDGET, 0),
                query(8, BUDGET, 0),
                query(9, BUDGET, 0),
            ]
            .concat(),
        )?;
        assert_eq!(
            (
                s.groups.len(),
                s.get_count(),
                s.rejections,
                s.stats.overload_replies
            ),
            (2, 4, 2, 1)
        );
        s.dispatch()?;
        assert_eq!(
            (
                s.stats.admitted,
                s.stats.dequeued,
                s.stats.file_reads,
                s.reads
            ),
            (4, 4, 4, 4)
        );
        reap_reads(&mut s)?;
        s.disconnect(0)?;
        s.disconnect(1)?;
        drained(&s);
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn byte_limit_and_expired_ready_member_release_their_own_credits() -> Result<()> {
    let (_root, mut s) = grouped(4096, ServerBatch::Full, "--clients 1 --batch-audit")?;
    let mut client = connect(&s)?;
    s.accept()?;
    // Clamp reservations after allocating the slot buffers.
    s.cfg.outbound = 6 * (HEADER + 4096);
    inject(
        &mut s,
        0,
        &[
            query(1, BUDGET, 0),
            query(2, BUDGET, 0),
            query(3, BUDGET, 0),
            query(4, BUDGET, 0),
        ]
        .concat(),
    )?;
    s.dispatch()?;
    assert_eq!(
        (
            s.get_count(),
            s.reads,
            s.stats.dropped_full,
            s.groups.stats.timed_groups
        ),
        (3, 3, 1, 1)
    );
    reap_reads(&mut s)?;
    let slots = s.ready_run(s.conns[0].ready.front().unwrap()).to_vec();
    assert_eq!(slots.len(), 3);
    let ids = slots
        .iter()
        .map(|slot| u64::from_be_bytes(s.ring.frame(*slot, HEADER)[..8].try_into().unwrap()))
        .collect::<Vec<_>>();
    s.jobs[slots[1]].end = Deadline(0);
    for i in [0, 2] {
        s.write_ready(0)?;
        s.complete()?;
        check(&mut client, ids[i], 0, 4096)?;
    }
    assert_eq!(s.stats.dropped_output, 1);
    drained(&s);
    Ok(())
}

// These tests send key i % 5 as request base+i. Recover i from the reply
// itself so neither the byte check nor the duplicate check assumes order.
fn read_member(client: &mut TcpStream, base: u64, bytes: u32) -> Result<usize> {
    let mut header = [0; HEADER];
    client.read_exact(&mut header)?;
    let id = u64::from_be_bytes(header[..8].try_into()?);
    let i = id
        .checked_sub(base)
        .context("reply from an earlier group")?;
    let key = i % 5;
    if key == 4 {
        assert_eq!(header, wire::header(id, Status::Miss, 0));
    } else {
        assert_eq!(header, wire::header(id, Status::Hit, bytes));
        let mut body = vec![0; bytes as usize];
        client.read_exact(&mut body)?;
        let mut expected = vec![0; bytes as usize];
        fixture::pattern(key, &mut expected);
        assert!(body == expected);
    }
    Ok(i as usize)
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn group_members_can_need_several_chunks_and_finish_in_any_order() -> Result<()> {
    for mode in MODES {
        let (_root, s) = grouped(151_003, mode, "--clients 1 --depth 2 --server-batch-size 3")?;
        let mut client = connect(&s)?;
        let handle = thread::spawn(move || s.run());
        for base in (0..64).step_by(8) {
            let requests = (1..=8)
                .flat_map(|i| query(i + base, BUDGET, i % 5))
                .collect::<Vec<_>>();
            client.write_all(&requests)?;
            let mut seen = [false; 8];
            for _ in 0..8 {
                let i = read_member(&mut client, base, 151_003)?;
                assert!((1..=8).contains(&i) && !std::mem::replace(&mut seen[i - 1], true));
            }
        }
        drop(client);
        let stats = handle.join().unwrap()?;
        assert_eq!(
            (stats.completed, stats.hit_completions, stats.io_errors),
            (64, 56, 0)
        );
        assert!(stats.max_reads <= 2);
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn every_group_width_preserves_get_limits_across_reuse() -> Result<()> {
    let (_root, mut s) = grouped(
        64,
        ServerBatch::Full,
        "--clients 2 --max-outstanding 18 --queue 18 --depth 5",
    )?;
    let mut clients = [connect(&s)?, connect(&s)?];
    s.accept()?;
    for width in 1..=16 {
        // Keep both streams open. Reuse the same pool with different
        // splits between groups and the in-flight read limit each round.
        s.cfg.server_batch_size = width as u8;
        let base = width as u64 * 100;
        for (conn, range) in [(0, 0..13), (1, 13..21)] {
            let data: Vec<_> = range.flat_map(|i| query(base + i, BUDGET, i % 5)).collect();
            inject(&mut s, conn, &data)?;
        }
        assert_eq!(
            s.groups.len(),
            13usize.div_ceil(width) + 5usize.div_ceil(width)
        );
        assert_eq!((s.queued(), s.get_count()), (18, 18));
        assert_eq!(s.stats.dropped_full, 3 * width as u64);
        while s.queued() > 0 {
            let before = s.queued();
            s.dispatch()?;
            assert!(s.queued() < before && s.reads <= 5);
            reap_reads(&mut s)?;
            for conn in 0..2 {
                s.write_ready(conn)?;
            }
            s.complete()?;
        }
        drained(&s);
        let mut seen = [false; 18];
        for (client, range) in clients.iter_mut().zip([0..13, 13..18]) {
            for _ in range.clone() {
                let i = read_member(client, base, 64)?;
                assert!(range.contains(&i) && !std::mem::replace(&mut seen[i], true));
            }
        }
        assert!(seen.into_iter().all(|v| v));
    }
    assert_eq!((s.stats.completed, s.stats.file_reads), (16 * 18, 16 * 15));
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn forecast_refuses_at_the_boundary_before_any_fifo_or_read_work() -> Result<()> {
    let (_root, mut s) = buffered(
        4096,
        ServerBatch::Off,
        "hybrid",
        "--target-us 700 --predict-budget --residence-audit",
    )?;
    let mut client = connect(&s)?;
    s.accept()?;
    let mut room = s.room(0);
    assert_eq!(room.expected_us, 0);
    room.expected_us = 80;
    for budget in [1, 80] {
        let req = Request {
            id: budget,
            key: Some(1),
            budget,
        };
        assert!(s.screen(0, req, &mut None, room)?.is_none());
        assert_eq!(
            (s.get_count(), s.queued(), s.reads, s.clock_reads.get()),
            (0, 0, 0, 0)
        );
        s.write_ready(0)?;
        s.complete()?;
        let mut header = [0; HEADER];
        client.read_exact(&mut header)?;
        assert_eq!(header, wire::header(budget, Status::Rejected, 0));
    }
    let req = Request {
        id: 81,
        key: Some(1),
        budget: 81,
    };
    let w = s.screen(0, req, &mut None, room)?.unwrap();
    s.queue.push_back(w);
    s.record_admission(0);
    s.publish();
    thread::sleep(Duration::from_millis(1));
    s.dispatch()?;
    reap_reads(&mut s)?;
    s.write_ready(0)?;
    s.complete()?;
    check(&mut client, 81, 1, 4096)?;
    assert_eq!(
        (s.stats.infeasible, s.stats.admitted, s.stats.file_reads),
        (2, 1, 1)
    );
    assert_eq!((s.clock_reads.get(), s.stats.audit_exits), (2, 1));
    assert!(s.stats.audit_us > 81);
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn real_retirement_forecasts_the_next_get_and_idle_clears_it() -> Result<()> {
    let (_root, mut s) = buffered(
        4096,
        ServerBatch::Off,
        "hybrid",
        "--target-us 700 --predict-budget",
    )?;
    let mut client = connect(&s)?;
    s.accept()?;
    // No history yet. Make the initial admission visibly late.
    inject(&mut s, 0, &query(1, 1, 1))?;
    thread::sleep(Duration::from_millis(1));
    s.dispatch()?;
    reap_reads(&mut s)?;
    s.write_ready(0)?;
    s.complete()?;
    check(&mut client, 1, 1, 4096)?;
    let start = Instant::now();
    while s.room(0).expected_us == 0 {
        ensure!(start.elapsed() < Duration::from_secs(2), "missing forecast");
        thread::sleep(Duration::from_millis(1));
    }
    // Same budget, this time rejected before consuming a FIFO entry.
    inject(&mut s, 0, &query(2, 1, 1))?;
    assert_eq!(
        (s.queued(), s.stats.file_reads, s.stats.infeasible),
        (0, 1, 1)
    );
    s.write_ready(0)?;
    s.complete()?;
    let mut header = [0; HEADER];
    client.read_exact(&mut header)?;
    assert_eq!(header, wire::header(2, Status::Rejected, 0));
    assert_eq!(s.clock_reads.get(), 2);

    while s.room(0).expected_us != 0 {
        ensure!(start.elapsed() < Duration::from_secs(2), "stale forecast");
        thread::sleep(Duration::from_millis(1));
    }
    inject(&mut s, 0, &query(3, 1, 1))?;
    assert_eq!((s.queued(), s.stats.probe_starts), (1, 2));
    s.dispatch()?;
    reap_reads(&mut s)?;
    s.write_ready(0)?;
    s.complete()?;
    check(&mut client, 3, 1, 4096)?;
    assert_eq!((s.stats.probe_exits, s.clock_reads.get()), (2, 4));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn retirement_clock_tracks_admitted_work_through_rejections_and_cancel() -> Result<()> {
    for stage in [ServerBatch::Off, ServerBatch::Queue, ServerBatch::Full] {
        let (_root, mut s) = buffered(
            4096,
            stage,
            "retire",
            "--target-us 700 --depth 2 --predict-budget --idle-reset-us 100000 --initial-limit 5 --max-outstanding 8",
        )?;
        let mut client = connect(&s)?;
        s.accept()?;
        assert!(s.controller.is_none());
        inject(&mut s, 0, &query(1, 0, 1))?;
        assert_eq!(s.clock_reads.get(), 0);
        inject(&mut s, 0, &query(2, 1, 1))?;
        s.dispatch()?;
        assert_eq!((s.queued(), s.get_count(), s.clock_reads.get()), (0, 1, 1));
        thread::sleep(Duration::from_millis(1));
        reap_reads(&mut s)?;
        s.write_ready(0)?;
        s.complete()?;
        check(&mut client, 2, 1, 4096)?;
        assert_eq!((s.clock_reads.get(), s.stats.drains), (2, 1));
        inject(&mut s, 0, &query(3, 1, 1))?;
        assert_eq!((s.stats.infeasible, s.queued(), s.rejections), (1, 0, 1));
        s.write_ready(0)?;
        s.complete()?;
        let mut header = [0; HEADER];
        client.read_exact(&mut header)?;
        assert_eq!(header, wire::header(3, Status::Rejected, 0));
        assert_eq!(s.stats.drains, 1);
        let frames = (4..=9)
            .flat_map(|id| query(id, BUDGET, 1))
            .collect::<Vec<_>>();
        inject(&mut s, 0, &frames)?;
        assert_eq!(
            (s.queued(), s.stats.dropped_full, s.clock_reads.get()),
            (5, 1, 4)
        );
        s.dispatch()?;
        assert_eq!((s.reads, s.queued()), (2, 3));
        s.disconnect(0)?;
        assert_eq!(s.stats.drains, 1);
        reap_reads(&mut s)?;
        let r = s.retirement.as_ref().unwrap();
        assert!(r.idle());
        assert_eq!((r.report().windows, s.stats.drains), (2, 2));
        assert_eq!((s.stats.admitted, s.clock_reads.get()), (6, 5));
        drained(&s);
    }
    Ok(())
}

#[test]
fn only_retirement_prediction_accepts_a_custom_idle_reset() {
    for clock in ["admission", "hybrid"] {
        let result = buffered(
            4096,
            ServerBatch::Off,
            clock,
            "--target-us 44 --predict-budget --idle-reset-us 100000",
        );
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .contains("--idle-reset-us")
        );
    }
}

#[test]
fn midpoint_needs_retirement_depth_observations() {
    let result = buffered(
        4096,
        ServerBatch::Off,
        "hybrid",
        "--target-us 700 --retire-midpoint",
    );
    assert!(
        result
            .err()
            .unwrap()
            .to_string()
            .contains("--retire-midpoint")
    );
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn a_slow_drain_cannot_close_admission_across_an_idle_target() -> Result<()> {
    let (_root, mut s) = buffered(
        4096,
        ServerBatch::Off,
        "retire",
        "--target-us 44 --predict-budget",
    )?;
    let mut client = connect(&s)?;
    s.accept()?;
    for id in 1..=2 {
        inject(&mut s, 0, &query(id, 125, 1))?;
        assert_eq!((s.queued(), s.stats.infeasible), (1, 0));
        s.dispatch()?;
        if id == 1 {
            thread::sleep(Duration::from_millis(1));
        }
        reap_reads(&mut s)?;
        s.write_ready(0)?;
        s.complete()?;
        check(&mut client, id, 1, 4096)?;
        if id == 1 {
            assert!(s.retirement.as_ref().unwrap().report().last_mean_us >= Some(125));
            thread::sleep(Duration::from_millis(1));
        }
    }
    assert_eq!((s.clock_reads.get(), s.stats.drains), (4, 2));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn retirement_sample_audit_reuses_boundaries_and_keeps_policy_untimed() -> Result<()> {
    let (_root, mut s) = buffered(
        4096,
        ServerBatch::Full,
        "retire",
        "--target-us 700 --sample-audit --retire-midpoint --depth 4",
    )?;
    let mut client = connect(&s)?;
    s.accept()?;
    for block in 0..128 {
        let base = 4 * block;
        let frames = (0..4)
            .flat_map(|i| query(base + i, 1, i))
            .collect::<Vec<_>>();
        inject(&mut s, 0, &frames)?;
        s.dispatch()?;
        reap_reads(&mut s)?;
        s.write_ready(0)?;
        s.complete()?;
        let mut replies = (0..4)
            .map(|_| read_member(&mut client, base, 4096))
            .collect::<Result<Vec<_>>>()?;
        replies.sort_unstable();
        assert_eq!(replies, [0, 1, 2, 3]);
    }
    let r = s.retirement.as_ref().unwrap();
    assert_eq!((s.stats.probe_starts, s.stats.probe_exits), (2, 2));
    assert_eq!(
        (s.stats.audit_exits, r.totals.drains, s.stats.file_reads),
        (0, 128, 512)
    );
    assert_eq!(
        s.clock_reads.get(),
        2 * 128 + 2 * 2 - r.totals.shared_probe_reads
    );
    assert!(r.totals.shared_probe_reads > 0 && s.stats.probe_us > 0);
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn hybrid_probes_survive_splits_and_cancellation() -> Result<()> {
    for stage in [ServerBatch::Off, ServerBatch::Queue, ServerBatch::Full] {
        let (_root, mut s) = buffered(
            4096,
            stage,
            "hybrid",
            "--target-us 700 --depth 2 --residence-audit",
        )?;
        let mut client = connect(&s)?;
        s.accept()?;
        inject(&mut s, 0, &query(1, 1, 1))?;
        s.dispatch()?;
        reap_reads(&mut s)?;
        s.write_ready(0)?;
        s.complete()?;
        check(&mut client, 1, 1, 4096)?;
        let ctrl = s.controller.as_ref().unwrap();
        let start = Instant::now();
        while ctrl.report().windows == 0 && start.elapsed() < Duration::from_secs(2) {
            thread::sleep(Duration::from_millis(1));
        }
        let frames = (2..=6).flat_map(|id| query(id, 1, 1)).collect::<Vec<_>>();
        inject(&mut s, 0, &frames)?;
        s.dispatch()?;
        assert_eq!((s.queued(), s.reads), (3, 2));
        s.disconnect(0)?;
        reap_reads(&mut s)?;
        assert_eq!((s.stats.probe_starts, s.stats.probe_exits), (6, 6));
        assert_eq!((s.stats.audit_exits, s.clock_reads.get()), (6, 12));
        assert_eq!(s.stats.drains, 2);
        drained(&s);
    }
    Ok(())
}
