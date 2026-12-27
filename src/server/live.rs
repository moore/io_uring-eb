//! Run with cargo test -- --ignored. Keep the fixture on a real filesystem.
use super::*;
use crate::{fixture, wire::query};
use std::{thread, time::Duration};

fn server(bytes: u32, clients: usize) -> Result<(tempfile::TempDir, Server)> {
    configured(bytes, clients, Options::default())
}

fn configured(
    bytes: u32,
    clients: usize,
    transfer: Options,
) -> Result<(tempfile::TempDir, Server)> {
    let root = tempfile::tempdir_in("target")?;
    let dir = root.path().join("db");
    fixture::build(&dir, 4, bytes)?;
    let s = Server::new(Config {
        dir,
        preset: None,
        addr: "127.0.0.1:0".parse()?,
        clients,
        linked: false,
        transfer,
        writes: Writes::Single,
        no_pipe_probe: false,
        profile: false,
        clock: Clock::Precise,
        residence_audit: false,
        sample_audit: false,
        server_batch: ServerBatch::Off,
        server_batch_size: 16,
        batch_audit: false,
        queue: 8,
        pipes: 8,
        depth: 4,
        per_connection: 4,
        admission: admission::AdmissionOptions::default(),
        outbound: 64 << 20,
        wait_us: 5,
        service_us: 30,
        trace_ms: 0,
    })?;
    Ok((root, s))
}

fn options(args: &str) -> Options {
    use clap::Parser;
    let cli = crate::Cli::parse_from(
        ["test", "serve", "fixture"]
            .into_iter()
            .chain(args.split_whitespace()),
    );
    let crate::Command::Serve(cfg) = cli.command else {
        unreachable!()
    };
    cfg.transfer
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn ready_writes_remain_ordered_after_short_writev() -> Result<()> {
    let opts = options("--transfer buffer --read-mode direct --write-mode direct");
    let width = HEADER + 512;
    for prefix in [0, 3, width, width + 5, width + HEADER + 41, 2 * width] {
        let (_root, mut s) = configured(512, 1, opts)?;
        s.cfg.writes = Writes::Batch;
        let mut client = connect(&s)?;
        s.accept()?;
        for key in 0..4 {
            s.admit(
                0,
                Request {
                    id: key,
                    key: Some(key),
                    budget: 2_000_000,
                },
            )?;
        }
        s.dispatch()?;
        s.complete()?;
        if prefix > 0 {
            let ids: Vec<_> = s.conns[0].ready.iter().copied().collect();
            s.conns[0].writer = s.conns[0].ready.pop_front();
            let frames: Vec<_> = ids
                .iter()
                .flat_map(|&slot| s.ring.frame(slot, width).iter().copied())
                .collect();
            s.conns[0].stream.write_all(&frames[..prefix])?;
            s.record_batch(0, &ids, prefix);
            s.complete()?;
        }
        s.write_ready(0)?;
        let handle = thread::spawn(move || s.run());
        for key in 0..4 {
            check(&mut client, key, key, 512)?;
        }
        drop(client);
        let stats = handle.join().unwrap()?;
        assert_eq!((stats.completed, stats.io_errors), (4, 0));
        if prefix == 0 {
            assert_eq!((stats.grouped_calls, stats.grouped_frames), (1, 4));
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn groups_stop_at_expiry_and_serve_later_ready_frames() -> Result<()> {
    let opts = options("--transfer buffer --read-mode direct --write-mode direct");
    for strategy in [Writes::Batch, Writes::Drain] {
        let (_root, mut s) = configured(4096, 1, opts)?;
        s.cfg.writes = strategy;
        s.cfg.no_pipe_probe = true;
        let mut client = connect(&s)?;
        s.accept()?;
        for key in 0..4 {
            s.admit(
                0,
                Request {
                    id: key,
                    key: Some(key),
                    budget: 2_000_000,
                },
            )?;
        }
        s.dispatch()?;
        s.complete()?;
        s.jobs[s.conns[0].ready[1]].end = Deadline(0);
        s.write_ready(0)?;
        let handle = thread::spawn(move || s.run());
        for key in [0, 2, 3] {
            check(&mut client, key, key, 4096)?;
        }
        drop(client);
        let stats = handle.join().unwrap()?;
        assert_eq!(
            (stats.completed, stats.dropped_output, stats.io_errors),
            (3, 1, 0)
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn policy_clock_drops_accounting_but_checks_expiry_before_output() -> Result<()> {
    let opts = options("--transfer buffer --read-mode direct --write-mode direct");
    for (clock, reads) in [(Clock::Precise, 6), (Clock::Policy, 4)] {
        let (_root, mut s) = configured(4096, 1, opts)?;
        s.cfg.clock = clock;
        let mut client = connect(&s)?;
        s.accept()?;
        for key in [0, 1] {
            s.admit(
                0,
                Request {
                    id: key,
                    key: Some(key),
                    budget: 2_000_000,
                },
            )?;
            s.dispatch()?;
            s.complete()?;
            if key == 1 {
                s.jobs[s.conns[0].ready[0]].end = Deadline(0);
            }
            s.write_ready(0)?;
            s.complete()?;
            if key == 0 {
                assert_eq!(s.clock_reads.get(), reads);
                check(&mut client, key, key, 4096)?;
            }
        }
        assert_eq!((s.stats.completed, s.stats.dropped_output), (1, 1));
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn transfer_controls_preserve_frames_and_drain_every_slot() -> Result<()> {
    for flags in [
        "--read-mode direct",
        "--write-mode direct",
        "--read-mode direct --write-mode direct",
        "--transfer buffer",
        "--transfer buffer --read-mode direct",
        "--transfer buffer --write-mode direct",
        "--transfer buffer --read-mode direct --write-mode direct",
        "--transfer buffer --read-mode worker",
        "--transfer buffer --write-mode worker",
        "--transfer buffer --read-mode worker --write-mode worker",
        "--transfer split",
        "--transfer split --read-mode direct --write-mode direct",
        "--transfer writev --read-mode direct --write-mode direct",
        "--transfer memory --read-mode direct --write-mode direct",
    ] {
        for bytes in [0, 4096, 151_003] {
            let (_root, s) = configured(bytes, 1, options(flags))?;
            let mut client = connect(&s)?;
            let handle = thread::spawn(move || s.run());
            for batch in 0..4 {
                let mut pending = std::collections::HashMap::new();
                let mut buf = Vec::new();
                for key in [3, 1, 4, 0] {
                    let id = batch * 5 + key + 1;
                    pending.insert(id, key);
                    buf.extend(query(id, 2_000_000, key));
                }
                client.write_all(&buf)?;
                while !pending.is_empty() {
                    let mut header = [0; HEADER];
                    client.read_exact(&mut header)?;
                    let id = u64::from_be_bytes(header[..8].try_into()?);
                    let key = pending.remove(&id).expect("unknown or duplicate ID");
                    let (status, len) = if key == 4 {
                        (Status::Miss, 0)
                    } else {
                        (Status::Hit, bytes)
                    };
                    assert_eq!(header, wire::header(id, status, len), "{flags}");
                    let mut body = vec![0; len as usize];
                    client.read_exact(&mut body)?;
                    let mut expected = vec![0; body.len()];
                    fixture::pattern(key, &mut expected);
                    assert!(body == expected, "{flags} sent the wrong bytes");
                }
            }
            drop(client);
            let stats = handle.join().unwrap()?;
            assert_eq!(
                (stats.completed, stats.hit_completions, stats.io_errors),
                (16, 12, 0)
            );
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn buffered_disconnect_while_writing_keeps_the_other_stream_usable() -> Result<()> {
    for flags in [
        "--transfer buffer",
        "--transfer buffer --write-mode worker",
        "--transfer writev --read-mode direct --write-mode direct",
    ] {
        let (_root, s) = configured(2 << 20, 2, options(flags))?;
        let mut slow = connect(&s)?;
        let mut fast = connect(&s)?;
        let handle = thread::spawn(move || s.run());
        for id in 1..=4 {
            slow.write_all(&query(id, 2_000_000, 2))?;
        }
        slow.read_exact(&mut [0])?;
        drop(slow);
        fast.write_all(&query(10, 2_000_000, 1))?;
        check(&mut fast, 10, 1, 2 << 20)?;
        drop(fast);
        assert!(handle.join().unwrap()?.completed >= 1);
    }
    Ok(())
}

fn connect(s: &Server) -> Result<TcpStream> {
    let client = TcpStream::connect(s.listener.local_addr()?)?;
    client.set_read_timeout(Some(Duration::from_secs(3)))?;
    client.set_nodelay(true)?;
    Ok(client)
}

fn check(client: &mut TcpStream, id: u64, key: u64, bytes: u32) -> Result<()> {
    let mut got = [0; HEADER];
    client.read_exact(&mut got)?;
    let status = if key >= 4 { Status::Miss } else { Status::Hit };
    assert_eq!(got, wire::header(id, status, bytes));
    let mut body = vec![0; bytes as usize];
    client.read_exact(&mut body)?;
    let mut expected = vec![0; bytes as usize];
    fixture::pattern(key, &mut expected);
    assert_eq!(body.len(), expected.len());
    assert!(body == expected, "wrong bytes for key {key}");
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn linked_hit_miss_empty_and_multi_chunk() -> Result<()> {
    for bytes in [4093, 0, 149_999] {
        let (_root, mut s) = server(bytes, 1)?;
        s.cfg.linked = true;
        let pipe_size = s.free[0].capacity;
        let mut client = connect(&s)?;
        let handle = thread::spawn(move || s.run());
        for id in 1..=6 {
            let key = if id == 3 { 99 } else { id % 4 };
            client.write_all(&query(id, 2_000_000, key))?;
            check(&mut client, id, key, if key == 99 { 0 } else { bytes })?;
        }
        drop(client);
        let stats = handle.join().unwrap()?;
        assert_eq!(stats.io_errors, 0);
        if bytes > 0 && bytes <= pipe_size {
            assert_eq!(stats.full_chains, 5)
        }
        if bytes > pipe_size {
            assert!(stats.file_reads > 5)
        }
        if bytes == 0 {
            assert_eq!(stats.file_reads, 0)
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn first_splice_gated_until_second_frame_arrives() -> Result<()> {
    let (_root, mut s) = server(4096, 1)?;
    let (gate, mut unlock) = io::pipe()?;
    // An unsignalled POLL_ADD is linked before the first file splice.
    s.ring.gate = Some((4096, gate));
    let mut client = connect(&s)?;
    let handle = thread::spawn(move || s.run());
    client.write_all(&[query(1, 2_000_000, 1), query(2, 2_000_000, 2)].concat())?;
    check(&mut client, 2, 2, 4096)?;
    unlock.write_all(&[1])?;
    check(&mut client, 1, 1, 4096)?;
    drop(client);
    let stats = handle.join().unwrap()?;
    assert_eq!(stats.max_reads, 2);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn late_fill_is_discarded_and_reused_slot_is_clean() -> Result<()> {
    let (_root, mut s) = server(4096, 1)?;
    let (gate, mut unlock) = io::pipe()?;
    s.ring.gate = Some((4096, gate));
    let mut client = connect(&s)?;
    let handle = thread::spawn(move || s.run());
    client.write_all(&[query(1, 50_000, 1), query(2, 2_000_000, 2)].concat())?;
    check(&mut client, 2, 2, 4096)?;
    thread::sleep(Duration::from_millis(70));
    unlock.write_all(&[1])?;
    for id in 3..25 {
        client.write_all(&query(id, 2_000_000, 3))?;
        check(&mut client, id, 3, 4096)?;
    }
    drop(client);
    let stats = handle.join().unwrap()?;
    assert_eq!(stats.dropped_output, 1);
    assert_eq!(stats.discarded_pipes, 1);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn stalled_reader_cannot_own_all_pipes_and_disconnect_drains() -> Result<()> {
    let bytes = 2 << 20;
    let (_root, s) = server(bytes, 2)?;
    let mut slow = connect(&s)?;
    let mut other = connect(&s)?;
    let handle = thread::spawn(move || s.run());
    for id in 0..16 {
        slow.write_all(&query(id, 2_000_000, id % 4))?;
    }
    let mut first_byte = [0; 1];
    slow.read_exact(&mut first_byte)?;
    other.write_all(&query(22, 2_000_000, 3))?;
    check(&mut other, 22, 3, bytes)?;
    drop(slow);
    other.write_all(&query(23, 2_000_000, 2))?;
    check(&mut other, 23, 2, bytes)?;
    drop(other);
    let stats = handle.join().unwrap()?;
    assert!(stats.max_pipes <= 5 && stats.max_reads <= 4);
    assert!(stats.dropped_full > 0);
    assert!(stats.max_outbound <= 64 << 20);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn explicit_rejection_and_zero_budget_issue_no_reads() -> Result<()> {
    let (_root, mut s) = server(99, 1)?;
    s.cfg.service_us = 500_000;
    let mut client = connect(&s)?;
    let handle = thread::spawn(move || s.run());
    client.write_all(&[query(1, 0, 1), query(2, 200_000, 2)].concat())?;
    let mut got = [0; HEADER];
    client.read_exact(&mut got)?;
    assert_eq!(got, wire::header(2, Status::Rejected, 0));
    drop(client);
    let stats = handle.join().unwrap()?;
    assert_eq!(stats.file_reads, 0);
    assert_eq!(stats.expired_on_arrival, 1);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn unaligned_range_breaks_first_link_and_resumes_at_exact_offset() -> Result<()> {
    let (_root, mut s) = server(1 << 20, 1)?;
    s.cfg.linked = true;
    let len = s.free[0].capacity;
    // A one-byte offset means the range needs one more page than the pipe
    // has slots. The kernel returns a short fill and cancels both successors.
    s.snapshot.index.insert(1, Record { offset: 1, len });
    let mut expected = vec![0; len as usize];
    std::os::unix::fs::FileExt::read_exact_at(&s.snapshot.data, &mut expected, 1)?;
    let mut client = connect(&s)?;
    let handle = thread::spawn(move || s.run());
    client.write_all(&query(1, 2_000_000, 1))?;
    let mut header = [0; HEADER];
    client.read_exact(&mut header)?;
    assert_eq!(header, wire::header(1, Status::Hit, len));
    let mut body = vec![0; len as usize];
    client.read_exact(&mut body)?;
    assert!(body == expected);
    drop(client);
    let stats = handle.join().unwrap()?;
    assert_eq!(stats.full_chains, 1);
    assert!(stats.file_reads >= 2);
    assert_eq!(stats.io_errors, 0);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn expired_partial_header_must_finish_before_next_frame() -> Result<()> {
    let (_root, mut s) = server(513, 1)?;
    let mut client = connect(&s)?;
    s.accept()?;
    client.write_all(&query(1, 2_000_000, 2))?;
    s.receive(0)?;
    s.dispatch()?;
    s.ring.flush()?;
    wait(&mut [interest(s.ring.fd(), libc::POLLIN)], 1000)?;
    s.complete()?;
    let slot = s.conns[0].ready.pop_front().expect("fill completed");
    s.conns[0].writer = Some(slot);
    // Inject a five-byte header prefix and expiry at the output boundary.
    s.conns[0]
        .stream
        .write_all(&wire::header(1, Status::Hit, 513)[..5])?;
    s.jobs[slot].progress.header = 5;
    s.jobs[slot].end = Deadline(0);
    client.write_all(&query(2, 2_000_000, 3))?;
    let handle = thread::spawn(move || s.run());
    check(&mut client, 1, 2, 513)?;
    check(&mut client, 2, 3, 513)?;
    drop(client);
    let stats = handle.join().unwrap()?;
    assert_eq!(stats.completed_late, 1);
    assert_eq!(stats.completed, 2);
    Ok(())
}

fn request(id: u64) -> Request {
    Request {
        id,
        budget: 2_000_000,
        key: Some(0),
    }
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn admission_limit_sheds_before_timing_and_counts_active_jobs() -> Result<()> {
    let (_root, mut s) = server(4096, 2)?;
    s.cfg.admission.max_outstanding = Some(1);
    s.cfg.admission.target_us = Some(500);
    let _a = connect(&s)?;
    let _b = connect(&s)?;
    s.accept()?;
    s.admit(0, request(1))?;
    s.admit(1, request(2))?;
    assert_eq!(
        (s.queue.len(), s.stats.limited, s.clock_reads.get()),
        (1, 1, 1)
    );
    s.dispatch()?;
    let clocks = s.clock_reads.get();
    s.admit(1, request(3))?;
    assert_eq!(s.clock_reads.get(), clocks);
    assert_eq!(
        (s.stats.untimed_drops, s.stats.file_reads, s.get_count()),
        (2, 1, 1)
    );
    s.admit(
        1,
        Request {
            budget: 0,
            ..request(4)
        },
    )?;
    assert_eq!(s.stats.expired_on_arrival, 1);
    s.admit(
        1,
        Request {
            budget: u64::MAX,
            ..request(5)
        },
    )?;
    assert!(s.conns[1].closed);
    s.disconnect(0)?;
    s.ring.flush()?;
    let start = Instant::now();
    while s.get_count() > 0 && start.elapsed() < Duration::from_secs(2) {
        s.complete()?;
    }
    assert_eq!(s.get_count(), 0);
    assert_eq!(s.free.len(), s.cfg.pipes);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn overload_reply_is_bounded_and_never_triggers_a_read() -> Result<()> {
    let opts = options("--transfer buffer --read-mode direct --write-mode direct");
    let (_root, mut s) = configured(4096, 2, opts)?;
    s.cfg.admission.max_outstanding = Some(1);
    s.cfg.admission.reject_overload = true;
    let _a = connect(&s)?;
    let mut b = connect(&s)?;
    s.accept()?;
    s.admit(0, request(1))?;
    s.admit(1, request(2))?;
    s.admit(1, request(3))?;
    assert_eq!(
        (s.get_count(), s.rejections, s.stats.dropped_full),
        (1, 1, 1)
    );
    assert_eq!(s.stats.overload_replies, 1);
    s.write_ready(1)?;
    s.complete()?;
    let mut header = [0; HEADER];
    b.read_exact(&mut header)?;
    assert_eq!(header, wire::header(2, Status::Rejected, 0));
    assert_eq!(
        (s.stats.rejected, s.stats.file_reads, s.rejections),
        (1, 0, 0)
    );
    s.disconnect(0)?;
    s.admit(1, request(4))?;
    assert_eq!(s.queue[0].req.id, 4);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn stale_background_arrival_cannot_extend_the_budget() -> Result<()> {
    let (_root, mut s) = server(4096, 1)?;
    s.cfg.admission.target_us = Some(500);
    s.cfg.clock = Clock::Sampled;
    let _client = connect(&s)?;
    s.accept()?;
    s.controller.as_mut().unwrap().stop();
    let tick = s.controller.as_ref().unwrap().last_tick_us();
    thread::sleep(Duration::from_millis(4));
    s.admit(
        0,
        Request {
            budget: 1_000,
            ..request(1)
        },
    )?;
    assert_eq!(s.queue[0].end.0, tick + 1_000);
    assert_eq!(s.clock_reads.get(), 0);
    s.dispatch()?;
    assert_eq!((s.stats.dropped_dispatch, s.stats.file_reads), (1, 0));
    assert_eq!(s.get_count(), 0);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn receive_shares_time_only_within_one_read() -> Result<()> {
    let (_root, mut s) = server(4096, 1)?;
    s.cfg.clock = Clock::Receive;
    let _client = connect(&s)?;
    s.accept()?;
    let mut arrival = None;
    s.admit_frame(0, request(1), &mut arrival)?;
    s.admit_frame(0, request(2), &mut arrival)?;
    s.admit_frame(0, request(3), &mut None)?;
    assert_eq!(s.queue[0].arrived, s.queue[1].arrived);
    assert_eq!(s.clock_reads.get(), 2);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn adaptive_contraction_leaves_capacity_for_a_different_stream() -> Result<()> {
    let (_root, mut s) = server(4096, 2)?;
    s.cfg.admission.target_us = Some(500);
    s.cfg.admission.control_us = Some(800);
    s.cfg.admission.max_outstanding = Some(4);
    let (gate, mut unlock) = io::pipe()?;
    s.ring.gate = Some((4096, gate));
    let mut slow = connect(&s)?;
    let mut healthy = connect(&s)?;
    healthy.set_read_timeout(Some(Duration::from_millis(250)))?;
    let handle = thread::spawn(move || s.run());
    slow.write_all(&[query(1, 2_000_000, 1), query(2, 2_000_000, 2)].concat())?;
    check(&mut slow, 2, 2, 4096)?;
    // Only the gated GET remains. Give the controller several stall windows.
    thread::sleep(Duration::from_millis(60));
    healthy.write_all(&query(3, 2_000_000, 3))?;
    let passed = check(&mut healthy, 3, 3, 4096);
    unlock.write_all(&[1])?;
    check(&mut slow, 1, 1, 4096)?;
    drop(slow);
    drop(healthy);
    let stats = handle.join().unwrap()?;
    passed?;
    assert_eq!(stats.completed, 3);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn fair_share_reserves_room_and_redistributes_idle_capacity() -> Result<()> {
    let (_root, mut s) = server(4096, 2)?;
    s.cfg.admission.max_outstanding = Some(4);
    s.cfg.admission.fair_share = true;
    let _a = connect(&s)?;
    let _b = connect(&s)?;
    s.accept()?;
    s.contenders = 2;
    for id in 1..=4 {
        s.admit(0, request(id))?;
    }
    assert_eq!((s.get_count(), s.stats.untimed_drops), (2, 2));
    s.admit(1, request(5))?;
    assert_eq!(s.get_count(), 3);
    s.disconnect(1)?;
    s.contenders = 1;
    s.admit(0, request(6))?;
    s.admit(0, request(7))?;
    assert_eq!(s.get_count(), 4);
    Ok(())
}

mod batching;

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn admission_only_also_handles_linked_and_multichunk_splices() -> Result<()> {
    for bytes in [4093, 149_999] {
        let (_root, mut s) = server(bytes, 1)?;
        s.cfg.clock = Clock::Admission;
        s.cfg.admission.target_us = Some(700);
        s.cfg.linked = true;
        let mut client = connect(&s)?;
        let handle = thread::spawn(move || s.run());
        client.write_all(&query(1, 1, 2))?;
        check(&mut client, 1, 2, bytes)?;
        client.write_all(&query(2, 1, 90))?;
        check(&mut client, 2, 90, 0)?;
        drop(client);
        let stats = handle.join().unwrap()?;
        assert_eq!((stats.completed, stats.hit_completions), (2, 1));
        assert_eq!((stats.infeasible, stats.dropped_output), (0, 0));
    }
    Ok(())
}
