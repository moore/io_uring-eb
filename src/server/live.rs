//! Real loopback and io_uring checks. Run with cargo test -- --include-ignored.
use super::*;
use crate::{Cli, Command, fixture};
use clap::Parser;
use rustix::event::Timespec;
use std::{os::fd::AsFd, time::Duration};

fn readable(socket: impl AsFd) -> Result<()> {
    let reactor = Reactor::new()?;
    reactor.add(socket, 0)?;
    let mut events = Vec::with_capacity(1);
    reactor.wait(
        &mut events,
        Some(&Timespec {
            tv_sec: 3,
            tv_nsec: 0,
        }),
    )?;
    ensure!(
        events.len() == 1 && { events[0].flags }.contains(Interest::IN),
        "expected a readable socket or ring"
    );
    Ok(())
}

fn config(args: &[&str]) -> Config {
    let cli = Cli::parse_from(
        ["test", "serve", "snapshot", "--addr", "127.0.0.1:0"]
            .into_iter()
            .chain(args.iter().copied()),
    );
    let Command::Serve(cfg) = cli.command else {
        unreachable!()
    };
    cfg
}

fn server(size: u32, args: &[&str]) -> Result<(tempfile::TempDir, Server)> {
    let tmp = tempfile::tempdir()?;
    let mut cfg = config(args);
    cfg.dir = tmp.path().join("data");
    fixture::build(&cfg.dir, 4, size)?;
    Ok((tmp, Server::new(cfg)?))
}

fn connect(s: &Server) -> Result<TcpStream> {
    connect_addr(s.listener.local_addr()?)
}

fn connect_addr(addr: SocketAddr) -> Result<TcpStream> {
    let stream = TcpStream::connect_timeout(&addr, Duration::from_secs(3))?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    stream.set_write_timeout(Some(Duration::from_secs(3)))?;
    stream.set_nodelay(true)?;
    Ok(stream)
}

fn req(id: u64, key: u64) -> Request {
    Request {
        id,
        budget: 1,
        key: Some(key),
    }
}

fn reap_all(s: &mut Server) -> Result<()> {
    while s.reads.pending() > 0 {
        s.reads.flush()?;
        readable(s.reads.fd())?;
        s.complete()?;
    }
    Ok(())
}

fn timing(s: &Server) -> (u64, u64, u64) {
    let a = serde_json::json!(s.admission);
    (
        a["clock_reads"].as_u64().unwrap(),
        a["drains"].as_u64().unwrap(),
        a["count_windows"].as_u64().unwrap(),
    )
}

fn drained(s: &Server) {
    assert_eq!(s.reads.pending(), 0);
    assert_eq!(s.reads.available(), s.cfg.buffers);
    assert!(s.queue.is_empty());
    assert_eq!(s.admission.outstanding(), 0);
    assert_eq!(s.stats.admitted, s.stats.completed + s.stats.canceled);
    assert_eq!(
        s.stats.rejected_full + s.stats.expired_on_arrival,
        s.stats.naks_sent + s.stats.naks_canceled
    );
    assert!(
        s.conns
            .iter()
            .all(|(_, c)| c.outstanding == 0 && c.ready.is_empty() && c.pending_naks == 0)
    );
    let (reads, drains, counts) = timing(s);
    assert_eq!(reads, 2 * drains + counts);
}

#[test]
fn one_policy_and_valid_limits() {
    use clap::CommandFactory;
    Cli::command().debug_assert();
    let cfg = config(&[]);
    assert_eq!(
        (
            cfg.admission.target_us,
            cfg.admission.max_outstanding,
            cfg.per_connection
        ),
        (700, 128, 16)
    );
    for args in [
        &["--target-us", "0"][..],
        &["--clock", "precise"],
        &["--predict-budget"],
        &["--server-batch", "full"],
        &["--residence-audit"],
    ] {
        assert!(
            Cli::try_parse_from(
                ["test", "serve", "data"]
                    .into_iter()
                    .chain(args.iter().copied())
            )
            .is_err()
        );
    }
    for args in [
        &["--depth", "0"][..],
        &["--depth", "65"],
        &["--per-connection", "33"],
        &["--initial-limit", "129"],
        &["--max-outstanding", "0"],
        &["--max-connections", "0"],
        &["--max-connections", "65537"],
    ] {
        assert!(Server::new(config(args)).is_err());
    }
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn admission_is_final_and_a_rejection_is_never_a_retirement() -> Result<()> {
    let (_tmp, mut s) = server(4096, &["--initial-limit", "1"])?;
    let mut client = connect(&s)?;
    s.accept()?;
    // A zero budget never starts the clock. Only the first positive GET fits.
    s.admit(
        0,
        Request {
            budget: 0,
            ..req(0, 1)
        },
    );
    assert_eq!(timing(&s), (0, 0, 0));
    s.admit(0, req(1, 1));
    s.admit(0, req(2, 2));
    s.admit(0, req(3, 3));
    assert_eq!(
        (
            s.stats.admitted,
            s.stats.expired_on_arrival,
            s.stats.rejected_full,
            s.conns[0].pending_naks
        ),
        (1, 1, 2, 3)
    );
    s.dispatch()?;
    assert!(s.queue.is_empty());
    assert_eq!(s.reads.pending(), 1);
    s.write_ready(0);
    let mut header = [0; HEADER];
    for id in [0, 2, 3] {
        client.read_exact(&mut header)?;
        assert_eq!(header, wire::header(id, Status::Rejected, 0));
    }
    assert_eq!(s.stats.naks_sent, 3);
    assert_eq!(timing(&s), (1, 0, 0));
    reap_all(&mut s)?;
    assert_eq!(timing(&s), (1, 0, 0));
    assert_eq!(s.admission.outstanding(), 1);
    s.write_ready(0);
    client.read_exact(&mut header)?;
    assert_eq!(header, wire::header(1, Status::Hit, 4096));
    let mut body = vec![0; 4096];
    let mut expected = vec![0; 4096];
    client.read_exact(&mut body)?;
    fixture::pattern(1, &mut expected);
    assert_eq!(body, expected);
    assert_eq!((s.stats.completed, s.stats.file_reads), (1, 1));
    assert_eq!(timing(&s), (2, 1, 0));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn busy_window_spans_many_empty_fifos_until_the_final_socket_write() -> Result<()> {
    let (_tmp, mut s) = server(0, &[])?;
    let mut held = connect(&s)?;
    let mut fast = connect(&s)?;
    s.accept()?;
    s.admit(0, req(0, 0));
    s.dispatch()?;
    // Keep a ready zero-byte hit on stream 0 while stream 1 retires 10,000 misses.
    for group in 0..1000 {
        for i in 1..=10 {
            s.admit(1, req(group * 10 + i, 100));
        }
        s.dispatch()?;
        assert!(s.queue.is_empty());
        s.write_ready(1);
        let mut replies = [0; 10 * HEADER];
        fast.read_exact(&mut replies)?;
        for (i, h) in replies.as_chunks::<HEADER>().0.iter().enumerate() {
            assert_eq!(*h, wire::header(group * 10 + 1 + i as u64, Status::Miss, 0));
        }
        if group < 999 {
            assert_eq!(timing(&s), (1, 0, 0));
        }
    }
    assert_eq!(timing(&s), (2, 0, 1));
    assert_eq!(s.admission.outstanding(), 1);
    s.write_ready(0);
    let mut header = [0; HEADER];
    held.read_exact(&mut header)?;
    assert_eq!(header, wire::header(0, Status::Hit, 0));
    assert_eq!(timing(&s), (3, 1, 1));
    assert_eq!((s.stats.completed, s.stats.file_reads), (10_001, 0));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn disconnect_releases_queued_ready_and_in_flight_gets_once() -> Result<()> {
    let (_tmp, mut s) = server(8193, &["--depth", "1"])?;
    let _first = connect(&s)?;
    let mut second = connect(&s)?;
    s.accept()?;
    s.admit(0, req(1, 100));
    s.admit(0, req(2, 0));
    s.admit(0, req(3, 1));
    s.admit(1, req(4, 2));
    s.dispatch()?;
    assert_eq!(
        (s.conns[0].ready.len(), s.reads.pending(), s.queue.len()),
        (1, 1, 2)
    );
    s.disconnect(0);
    s.disconnect(0);
    assert_eq!((s.stats.canceled, s.admission.outstanding()), (2, 2));
    assert_eq!(s.queue[0].id, 4);
    reap_all(&mut s)?;
    assert_eq!(s.stats.canceled, 3);
    // The descriptor is no longer watched, and only the last CQE can
    // release the slab slot used by the disconnected peer.
    s.write_replies()?;
    assert!(!s.conns.contains(0));
    assert_eq!(timing(&s), (1, 0, 0));
    s.dispatch()?;
    reap_all(&mut s)?;
    s.write_ready(1);
    let mut frame = vec![0; HEADER + 8193];
    second.read_exact(&mut frame)?;
    let mut expected = vec![0; 8193];
    fixture::pattern(2, &mut expected);
    assert_eq!(frame[..HEADER], wire::header(4, Status::Hit, 8193));
    assert_eq!(frame[HEADER..], expected);
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn short_vectored_write_retires_only_complete_frames() -> Result<()> {
    let (_tmp, mut s) = server(64, &[])?;
    let mut client = connect(&s)?;
    s.accept()?;
    s.admit(0, req(1, 100));
    s.admit(0, req(2, 0));
    s.dispatch()?;
    reap_all(&mut s)?;
    // Simulate crossing the first frame and stopping inside the second header.
    s.written(0, HEADER + 3);
    assert_eq!((s.stats.completed, s.conns[0].sent), (1, 3));
    assert_eq!(timing(&s), (1, 0, 0));
    assert_eq!(s.reads.available(), s.cfg.buffers - 1);
    s.write_ready(0);
    let mut bytes = [0; HEADER + 64 - 3];
    client.read_exact(&mut bytes)?;
    assert_eq!(bytes[..HEADER - 3], wire::header(2, Status::Hit, 64)[3..]);
    let mut expected = [0; 64];
    fixture::pattern(0, &mut expected);
    assert_eq!(bytes[HEADER - 3..], expected);
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn stream_handles_split_requests_repeated_keys_and_shutdown() -> Result<()> {
    let (_tmp, s) = server(4079, &["--clients", "1"])?;
    let mut peer = connect(&s)?;
    let worker = std::thread::spawn(move || s.run());
    let batch = [
        wire::query(12, 1, 1),
        wire::query(20, 1, 4),
        wire::query(44, 1, 1),
    ]
    .concat();
    // The middle write crosses both an ID and a request boundary.
    peer.write_all(&batch[..3])?;
    peer.write_all(&batch[3..batch.len() - 2])?;
    peer.write_all(&batch[batch.len() - 2..])?;
    let mut bytes = vec![0; 3 * HEADER + 2 * 4079];
    peer.read_exact(&mut bytes)?;
    let mut expected = vec![0; 4079];
    fixture::pattern(1, &mut expected);
    let mut ids = Vec::new();
    let mut remaining = &bytes[..];
    while !remaining.is_empty() {
        let r = wire::reply(remaining)?.expect("complete test reply");
        ids.push(r.id);
        if r.id == 20 {
            assert_eq!(r.status, Status::Miss);
        } else {
            assert_eq!(r.status, Status::Hit);
            assert_eq!(r.body, expected);
        }
        remaining = &remaining[HEADER + r.body.len()..];
    }
    ids.sort_unstable();
    assert_eq!(ids, [12, 20, 44]);
    // A malformed next request closes the stream without another admission.
    let mut bad = wire::query(46, 1, 0);
    bad[16..18].fill(0);
    peer.write_all(&bad)?;
    let mut tail = [0];
    assert_eq!(peer.read(&mut tail)?, 0);
    drop(peer);
    let stats = worker.join().unwrap()?;
    assert_eq!(
        (stats.completed, stats.framing_errors, stats.file_reads),
        (3, 1, 2)
    );
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn single_busy_stream_is_bounded_and_does_not_starve_its_neighbor() -> Result<()> {
    let (_tmp, mut s) = server(
        33,
        &["--buffers", "4", "--depth", "2", "--per-connection", "2"],
    )?;
    let _slow = connect(&s)?;
    let mut fast = connect(&s)?;
    s.accept()?;
    for id in 0..10 {
        s.admit(0, req(id, 1));
    }
    assert_eq!((s.stats.admitted, s.stats.rejected_full), (2, 8));
    s.dispatch()?;
    reap_all(&mut s)?;
    s.block_writer(0);
    s.write_ready(0);
    assert_eq!(s.reads.available(), 2);
    s.admit(1, req(42, 3));
    s.dispatch()?;
    reap_all(&mut s)?;
    s.write_ready(1);
    let mut bytes = [0; HEADER + 33];
    fast.read_exact(&mut bytes)?;
    assert_eq!(bytes[..HEADER], wire::header(42, Status::Hit, 33));
    assert_eq!(s.admission.outstanding(), 2);
    s.disconnect(0);
    assert_eq!((s.stats.completed, s.stats.canceled), (1, 2));
    assert_eq!(s.stats.naks_canceled, 8);
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn a_full_nak_queue_backpressures_only_its_own_stream() -> Result<()> {
    fn receive_until(s: &mut Server, ready: impl Fn(&Connection) -> bool) -> Result<()> {
        // TCP can split either of the writes below across several reads.
        while !ready(&s.conns[0]) {
            let c = &s.conns[0];
            readable(&c.stream)?;
            s.receive(0);
        }
        Ok(())
    }

    let (_tmp, mut s) = server(0, &["--per-connection", "1"])?;
    let mut slow = connect(&s)?;
    let mut fast = connect(&s)?;
    s.accept()?;
    // Hold one GET. Split the next GET at the worst possible byte boundary,
    // then send enough minimum-length frames to fill every rejection slot.
    s.admit(0, req(0, 0));
    let mut batch = Vec::new();
    for id in 1..=NAK_SLOTS as u64 + 1 {
        let mut frame = wire::query(id, 1, 0);
        frame[16..18].copy_from_slice(&1u16.to_be_bytes());
        batch.extend_from_slice(&frame[..MIN_REQUEST]);
    }
    slow.write_all(&batch[..MIN_REQUEST - 1])?;
    receive_until(&mut s, |c| c.input.len() == MIN_REQUEST - 1)?;
    slow.write_all(&batch[MIN_REQUEST - 1..])?;
    receive_until(&mut s, |c| c.pending_naks == NAK_SLOTS)?;
    s.block_writer(0);
    assert_eq!(s.conns[0].read_size(), 0);
    assert_eq!(s.conns[0].events(), Interest::OUT);
    assert_eq!(s.stats.admitted, 1);

    s.admit(1, req(123, 0));
    s.dispatch()?;
    s.write_ready(1);
    let mut header = [0; HEADER];
    fast.read_exact(&mut header)?;
    assert_eq!(header, wire::header(123, Status::Hit, 0));
    assert_eq!(timing(&s), (1, 0, 0));

    // A short write inside a NAK cannot release a slot or corrupt the
    // following reply. Completing one header permits exactly one more GET.
    s.written(0, HEADER - 1);
    assert_eq!(s.conns[0].read_size(), 0);
    assert_eq!(s.stats.naks_sent, 0);
    s.written(0, 1);
    assert_eq!(s.conns[0].read_size(), MIN_REQUEST);
    assert!(s.conns[0].events().contains(Interest::IN));
    receive_until(&mut s, |c| c.pending_naks == NAK_SLOTS)?;
    assert_eq!(s.conns[0].outstanding, 1);
    s.unblock_writer(0);
    while !s.conns[0].ready.is_empty() {
        s.write_ready(0);
        ensure!(!s.conns[0].blocked, "small response unexpectedly blocked");
    }
    for id in (2..=NAK_SLOTS as u64).chain([0, NAK_SLOTS as u64 + 1]) {
        slow.read_exact(&mut header)?;
        let status = if id == 0 {
            Status::Hit
        } else {
            Status::Rejected
        };
        assert_eq!(header, wire::header(id, status, 0));
    }
    assert_eq!(s.stats.naks_sent, NAK_SLOTS as u64 + 1);
    assert_eq!(s.stats.max_pending_naks, NAK_SLOTS);
    assert_eq!(timing(&s), (2, 1, 0));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn already_completed_hit_shares_a_write_with_a_nak_and_miss() -> Result<()> {
    let (_tmp, mut s) = server(64, &["--initial-limit", "2"])?;
    let mut peer = connect(&s)?;
    s.accept()?;
    s.admit(0, req(1, 1));
    s.admit(0, req(2, 99));
    s.admit(0, req(3, 2));
    s.dispatch()?;
    // Make the hit available deterministically. Only the test waits.
    readable(s.reads.fd())?;
    assert_eq!(s.conns[0].ready.len(), 2);
    s.write_replies()?;

    let mut body = [0; 64];
    fixture::pattern(1, &mut body);
    let mut bytes = [0; 3 * HEADER + 64];
    peer.read_exact(&mut bytes)?;
    assert_eq!(bytes[..HEADER], wire::header(3, Status::Rejected, 0));
    assert_eq!(bytes[HEADER..2 * HEADER], wire::header(2, Status::Miss, 0));
    assert_eq!(
        bytes[2 * HEADER..3 * HEADER],
        wire::header(1, Status::Hit, 64)
    );
    assert_eq!(bytes[3 * HEADER..], body);
    assert_eq!((s.stats.output_calls, s.stats.grouped_calls), (1, 1));
    assert_eq!((s.stats.completed, s.stats.naks_sent), (2, 1));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn short_read_seen_before_output_resubmits_without_another_arrival() -> Result<()> {
    let (_tmp, mut s) = server(64, &[])?;
    let _peer = connect(&s)?;
    s.accept()?;
    // Simulate a truncated snapshot. Only 63 of 64 bytes remain.
    s.index.get_mut(&3).unwrap().offset += 1;
    s.admit(0, req(1, 3));
    s.dispatch()?;
    for _ in 0..2 {
        readable(s.reads.fd())?;
        s.write_replies()?;
    }
    assert!(s.conns.is_empty());
    assert_eq!(s.stats.output_calls, 0);
    assert_eq!((s.stats.io_errors, s.stats.canceled), (1, 1));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn bounded_reactor_serves_more_than_one_event_batch_and_resumes_reads() -> Result<()> {
    let clients = (EVENT_BURST + 5).max(261);
    let (_tmp, s) = server(0, &["--clients", &clients.to_string()])?;
    let addr = s.listener.local_addr()?;
    let worker = std::thread::spawn(move || s.run());
    let mut sockets = (0..clients)
        .map(|_| connect_addr(addr))
        .collect::<Result<Vec<_>>>()?;

    // Leave all but the last stream idle. A single send spans several
    // read turns, fills the bounded rejection queue and splits a GET.
    let n = NAK_SLOTS * 5;
    let burst: Vec<u8> = (0..n).flat_map(|id| wire::query(id as u64, 0, 3)).collect();
    let last = sockets.last_mut().unwrap();
    last.write_all(&burst)?;
    let mut header = [0; HEADER];
    for id in 0..n {
        last.read_exact(&mut header)?;
        assert_eq!(header, wire::header(id as u64, Status::Rejected, 0));
    }
    for (id, peer) in sockets.iter_mut().enumerate() {
        peer.write_all(&wire::query((id + n) as u64, 1, 3))?;
    }
    for (id, peer) in sockets.iter_mut().enumerate() {
        peer.read_exact(&mut header)?;
        let reply = wire::reply(&header)?.unwrap();
        assert_eq!(reply.id, (id + n) as u64);
        assert!(matches!(reply.status, Status::Hit | Status::Rejected));
    }
    drop(sockets);
    let stats = worker.join().unwrap()?;
    assert_eq!(stats.max_connections, clients);
    assert_eq!(stats.received, (n + clients) as u64);
    assert_eq!(stats.expired_on_arrival, n as u64);
    assert_eq!(stats.completed + stats.naks_sent, stats.received);
    assert!(stats.max_pending_naks <= NAK_SLOTS);
    assert_eq!((stats.framing_errors, stats.io_errors), (0, 0));
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn listener_resumes_after_a_slot_is_reclaimed() -> Result<()> {
    let (_tmp, s) = server(64, &["--clients", "2", "--max-connections", "1"])?;
    let mut first = connect(&s)?;
    let mut next = connect(&s)?;
    let worker = std::thread::spawn(move || s.run());
    // Both streams are already in the backlog. Closing the first must
    // wake acceptance without another connect or another client write.
    next.write_all(&wire::query(22, 1, 2))?;
    first.write_all(&wire::query(11, 1, 1))?;
    let mut response = [0; HEADER + 64];
    first.read_exact(&mut response)?;
    assert_eq!(response[..HEADER], wire::header(11, Status::Hit, 64));
    drop(first);
    next.read_exact(&mut response)?;
    let mut body = [0; 64];
    fixture::pattern(2, &mut body);
    assert_eq!(response[..HEADER], wire::header(22, Status::Hit, 64));
    assert_eq!(response[HEADER..], body);
    drop(next);
    let stats = worker.join().unwrap()?;
    assert_eq!(
        (stats.max_connections, stats.file_reads, stats.completed),
        (1, 2, 2)
    );
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn blocked_value_keeps_its_offset_while_another_stream_makes_progress() -> Result<()> {
    const SIZE: usize = 256 * 1024;
    let (_tmp, mut s) = server(
        SIZE as u32,
        &[
            "--clients",
            "2",
            "--buffers",
            "4",
            "--per-connection",
            "2",
            "--depth",
            "2",
        ],
    )?;
    let sock = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None)?;
    sock.set_recv_buffer_size(8192)?;
    sock.connect(&s.listener.local_addr()?.into())?;
    let mut slow: TcpStream = sock.into();
    slow.set_read_timeout(Some(Duration::from_secs(3)))?;
    let mut fast = connect(&s)?;
    s.accept()?;
    socket2::SockRef::from(&s.conns[0].stream).set_send_buffer_size(8192)?;

    s.admit(0, req(1, 2));
    s.dispatch()?;
    reap_all(&mut s)?;
    for _ in 0..32 {
        s.write_replies()?;
        if s.conns[0].blocked {
            break;
        }
    }
    assert!(s.conns[0].blocked);
    assert!(s.conns[0].sent > 0 && s.conns[0].sent < SIZE + HEADER);
    assert_eq!(s.blocked_streams, 1);
    assert!(s.writers.is_empty());
    assert_eq!(s.admission.outstanding(), 1);

    let worker = std::thread::spawn(move || s.run());
    fast.write_all(&wire::query(22, 1, 99))?;
    let mut header = [0; HEADER];
    fast.read_exact(&mut header)?;
    assert_eq!(header, wire::header(22, Status::Miss, 0));
    slow.read_exact(&mut header)?;
    assert_eq!(header, wire::header(1, Status::Hit, SIZE as u32));
    let mut got = vec![0; SIZE];
    let mut expected = vec![0; SIZE];
    fixture::pattern(2, &mut expected);
    slow.read_exact(&mut got)?;
    assert_eq!(got, expected);
    drop((slow, fast));
    let stats = worker.join().unwrap()?;
    assert_eq!(
        (stats.completed, stats.canceled, stats.io_errors),
        (2, 0, 0)
    );
    assert_eq!(stats.max_blocked_streams, 1);
    assert!(stats.blocked_writes >= 1);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn a_refusal_reaches_the_peer_before_dispatch_or_another_read() -> Result<()> {
    let (_tmp, mut s) = server(64, &["--initial-limit", "1"])?;
    let mut peer = connect(&s)?;
    s.accept()?;
    peer.write_all(
        &[
            wire::query(1, 100, 0),
            wire::query(2, 100, 1),
            wire::query(3, 0, 2),
        ]
        .concat(),
    )?;
    while s.stats.received < 3 {
        readable(&s.conns[0].stream)?;
        s.read_ready(0);
    }

    // No dispatch, file submission, completion or general write pass yet.
    assert_eq!((s.queue.len(), s.queue[0].id), (1, 1));
    assert_eq!(s.reads.pending(), 0);
    assert_eq!(s.stats.file_reads, 0);
    assert_eq!(s.stats.naks_before_dispatch, 2);
    assert_eq!(s.stats.rejected_full, 1);
    assert_eq!(s.stats.expired_on_arrival, 1);
    assert_eq!(s.admission.outstanding(), 1);
    assert_eq!(timing(&s), (1, 0, 0));
    let mut header = [0; HEADER];
    for id in [2, 3] {
        peer.read_exact(&mut header)?;
        assert_eq!(header, wire::header(id, Status::Rejected, 0));
    }
    s.dispatch()?;
    reap_all(&mut s)?;
    s.write_replies()?;
    let mut body = [0; HEADER + 64];
    peer.read_exact(&mut body)?;
    assert_eq!(body[..HEADER], wire::header(1, Status::Hit, 64));
    assert_eq!((s.stats.completed, s.stats.naks_sent), (1, 2));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn a_blocked_writer_refuses_new_gets_and_preserves_the_partial_frame() -> Result<()> {
    let (_tmp, mut s) = server(64, &[])?;
    let mut peer = connect(&s)?;
    s.accept()?;
    s.admit(0, req(1, 2));
    s.dispatch()?;
    reap_all(&mut s)?;
    // Simulate progress through a header and three value bytes, then EAGAIN.
    s.written(0, HEADER + 3);
    s.block_writer(0);
    peer.write_all(&wire::query(2, 100, 2))?;
    while s.stats.received < 2 {
        readable(&s.conns[0].stream)?;
        s.read_ready(0);
    }
    assert!(s.queue.is_empty());
    assert_eq!(s.stats.admitted, 1);
    assert_eq!(s.stats.rejected_blocked, 1);
    assert_eq!(s.stats.naks_sent, 0);
    assert_eq!(s.conns[0].pending_naks, 1);
    assert_eq!(s.admission.outstanding(), 1);
    s.unblock_writer(0);
    s.write_replies()?;
    let mut tail = [0; 64 - 3 + HEADER];
    peer.read_exact(&mut tail)?;
    let mut expected = [0; 64];
    fixture::pattern(2, &mut expected);
    assert_eq!(tail[..61], expected[3..]);
    assert_eq!(tail[61..], wire::header(2, Status::Rejected, 0));
    assert_eq!((s.stats.completed, s.stats.naks_sent), (1, 1));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn all_file_buffers_blocked_means_an_immediate_nak_even_with_spare_admission_slots() -> Result<()> {
    let (_tmp, mut s) = server(
        128,
        &[
            "--buffers",
            "2",
            "--depth",
            "2",
            "--per-connection",
            "1",
            "--initial-limit",
            "8",
        ],
    )?;
    let _one = connect(&s)?;
    let _two = connect(&s)?;
    let mut other = connect(&s)?;
    s.accept()?;
    s.admit(0, req(1, 0));
    s.admit(1, req(2, 1));
    s.dispatch()?;
    // One value completes after the stream blocks, the other before.
    s.block_writer(0);
    reap_all(&mut s)?;
    assert_eq!(s.blocked_buffers, 1);
    s.block_writer(1);
    assert_eq!(s.blocked_buffers, 2);
    assert_eq!(s.reads.available(), 0);
    assert_eq!(s.admission.outstanding(), 2);

    other.write_all(&wire::query(3, 100, 2))?;
    while s.stats.received < 3 {
        readable(&s.conns[2].stream)?;
        s.read_ready(2);
    }
    let mut header = [0; HEADER];
    other.read_exact(&mut header)?;
    assert_eq!(header, wire::header(3, Status::Rejected, 0));
    assert_eq!(s.stats.rejected_blocked, 1);
    assert_eq!(s.stats.naks_before_dispatch, 1);
    assert_eq!(s.admission.outstanding(), 2);
    assert!(s.queue.is_empty());

    s.disconnect(0);
    assert_eq!(s.blocked_buffers, 1);
    assert_eq!(s.reads.available(), 1);
    s.admit(2, req(4, 2));
    assert_eq!(s.queue.len(), 1);
    s.dispatch()?;
    reap_all(&mut s)?;
    s.write_replies()?;
    let mut frame = [0; HEADER + 128];
    other.read_exact(&mut frame)?;
    assert_eq!(frame[..HEADER], wire::header(4, Status::Hit, 128));
    s.disconnect(1);
    s.write_replies()?;
    assert_eq!(s.blocked_buffers, 0);
    assert_eq!(s.stats.max_blocked_buffers, 2);
    assert_eq!((s.stats.canceled, s.stats.completed), (2, 1));
    drained(&s);
    Ok(())
}
