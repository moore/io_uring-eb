//! Real loopback and io_uring checks. Run with cargo test -- --include-ignored.
use super::receive::{Connection, EVENT_BURST};
use super::*;
use crate::{Cli, Command, fixture};
use crate::{
    net::{Interest, Reactor},
    wire::{Request, Status},
};
use clap::Parser;
use rustix::event::Timespec;
use std::io::Read;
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
    connect_addr(s.front.listener.local_addr()?)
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

// Step the real handoffs deterministically for partial-write, admission and
// disconnect assertions. Tests that call run() use all live threads.
impl Server {
    fn admit(&mut self, id: usize, req: Request) -> Result<()> {
        self.front.admit(id, req, &self.shared)
    }

    fn dispatch(&mut self) -> Result<()> {
        self.worker.turn(&self.shared)?;
        for w in &mut self.writers {
            w.collect(&self.shared)?;
        }
        Ok(())
    }

    fn settle(&mut self) -> Result<()> {
        self.front.retire(&self.shared)?;
        self.worker.recycle();
        Ok(())
    }

    fn step_writer(&mut self) -> Result<()> {
        for w in &mut self.writers {
            w.step(&self.shared)?;
        }
        self.settle()
    }

    fn write_ready(&mut self, id: usize) -> Result<()> {
        let writer = &mut self.writers[self.front.conns[id].peer.writer];
        let i = writer
            .active
            .iter()
            .position(|&n| n == id)
            .expect("scheduled stream");
        writer.active.remove(i);
        writer.write_ready(id, &self.shared)?;
        self.settle()
    }

    fn block_writer(&mut self, id: usize) -> Result<()> {
        let writer = &mut self.writers[self.front.conns[id].peer.writer];
        let i = writer
            .active
            .iter()
            .position(|&n| n == id)
            .expect("scheduled stream");
        writer.active.remove(i);
        writer.block(id, &self.shared)
    }
}

fn reap_all(s: &mut Server) -> Result<()> {
    while s.worker.reads.pending() > 0 {
        readable(s.worker.reads.fd())?;
        s.dispatch()?;
    }
    Ok(())
}

fn timing(s: &Server) -> (u64, u64, u64) {
    let a = serde_json::json!(s.front.admission);
    (
        a["clock_reads"].as_u64().unwrap(),
        a["drains"].as_u64().unwrap(),
        a["count_windows"].as_u64().unwrap(),
    )
}

fn drained(s: &Server) {
    assert_eq!(s.worker.reads.pending(), 0);
    assert_eq!(s.worker.reads.available(), s.front.cfg.buffers);
    assert!(s.worker.jobs.is_empty() && s.worker.held.is_empty());
    assert_eq!(s.front.admission.outstanding(), 0);
    let stats = &s.front.stats;
    assert_eq!(stats.admitted, stats.completed + stats.canceled);
    assert_eq!(
        stats.rejected_full + stats.expired_on_arrival,
        stats.naks_sent + stats.naks_canceled
    );
    assert!(
        s.front
            .conns
            .iter()
            .all(|(_, c)| c.outstanding == 0 && c.pending_naks == 0)
    );
    for w in &s.writers {
        w.finish().unwrap();
    }
    assert_eq!(s.shared.blocked_buffers.load(Acquire), 0);
    assert_eq!(s.shared.blocked_streams.load(Acquire), 0);
    let (reads, drains, counts) = timing(s);
    assert_eq!(reads, 2 * drains + counts);
}

#[test]
fn one_policy_and_valid_limits() {
    use clap::CommandFactory;
    Cli::command().debug_assert();
    let cfg = config(&[]);
    assert_eq!((cfg.writers, cfg.write_batch), (2, 8));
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
        &["--writers", "0"],
        &["--writers", "3"],
        &["--write-batch", "0"],
        &["--write-batch", "65"],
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
    s.front.accept()?;
    // A zero budget never starts the clock. Only the first positive GET fits.
    s.admit(
        0,
        Request {
            budget: 0,
            ..req(0, 1)
        },
    )?;
    assert_eq!(timing(&s), (0, 0, 0));
    s.admit(0, req(1, 1))?;
    s.admit(0, req(2, 2))?;
    s.admit(0, req(3, 3))?;
    assert_eq!(
        (
            s.front.stats.admitted,
            s.front.stats.expired_on_arrival,
            s.front.stats.rejected_full,
            s.front.conns[0].pending_naks
        ),
        (1, 1, 2, 3)
    );
    s.dispatch()?;
    assert!((s.worker.jobs.is_empty() && s.worker.held.is_empty()));
    assert_eq!(s.worker.reads.pending(), 1);
    s.write_ready(0)?;
    let mut header = [0; HEADER];
    for id in [0, 2, 3] {
        client.read_exact(&mut header)?;
        assert_eq!(header, wire::header(id, Status::Rejected, 0));
    }
    assert_eq!(s.front.stats.naks_sent, 3);
    assert_eq!(timing(&s), (1, 0, 0));
    reap_all(&mut s)?;
    assert_eq!(timing(&s), (1, 0, 0));
    assert_eq!(s.front.admission.outstanding(), 1);
    s.write_ready(0)?;
    client.read_exact(&mut header)?;
    assert_eq!(header, wire::header(1, Status::Hit, 4096));
    let mut body = vec![0; 4096];
    let mut expected = vec![0; 4096];
    client.read_exact(&mut body)?;
    fixture::pattern(1, &mut expected);
    assert_eq!(body, expected);
    assert_eq!((s.front.stats.completed, s.worker.stats.file_reads), (1, 1));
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
    s.front.accept()?;
    s.admit(0, req(0, 0))?;
    s.dispatch()?;
    // Keep a ready zero-byte hit on stream 0 while stream 1 retires 10,000 misses.
    for group in 0..1000 {
        for i in 1..=10 {
            s.admit(1, req(group * 10 + i, 100))?;
        }
        s.dispatch()?;
        assert!((s.worker.jobs.is_empty() && s.worker.held.is_empty()));
        s.write_ready(1)?;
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
    assert_eq!(s.front.admission.outstanding(), 1);
    s.write_ready(0)?;
    let mut header = [0; HEADER];
    held.read_exact(&mut header)?;
    assert_eq!(header, wire::header(0, Status::Hit, 0));
    assert_eq!(timing(&s), (3, 1, 1));
    assert_eq!(
        (s.front.stats.completed, s.worker.stats.file_reads),
        (10_001, 0)
    );
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn disconnect_releases_queued_ready_and_in_flight_gets_once() -> Result<()> {
    let (_tmp, mut s) = server(8193, &["--depth", "1"])?;
    let _first = connect(&s)?;
    let mut second = connect(&s)?;
    s.front.accept()?;
    s.admit(0, req(1, 100))?;
    s.admit(0, req(2, 0))?;
    s.admit(0, req(3, 1))?;
    s.admit(1, req(4, 2))?;
    s.dispatch()?;

    assert_eq!(
        (
            s.writers[0].outputs[0].ready.len(),
            s.worker.reads.pending(),
            s.worker.held.len()
        ),
        (1, 1, 2)
    );
    s.front.disconnect(0, &s.shared)?;
    s.front.disconnect(0, &s.shared)?;
    s.step_writer()?;
    assert_eq!(
        (s.front.stats.canceled, s.front.admission.outstanding()),
        (1, 3)
    );
    assert!(s.front.conns.contains(0));
    // The socket is closed, but its slot still belongs to the old generation.
    let _third = connect(&s)?;
    s.front.accept()?;
    assert!(s.front.conns.contains(2));
    reap_all(&mut s)?;
    s.settle()?;
    assert_eq!(s.front.stats.canceled, 3);
    assert!(!s.front.conns.contains(0));
    assert_eq!(timing(&s), (1, 0, 0));
    let mut replacement = connect(&s)?;
    s.front.accept()?;
    assert!(s.front.conns.contains(0));
    s.admit(0, req(5, 100))?;
    s.dispatch()?;
    s.write_ready(0)?;
    let mut header = [0; HEADER];
    replacement.read_exact(&mut header)?;
    assert_eq!(header, wire::header(5, Status::Miss, 0));
    s.write_ready(1)?;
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
    s.front.accept()?;
    s.admit(0, req(1, 100))?;
    s.admit(0, req(2, 0))?;
    s.dispatch()?;
    reap_all(&mut s)?;
    // Simulate crossing the first frame and stopping inside the second header.
    s.writers[0].written(0, HEADER + 3)?;
    s.settle()?;
    assert_eq!(
        (s.front.stats.completed, s.writers[0].outputs[0].sent),
        (1, 3)
    );
    assert_eq!(timing(&s), (1, 0, 0));
    assert_eq!(s.worker.reads.available(), s.front.cfg.buffers - 1);
    s.write_ready(0)?;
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
        (
            stats.rx.completed,
            stats.rx.framing_errors,
            stats.query.file_reads
        ),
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
    s.front.accept()?;
    for id in 0..10 {
        s.admit(0, req(id, 1))?;
    }
    assert_eq!(
        (s.front.stats.admitted, s.front.stats.rejected_full),
        (2, 8)
    );
    s.dispatch()?;
    reap_all(&mut s)?;
    s.block_writer(0)?;
    s.step_writer()?;
    assert_eq!(s.worker.reads.available(), 2);
    s.admit(1, req(42, 3))?;
    s.dispatch()?;
    reap_all(&mut s)?;
    s.write_ready(1)?;
    let mut bytes = [0; HEADER + 33];
    fast.read_exact(&mut bytes)?;
    assert_eq!(bytes[..HEADER], wire::header(42, Status::Hit, 33));
    assert_eq!(s.front.admission.outstanding(), 2);
    s.front.disconnect(0, &s.shared)?;
    s.writers[0].unblock(0, &s.shared)?;
    s.step_writer()?;
    assert_eq!((s.front.stats.completed, s.front.stats.canceled), (1, 2));
    assert_eq!(s.front.stats.naks_canceled, 8);
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn a_full_nak_queue_backpressures_only_its_own_stream() -> Result<()> {
    fn receive_until(s: &mut Server, ready: impl Fn(&Connection) -> bool) -> Result<()> {
        // TCP can split either of the writes below across several reads.
        while !ready(&s.front.conns[0]) {
            let c = &s.front.conns[0];
            readable(&c.peer.stream)?;
            s.front.receive(0, &s.shared)?;
        }
        Ok(())
    }

    let (_tmp, mut s) = server(0, &["--per-connection", "1"])?;
    let mut slow = connect(&s)?;
    let mut fast = connect(&s)?;
    s.front.accept()?;
    // Split a GET at the worst possible byte boundary, then fill every
    // refusal slot with minimum-length frames.
    let mut batch = Vec::new();
    for id in 1..=NAK_SLOTS as u64 + 1 {
        let mut frame = wire::query(id, 0, 0);
        frame[16..18].copy_from_slice(&1u16.to_be_bytes());
        batch.extend_from_slice(&frame[..MIN_REQUEST]);
    }
    slow.write_all(&batch[..MIN_REQUEST - 1])?;
    receive_until(&mut s, |c| c.input.len() == MIN_REQUEST - 1)?;
    slow.write_all(&batch[MIN_REQUEST - 1..])?;
    receive_until(&mut s, |c| c.pending_naks == NAK_SLOTS)?;
    s.dispatch()?;
    s.block_writer(0)?;
    assert_eq!(s.front.conns[0].read_size(), 0);
    assert_eq!(s.front.stats.admitted, 0);

    s.admit(1, req(123, 0))?;
    s.dispatch()?;
    s.write_ready(1)?;
    let mut header = [0; HEADER];
    fast.read_exact(&mut header)?;
    assert_eq!(header, wire::header(123, Status::Hit, 0));
    assert_eq!(timing(&s), (2, 1, 0));
    s.writers[0].unblock(0, &s.shared)?;

    // A short write inside a NAK cannot release a slot or corrupt the
    // following reply. Completing one header permits exactly one more GET.
    s.writers[0].written(0, HEADER - 1)?;
    s.settle()?;
    assert_eq!(s.front.conns[0].read_size(), 0);
    assert_eq!(s.front.stats.naks_sent, 0);
    s.writers[0].written(0, 1)?;
    s.settle()?;
    assert_eq!(s.front.conns[0].read_size(), MIN_REQUEST);
    receive_until(&mut s, |c| c.pending_naks == NAK_SLOTS)?;
    assert_eq!(s.front.conns[0].outstanding, 0);
    s.dispatch()?;
    while !s.writers[0].outputs[0].ready.is_empty() {
        s.write_ready(0)?;
        ensure!(
            !s.writers[0].outputs[0].blocked,
            "small response unexpectedly blocked"
        );
    }
    for id in 2..=NAK_SLOTS as u64 + 1 {
        slow.read_exact(&mut header)?;
        assert_eq!(header, wire::header(id, Status::Rejected, 0));
    }
    assert_eq!(s.front.stats.naks_sent, NAK_SLOTS as u64 + 1);
    assert_eq!(s.front.stats.max_pending_naks, NAK_SLOTS);
    assert_eq!(timing(&s), (2, 1, 0));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn already_completed_hit_shares_a_write_with_a_nak_and_miss() -> Result<()> {
    let (_tmp, mut s) = server(64, &["--initial-limit", "2"])?;
    let mut peer = connect(&s)?;
    s.front.accept()?;
    s.admit(0, req(1, 1))?;
    s.admit(0, req(2, 99))?;
    s.admit(0, req(3, 2))?;
    s.dispatch()?;
    // Make the hit available deterministically. Only the test waits.
    readable(s.worker.reads.fd())?;
    assert_eq!(s.writers[0].outputs[0].ready.len(), 2);
    s.dispatch()?;
    s.step_writer()?;

    let mut body = [0; 64];
    fixture::pattern(1, &mut body);
    let mut bytes = [0; 3 * HEADER + 64];
    peer.read_exact(&mut bytes)?;
    assert_eq!(bytes[..HEADER], wire::header(2, Status::Miss, 0));
    assert_eq!(
        bytes[HEADER..2 * HEADER],
        wire::header(3, Status::Rejected, 0)
    );
    assert_eq!(
        bytes[2 * HEADER..3 * HEADER],
        wire::header(1, Status::Hit, 64)
    );
    assert_eq!(bytes[3 * HEADER..], body);
    assert_eq!(
        (
            s.writers[0].stats.output_calls,
            s.writers[0].stats.grouped_calls
        ),
        (1, 1)
    );
    assert_eq!((s.front.stats.completed, s.front.stats.naks_sent), (2, 1));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn short_read_seen_before_output_resubmits_without_another_arrival() -> Result<()> {
    let (_tmp, mut s) = server(64, &[])?;
    let _peer = connect(&s)?;
    s.front.accept()?;
    // Simulate a truncated snapshot. Only 63 of 64 bytes remain.
    s.worker.index.get_mut(&3).unwrap().offset += 1;
    s.admit(0, req(1, 3))?;
    s.dispatch()?;
    for _ in 0..2 {
        readable(s.worker.reads.fd())?;
        s.dispatch()?;
        s.step_writer()?;
    }
    assert!(s.front.conns.is_empty());
    assert_eq!(s.writers[0].stats.output_calls, 0);
    assert_eq!((s.worker.io_errors, s.front.stats.canceled), (1, 1));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn bounded_reactor_serves_more_than_one_event_batch_and_resumes_reads() -> Result<()> {
    let clients = (EVENT_BURST + 5).max(261);
    let (_tmp, s) = server(0, &["--clients", &clients.to_string()])?;
    let addr = s.front.listener.local_addr()?;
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
    assert_eq!(stats.rx.max_connections, clients);
    assert_eq!(stats.rx.received, (n + clients) as u64);
    assert_eq!(stats.rx.expired_on_arrival, n as u64);
    assert_eq!(stats.rx.completed + stats.rx.naks_sent, stats.rx.received);
    assert!(stats.rx.max_pending_naks <= NAK_SLOTS);
    assert_eq!((stats.rx.framing_errors, stats.io_errors), (0, 0));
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
        (
            stats.rx.max_connections,
            stats.query.file_reads,
            stats.rx.completed
        ),
        (1, 2, 2)
    );
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn writers_batch_ready_peers_and_keep_gets_and_naks_together() -> Result<()> {
    // With nine sockets per writer the final singleton must go direct.
    for (writers, cap, ring_sends, groups) in [
        (2, 8, 16, 2),
        (1, 8, 18, 3),
        (2, 3, 18, 6),
        (2, 1, 0, 0),
        (1, 1, 0, 0),
    ] {
        let (_tmp, mut s) = server(
            0,
            &[
                "--writers",
                &writers.to_string(),
                "--write-batch",
                &cap.to_string(),
                "--per-connection",
                "1",
            ],
        )?;
        let mut clients = (0..18).map(|_| connect(&s)).collect::<Result<Vec<_>>>()?;
        s.front.accept()?;
        for id in 0..clients.len() {
            assert_eq!(s.front.conns[id].peer.writer, id % writers);
            s.admit(id, req(2 * id as u64, 99))?;
            s.admit(id, req(2 * id as u64 + 1, 99))?;
        }
        s.dispatch()?;
        assert_eq!(s.shared.picked_up.load(Acquire), 18);
        s.step_writer()?;
        for (i, client) in clients.iter_mut().enumerate() {
            let mut header = [0; HEADER];
            client.read_exact(&mut header)?;
            assert_eq!(header, wire::header(2 * i as u64, Status::Miss, 0));
            client.read_exact(&mut header)?;
            assert_eq!(header, wire::header(2 * i as u64 + 1, Status::Rejected, 0));
        }
        let mut total = send::Stats::default();
        for w in &s.writers {
            assert_eq!(w.stats.output_calls as usize, 18 / writers);
            total.merge(&w.stats);
        }
        assert_eq!((total.output_calls, total.grouped_calls), (18, 18));
        assert_eq!((total.ring_sends, total.ring_groups), (ring_sends, groups));
        assert!(total.ring_enters >= groups);
        assert_eq!(total.max_send_batch, cap);
        assert_eq!((s.front.stats.completed, s.front.stats.naks_sent), (18, 18));
        drained(&s);
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn blocked_value_keeps_its_offset_while_another_stream_makes_progress() -> Result<()> {
    check_slow_reader(2)
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn partial_send_and_blocked_peer_share_a_ring_with_a_fast_reader() -> Result<()> {
    check_slow_reader(1)
}

fn check_slow_reader(writers: usize) -> Result<()> {
    const SIZE: usize = 256 * 1024;
    let (_tmp, mut s) = server(
        SIZE as u32,
        &[
            "--writers",
            &writers.to_string(),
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
    sock.connect(&s.front.listener.local_addr()?.into())?;
    let mut slow: TcpStream = sock.into();
    slow.set_read_timeout(Some(Duration::from_secs(3)))?;
    let mut fast = connect(&s)?;
    s.front.accept()?;
    socket2::SockRef::from(&s.front.conns[0].peer.stream).set_send_buffer_size(8192)?;

    s.admit(0, req(1, 2))?;
    s.dispatch()?;
    reap_all(&mut s)?;
    let mut extra = 0;
    for i in 0..32 {
        // With one writer, force a vectored send on the fast socket in
        // the same submission as a short or blocked send to the slow one.
        let first = 1000 + 2 * i;
        if writers == 1 {
            s.admit(1, req(first, 99))?;
            s.admit(1, req(first + 1, 99))?;
            s.dispatch()?;
        }
        s.step_writer()?;
        if writers == 1 {
            for id in [first, first + 1] {
                let mut header = [0; HEADER];
                fast.read_exact(&mut header)?;
                assert_eq!(header, wire::header(id, Status::Miss, 0));
                extra += 1;
            }
            assert_eq!(s.writers[0].stats.ring_sends, extra);
            assert_eq!(s.writers[0].stats.grouped_calls, i + 1);
        }
        if s.writers[0].outputs[0].blocked {
            break;
        }
    }
    assert!(s.writers[0].outputs[0].blocked);
    assert!(s.writers[0].outputs[0].sent > 0 && s.writers[0].outputs[0].sent < SIZE + HEADER);
    assert_eq!(s.writers[0].blocked_streams, 1);
    assert!(s.writers[0].active.is_empty());
    assert_eq!(s.front.admission.outstanding(), 1);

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
        (stats.rx.completed, stats.rx.canceled, stats.io_errors),
        (2 + extra, 0, 0)
    );
    assert_eq!(stats.tx.max_blocked_streams, 1);
    assert!(stats.tx.blocked_writes >= 1);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn a_refusal_uses_the_query_fifo_but_needs_no_read_or_completion() -> Result<()> {
    let (_tmp, mut s) = server(64, &["--initial-limit", "1"])?;
    let mut peer = connect(&s)?;
    s.front.accept()?;
    peer.write_all(
        &[
            wire::query(1, 100, 0),
            wire::query(2, 100, 1),
            wire::query(3, 0, 2),
        ]
        .concat(),
    )?;
    while s.front.stats.received < 3 {
        readable(&s.front.conns[0].peer.stream)?;
        s.front.receive(0, &s.shared)?;
    }

    // All three jobs travel together. The worker does a single lookup
    // and can return both NAKs without waiting for the hit's completion.
    assert_eq!(s.worker.jobs.len(), 3);
    assert_eq!(s.writers[0].stats.output_calls, 0);
    s.dispatch()?;
    assert_eq!(s.worker.reads.pending(), 1);
    assert_eq!(s.worker.stats.file_reads, 1);
    s.step_writer()?;
    assert_eq!(s.front.stats.naks_sent, 2);
    assert_eq!(s.front.stats.rejected_full, 1);
    assert_eq!(s.front.stats.expired_on_arrival, 1);
    assert_eq!(s.front.admission.outstanding(), 1);
    assert_eq!(timing(&s), (1, 0, 0));
    let mut header = [0; HEADER];
    for id in [2, 3] {
        peer.read_exact(&mut header)?;
        assert_eq!(header, wire::header(id, Status::Rejected, 0));
    }
    reap_all(&mut s)?;
    s.step_writer()?;
    let mut body = [0; HEADER + 64];
    peer.read_exact(&mut body)?;
    assert_eq!(body[..HEADER], wire::header(1, Status::Hit, 64));
    assert_eq!((s.front.stats.completed, s.front.stats.naks_sent), (1, 2));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn a_blocked_writer_refuses_new_gets_and_preserves_the_partial_frame() -> Result<()> {
    let (_tmp, mut s) = server(64, &[])?;
    let mut peer = connect(&s)?;
    s.front.accept()?;
    s.admit(0, req(1, 2))?;
    s.dispatch()?;
    reap_all(&mut s)?;
    // Simulate progress through a header and three value bytes, then EAGAIN.
    s.writers[0].written(0, HEADER + 3)?;
    s.settle()?;
    s.block_writer(0)?;
    peer.write_all(&wire::query(2, 100, 2))?;
    while s.front.stats.received < 2 {
        readable(&s.front.conns[0].peer.stream)?;
        s.front.receive(0, &s.shared)?;
    }
    assert_eq!(s.worker.jobs.len(), 1);
    s.dispatch()?;
    assert_eq!(s.front.stats.admitted, 1);
    assert_eq!(s.front.stats.rejected_blocked, 1);
    assert_eq!(s.front.stats.naks_sent, 0);
    assert_eq!(s.front.conns[0].pending_naks, 1);
    assert_eq!(s.front.admission.outstanding(), 1);
    s.writers[0].unblock(0, &s.shared)?;
    s.step_writer()?;
    let mut tail = [0; 64 - 3 + HEADER];
    peer.read_exact(&mut tail)?;
    let mut expected = [0; 64];
    fixture::pattern(2, &mut expected);
    assert_eq!(tail[..61], expected[3..]);
    assert_eq!(tail[61..], wire::header(2, Status::Rejected, 0));
    assert_eq!((s.front.stats.completed, s.front.stats.naks_sent), (1, 1));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn naks_progress_when_all_buffers_are_blocked_and_a_get_is_waiting() -> Result<()> {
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
    let _waiting = connect(&s)?;
    s.front.accept()?;
    s.admit(0, req(1, 0))?;
    s.admit(1, req(2, 1))?;
    s.dispatch()?;
    // A third GET is admitted before either write blocks. It will wait
    // for a buffer, while the subsequent NAK bypasses the held GET.
    s.admit(3, req(99, 2))?;
    reap_all(&mut s)?;
    s.block_writer(0)?;
    assert_eq!(s.shared.blocked_buffers.load(Acquire), 1);
    s.block_writer(1)?;
    assert_eq!(s.shared.blocked_buffers.load(Acquire), 2);
    assert_eq!(s.worker.reads.available(), 0);
    assert_eq!(s.front.admission.outstanding(), 3);

    other.write_all(&wire::query(3, 100, 2))?;
    while s.front.conns[2].pending_naks == 0 {
        readable(&s.front.conns[2].peer.stream)?;
        s.front.receive(2, &s.shared)?;
    }
    s.dispatch()?;
    s.step_writer()?;
    let mut header = [0; HEADER];
    other.read_exact(&mut header)?;
    assert_eq!(header, wire::header(3, Status::Rejected, 0));
    assert_eq!(s.front.stats.rejected_blocked, 1);
    assert_eq!(s.front.stats.naks_sent, 1);
    assert_eq!(s.front.admission.outstanding(), 3);
    assert_eq!(s.worker.held.len(), 1);
    s.front.disconnect(3, &s.shared)?;
    s.dispatch()?;
    s.settle()?;
    assert!(s.worker.held.is_empty());
    assert!(!s.front.conns.contains(3));

    s.front.disconnect(0, &s.shared)?;
    s.writers[0].unblock(0, &s.shared)?;
    s.step_writer()?;
    assert_eq!(s.shared.blocked_buffers.load(Acquire), 1);
    assert_eq!(s.worker.reads.available(), 1);
    s.admit(2, req(4, 2))?;
    assert_eq!(s.worker.jobs.len(), 1);
    s.dispatch()?;
    reap_all(&mut s)?;
    s.step_writer()?;
    let mut frame = [0; HEADER + 128];
    other.read_exact(&mut frame)?;
    assert_eq!(frame[..HEADER], wire::header(4, Status::Hit, 128));
    s.front.disconnect(1, &s.shared)?;
    s.writers[1].unblock(1, &s.shared)?;
    s.step_writer()?;
    assert_eq!(s.shared.blocked_buffers.load(Acquire), 0);
    assert_eq!(s.writers[1].stats.max_blocked_buffers, 2);
    assert_eq!((s.front.stats.canceled, s.front.stats.completed), (3, 1));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn global_refusal_credits_return_at_pickup_while_stream_credits_wait_for_output() -> Result<()> {
    let (_tmp, mut s) = server(0, &[])?;
    let full = NAK_WINDOW / NAK_SLOTS;
    let mut peers = (0..=full)
        .map(|_| connect(&s))
        .collect::<Result<Vec<_>>>()?;
    s.front.accept()?;

    for conn in 0..full {
        for id in 0..NAK_SLOTS as u64 {
            s.admit(
                conn,
                Request {
                    budget: 0,
                    ..req(id, 0)
                },
            )?;
        }
    }
    peers[full].write_all(&wire::query(99, 0, 1))?;
    readable(&s.front.conns[full].peer.stream)?;
    s.worker.turn(&s.shared)?;
    s.front.receive(full, &s.shared)?;
    assert_eq!(s.front.stats.nak_window_stalls, 1);
    assert_eq!(s.front.conns[full].pending_naks, 0);
    assert_eq!(s.front.stats.naks_sent, 0);

    for w in &mut s.writers {
        w.collect(&s.shared)?;
    }
    assert_eq!(s.shared.picked_up.load(Acquire), BATCH as u64);
    while s.front.conns[full].pending_naks == 0 {
        readable(&s.front.conns[full].peer.stream)?;
        s.front.receive(full, &s.shared)?;
    }
    assert_eq!(s.front.conns[0].pending_naks, NAK_SLOTS);
    assert_eq!(s.front.stats.naks_sent, 0);
    assert!(s.front.stats.max_naks_to_writer <= NAK_WINDOW);
    while !s.worker.jobs.is_empty() || s.writers.iter().any(|w| !w.active.is_empty()) {
        s.dispatch()?;
        s.step_writer()?;
    }
    for (i, peer) in peers.iter_mut().enumerate() {
        let mut reply = [0; HEADER];
        if i == full {
            peer.read_exact(&mut reply)?;
            assert_eq!(reply, wire::header(99, Status::Rejected, 0));
        } else {
            for id in 0..NAK_SLOTS as u64 {
                peer.read_exact(&mut reply)?;
                assert_eq!(reply, wire::header(id, Status::Rejected, 0));
            }
        }
    }
    assert_eq!(timing(&s), (0, 0, 0));
    drained(&s);
    Ok(())
}
