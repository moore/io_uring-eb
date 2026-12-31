//! Real loopback and io_uring checks. Run with cargo test -- --include-ignored.
mod lsm_lookup;
mod multi;
use super::*;
use crate::{Cli, Command, fixture};
use crate::{
    net::{Interest, Reactor},
    wire::{self, Request, Status},
};
use clap::Parser;
use rustix::event::Timespec;
use std::io::Read;
use std::{os::fd::AsFd, time::Duration};

pub(super) fn readable(socket: impl AsFd) -> Result<()> {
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

pub(super) fn config(args: &[&str]) -> Config {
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
    // Handoff tests address the first two writers by index.
    cfg.fixed.writers.get_or_insert(2);
    cfg.fixed.write_batch.get_or_insert(8);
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
        self.front.admit(id, req, 0..0, &self.shared)
    }

    fn dispatch(&mut self) -> Result<()> {
        for worker in &mut self.workers {
            worker.turn(&self.shared)?;
        }
        for w in &mut self.writers {
            w.collect(&self.shared)?;
        }
        Ok(())
    }

    fn settle(&mut self) -> Result<()> {
        self.front.retire(&self.shared)?;
        for worker in &mut self.workers {
            worker.recycle();
        }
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
    while let Some(w) = s.workers.iter().find(|w| w.reads.pending() > 0) {
        readable(w.reads.fd())?;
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
    for w in &s.workers {
        assert_eq!(w.reads.pending(), 0);
        assert_eq!(w.reads.available(), w.resources.buffers);
        assert!(w.jobs.is_empty() && w.held.is_empty());
    }
    for q in &s.shared.queries {
        assert_eq!(q.blocked_buffers.load(Acquire), 0);
    }
    assert_eq!(s.front.admission.outstanding(), 0);
    let stats = &s.front.stats;
    assert_eq!(stats.admitted, stats.completed + stats.canceled);
    assert_eq!(
        stats.received,
        stats.admitted + stats.rejected_full + stats.expired_on_arrival
    );
    assert!(s.front.conns.iter().all(|(_, c)| c.outstanding == 0));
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
    assert_eq!((cfg.fixed.writers, cfg.fixed.write_batch), (None, None));
    assert_eq!(
        (
            cfg.admission.target_us,
            cfg.admission.retire_every,
            cfg.fixed.per_connection
        ),
        (700, 10_000, None)
    );
    for args in [
        &["--target-us", "0"][..],
        &["--retire-every", "0"],
        &["--retire-every", "4294967296"],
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
        &["--writers", "9"],
        &["--write-batch", "0"],
        &["--write-batch", "65"],
        &["--frames-per-write", "33"],
        &["--frames-per-write", "0"],
        &["--accept-burst", "0"],
        &["--receipt-burst", "513"],
        &["--query-burst", "65"],
        &["--collect-burst", "65"],
        &["--output-burst", "65"],
        &["--event-burst", "65"],
        &["--event-burst", "0"],
        &["--read-bytes", "4097"],
        &["--read-bytes", "0"],
        &["--writer-spins", "65536"],
        &["--query-spins", "65536"],
        &["--receive-polls", "65536"],
        &["--buffers", "64", "--depth", "65"],
        &["--buffers", "64", "--per-connection", "33"],
        &["--buffers", "2049"],
        &["--buffers", "1"],
        &["--outbound", "25"],
        &["--initial-limit", "4097"],
        &["--fixed-limit", "0"],
        &["--fixed-limit", "9", "--max-outstanding", "8"],
        &["--max-outstanding", "0"],
        &["--max-connections", "0"],
        &["--max-connections", "65537"],
    ] {
        let cfg = config(args);
        let make = tuning::Plan::resolve(&cfg, HEADER, Default::default()).and_then(|plan| {
            Admission::new(&cfg.admission, plan.initial_limit, plan.channel_capacity)
        });
        assert!(make.is_err(), "{args:?}");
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
            s.front.conns[0].outstanding
        ),
        (1, 1, 2, 1)
    );
    s.dispatch()?;
    assert!(s.workers[0].jobs.is_empty() && s.workers[0].held.is_empty());
    assert_eq!(s.workers[0].reads.pending(), 1);
    assert!(s.writers[0].active.is_empty());
    let mut header = [0; HEADER];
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
    assert_eq!(
        (s.front.stats.completed, s.workers[0].stats.file_reads),
        (1, 1)
    );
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
        assert!(s.workers[0].jobs.is_empty() && s.workers[0].held.is_empty());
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
        (s.front.stats.completed, s.workers[0].stats.file_reads),
        (10_001, 0)
    );
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn disconnect_releases_queued_ready_and_in_flight_gets_once() -> Result<()> {
    let (_tmp, mut s) = server(8193, &["--depth", "1", "--initial-limit", "4"])?;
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
            s.workers[0].reads.pending(),
            s.workers[0].held.len()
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
    assert_eq!(s.workers[0].reads.available(), s.front.plan.buffers - 1);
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
    assert_eq!(s.workers[0].reads.available(), 2);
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
    assert_eq!(s.front.stats.rejected_full, 8);
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn a_stream_of_only_expired_gets_closes_without_any_reply() -> Result<()> {
    let (_tmp, s) = server(64, &["--clients", "1"])?;
    let mut peer = connect(&s)?;
    let worker = std::thread::spawn(move || s.run());
    let burst: Vec<_> = (1..=500).flat_map(|id| wire::query(id, 0, 0)).collect();
    peer.write_all(&burst)?;
    peer.shutdown(Shutdown::Write)?;
    let mut response = Vec::new();
    peer.read_to_end(&mut response)?;
    let stats = worker.join().unwrap()?;
    assert!(response.is_empty());
    assert_eq!(stats.rx.received, 500);
    assert_eq!(stats.rx.expired_on_arrival, 500);
    assert_eq!(
        (
            stats.rx.admitted,
            stats.query.file_reads,
            stats.tx.output_calls
        ),
        (0, 0, 0)
    );
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn a_fragmented_get_follows_a_long_burst_of_silent_drops() -> Result<()> {
    let (_tmp, mut s) = server(0, &["--max-outstanding", "1"])?;
    let mut peer = connect(&s)?;
    s.front.accept()?;
    let burst: Vec<_> = (1..=500).flat_map(|id| wire::query(id, 0, 0)).collect();
    let valid = wire::query(501, 1, 99);
    peer.write_all(&burst)?;
    peer.write_all(&valid[..7])?;
    while s.front.stats.received < 500 || s.front.conns[0].input.len() < 7 {
        readable(&s.front.conns[0].peer.stream)?;
        s.front.receive(0, &s.shared)?;
    }
    assert!(s.workers[0].jobs.is_empty());
    assert_eq!(s.front.stats.expired_on_arrival, 500);
    assert_eq!(timing(&s), (0, 0, 0));
    peer.write_all(&valid[7..])?;
    while s.front.stats.received < 501 {
        readable(&s.front.conns[0].peer.stream)?;
        s.front.receive(0, &s.shared)?;
    }
    s.dispatch()?;
    s.step_writer()?;
    let mut header = [0; HEADER];
    peer.read_exact(&mut header)?;
    assert_eq!(header, wire::header(501, Status::Miss, 0));
    assert_eq!(s.writers[0].stats.output_calls, 1);
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn a_hit_and_a_miss_share_one_write_across_a_silent_drop() -> Result<()> {
    let (_tmp, mut s) = server(64, &["--initial-limit", "2"])?;
    let mut peer = connect(&s)?;
    s.front.accept()?;
    peer.write_all(
        &[
            wire::query(1, 100, 1),
            wire::query(2, 0, 3),
            wire::query(3, 100, 99),
            wire::query(4, 100, 2),
        ]
        .concat(),
    )?;
    while s.front.stats.received < 4 {
        readable(&s.front.conns[0].peer.stream)?;
        s.front.receive(0, &s.shared)?;
    }
    assert_eq!(s.workers[0].jobs.len(), 2);
    assert_eq!(s.front.stats.expired_on_arrival, 1);
    s.dispatch()?;
    // Make the hit available deterministically. Only the test waits.
    readable(s.workers[0].reads.fd())?;
    assert_eq!(s.writers[0].outputs[0].ready.len(), 1);
    s.dispatch()?;
    s.step_writer()?;

    let mut body = [0; 64];
    fixture::pattern(1, &mut body);
    let mut bytes = [0; 2 * HEADER + 64];
    peer.read_exact(&mut bytes)?;
    assert_eq!(bytes[..HEADER], wire::header(3, Status::Miss, 0));
    assert_eq!(bytes[HEADER..2 * HEADER], wire::header(1, Status::Hit, 64));
    assert_eq!(bytes[2 * HEADER..], body);
    peer.set_nonblocking(true)?;
    assert_eq!(
        peer.peek(&mut [0]).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(
        (
            s.writers[0].stats.output_calls,
            s.writers[0].stats.grouped_calls
        ),
        (1, 1)
    );
    assert_eq!(
        (s.front.stats.completed, s.front.stats.rejected_full),
        (2, 1)
    );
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
    let Index::Hash(index) = &mut s.workers[0].index else {
        unreachable!()
    };
    Arc::get_mut(index).unwrap().get_mut(&3).unwrap().offset += 1;
    s.admit(0, req(1, 3))?;
    s.dispatch()?;
    for _ in 0..2 {
        readable(s.workers[0].reads.fd())?;
        s.dispatch()?;
        s.step_writer()?;
    }
    assert!(s.front.conns.is_empty());
    assert_eq!(s.writers[0].stats.output_calls, 0);
    assert_eq!((s.workers[0].io_errors, s.front.stats.canceled), (1, 1));
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn bounded_reactor_serves_more_than_one_event_batch_and_resumes_reads() -> Result<()> {
    let clients = BATCH * 4 + 5;
    let (_tmp, s) = server(
        0,
        &[
            "--clients",
            &clients.to_string(),
            "--max-outstanding",
            "512",
            "--initial-limit",
            "512",
        ],
    )?;
    let addr = s.front.listener.local_addr()?;
    let worker = std::thread::spawn(move || s.run());
    let mut sockets = (0..clients)
        .map(|_| connect_addr(addr))
        .collect::<Result<Vec<_>>>()?;

    // Leave all but the last stream idle. A single send spans several
    // read turns and ends partway through a TCP read buffer.
    let n = 300;
    let burst: Vec<u8> = (0..n).flat_map(|id| wire::query(id as u64, 0, 3)).collect();
    let last = sockets.last_mut().unwrap();
    last.write_all(&burst)?;
    let mut header = [0; HEADER];
    for (id, peer) in sockets.iter_mut().enumerate() {
        peer.write_all(&wire::query((id + n) as u64, 1, 3))?;
    }
    for (id, peer) in sockets.iter_mut().enumerate() {
        peer.read_exact(&mut header)?;
        let reply = wire::reply(&header)?.unwrap();
        assert_eq!(reply.id, (id + n) as u64);
        assert_eq!(reply.status, Status::Hit);
    }
    drop(sockets);
    let stats = worker.join().unwrap()?;
    assert_eq!(stats.rx.max_connections, clients);
    assert_eq!(stats.rx.received, (n + clients) as u64);
    assert_eq!(stats.rx.expired_on_arrival, n as u64);
    assert_eq!(stats.rx.completed, clients as u64);
    assert_eq!(stats.tx.output_calls, clients as u64);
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
fn writers_batch_ready_peers_and_skip_excess_gets() -> Result<()> {
    // With nine sockets per writer the final singleton must go direct.
    for (writers, cap, ring_sends, groups) in [
        (2, 8, 16, 2),
        (1, 8, 18, 3),
        (2, 3, 18, 6),
        (3, 3, 18, 6),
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
                "2",
                "--initial-limit",
                "64",
            ],
        )?;
        let mut clients = (0..18).map(|_| connect(&s)).collect::<Result<Vec<_>>>()?;
        s.front.accept()?;
        for id in 0..clients.len() {
            assert_eq!(s.front.conns[id].peer.writer, id % writers);
            s.admit(id, req(2 * id as u64, 99))?;
            s.admit(id, req(2 * id as u64 + 1, 99))?;
            s.admit(id, req(1000 + id as u64, 99))?;
        }
        s.dispatch()?;
        assert_eq!(s.front.stats.rejected_full, 18);
        let peers = clients.len() / writers;
        for round in 1..=peers.div_ceil(cap) {
            s.step_writer()?;
            // Release credits after each group, even when more peers
            // are immediately runnable on the same writer.
            let sent = (round * cap).min(peers);
            assert_eq!(s.front.stats.completed as usize, 2 * sent * writers);
            for w in &s.writers {
                assert_eq!(w.active.len(), peers - sent);
            }
        }
        for (i, client) in clients.iter_mut().enumerate() {
            let mut header = [0; HEADER];
            client.read_exact(&mut header)?;
            assert_eq!(header, wire::header(2 * i as u64, Status::Miss, 0));
            client.read_exact(&mut header)?;
            assert_eq!(header, wire::header(2 * i as u64 + 1, Status::Miss, 0));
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
        assert_eq!(s.front.stats.completed, 36);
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
fn refused_frames_use_no_job_receipt_or_writer_send() -> Result<()> {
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

    assert_eq!(s.workers[0].jobs.len(), 1);
    s.dispatch()?;
    assert_eq!(s.workers[0].reads.pending(), 1);
    assert_eq!(s.workers[0].stats.file_reads, 1);
    s.step_writer()?;
    assert_eq!(s.writers[0].stats.output_calls, 0);
    assert_eq!(s.front.stats.rejected_full, 1);
    assert_eq!(s.front.stats.expired_on_arrival, 1);
    assert_eq!(s.front.admission.outstanding(), 1);
    assert_eq!(timing(&s), (1, 0, 0));
    reap_all(&mut s)?;
    s.step_writer()?;
    let mut body = [0; HEADER + 64];
    peer.read_exact(&mut body)?;
    assert_eq!(body[..HEADER], wire::header(1, Status::Hit, 64));
    assert_eq!(
        (s.front.stats.completed, s.writers[0].stats.output_calls),
        (1, 1)
    );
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
    assert!(s.workers[0].jobs.is_empty());
    assert_eq!(s.front.stats.admitted, 1);
    assert_eq!(s.front.stats.rejected_blocked, 1);
    assert_eq!(s.writers[0].outputs[0].ready.len(), 1);
    assert_eq!(s.front.admission.outstanding(), 1);
    s.writers[0].unblock(0, &s.shared)?;
    s.step_writer()?;
    let mut tail = [0; 64 - 3];
    peer.read_exact(&mut tail)?;
    let mut expected = [0; 64];
    fixture::pattern(2, &mut expected);
    assert_eq!(tail, expected[3..]);
    assert_eq!(s.front.stats.completed, 1);
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn a_blocked_pool_discards_new_gets_and_returns_canceled_credits() -> Result<()> {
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
    // for a buffer until the peer disconnects.
    s.admit(3, req(99, 2))?;
    reap_all(&mut s)?;
    s.block_writer(0)?;
    assert_eq!(s.shared.blocked_buffers.load(Acquire), 1);
    s.block_writer(1)?;
    assert_eq!(s.shared.blocked_buffers.load(Acquire), 2);
    assert_eq!(s.workers[0].reads.available(), 0);
    assert_eq!(s.front.admission.outstanding(), 3);

    other.write_all(&wire::query(3, 100, 2))?;
    while s.front.stats.received < 4 {
        readable(&s.front.conns[2].peer.stream)?;
        s.front.receive(2, &s.shared)?;
    }
    s.dispatch()?;
    s.step_writer()?;
    assert_eq!(s.front.stats.rejected_blocked, 1);
    assert_eq!(s.front.conns[2].outstanding, 0);
    assert_eq!(s.writers[0].stats.output_calls, 0);
    assert_eq!(s.front.admission.outstanding(), 3);
    assert_eq!(s.workers[0].held.len(), 1);
    s.front.disconnect(3, &s.shared)?;
    s.dispatch()?;
    s.settle()?;
    assert!(s.workers[0].held.is_empty());
    assert!(!s.front.conns.contains(3));

    s.front.disconnect(0, &s.shared)?;
    s.writers[0].unblock(0, &s.shared)?;
    s.step_writer()?;
    assert_eq!(s.shared.blocked_buffers.load(Acquire), 1);
    assert_eq!(s.workers[0].reads.available(), 1);
    s.admit(2, req(4, 2))?;
    assert_eq!(s.workers[0].jobs.len(), 1);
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
fn a_full_get_queue_does_not_block_reads_or_reserve_extra_credit() -> Result<()> {
    let (_tmp, mut s) = server(0, &["--max-outstanding", "1"])?;
    let mut first = connect(&s)?;
    let mut next = connect(&s)?;
    s.front.accept()?;
    s.admit(0, req(1, 99))?;
    for id in 2..=1001 {
        s.admit(1, req(id, 99))?;
    }
    assert_eq!(s.workers[0].jobs.capacity(), Some(1));
    assert_eq!(s.workers[0].jobs.len(), 1);
    assert_eq!(s.front.stats.rejected_full, 1000);
    assert_eq!(s.front.stats.rejected_global, 1000);
    assert_eq!(s.front.conns[1].outstanding, 0);
    s.dispatch()?;
    s.step_writer()?;
    let mut reply = [0; HEADER];
    first.read_exact(&mut reply)?;
    assert_eq!(reply, wire::header(1, Status::Miss, 0));
    s.admit(1, req(1002, 99))?;
    s.dispatch()?;
    s.step_writer()?;
    next.read_exact(&mut reply)?;
    assert_eq!(reply, wire::header(1002, Status::Miss, 0));
    assert_eq!(s.front.stats.completed, 2);
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn a_full_stream_cannot_grow_global_admission() -> Result<()> {
    let (_tmp, mut s) = server(0, &["--per-connection", "1", "--initial-limit", "1"])?;
    let mut first = connect(&s)?;
    s.front.accept()?;
    s.admit(0, req(1, 99))?;
    s.admit(0, req(2, 99))?;
    s.dispatch()?;
    s.step_writer()?;
    first.read_exact(&mut [0; HEADER])?;
    let a = serde_json::json!(s.front.admission);
    assert_eq!(a["pressure_windows"], 0);
    assert_eq!(a["limit"], 1);
    assert_eq!(s.front.stats.rejected_stream, 1);
    assert_eq!(s.front.stats.rejected_global, 0);
    drained(&s);
    Ok(())
}

#[test]
fn response_pool_obeys_the_byte_budget_and_does_not_reserve_unused_payloads() -> Result<()> {
    let frame = 4096 + HEADER;
    let plan = |outbound: usize, bytes: usize| {
        tuning::Plan::resolve(
            &config(&["--outbound", &outbound.to_string()]),
            bytes,
            Default::default(),
        )
    };
    assert!(plan(frame * 2 - 1, frame).is_err());
    let tiny = plan(frame * 2, frame)?;
    assert_eq!((tiny.buffers, tiny.per_connection), (2, 1));
    assert!(tiny.depth <= tiny.buffers && tiny.preallocate <= tiny.buffers);
    let regular = plan(usize::MAX, frame)?;
    assert!(regular.preallocate < regular.buffers);
    assert_eq!(regular.buffers, 2048);
    let empty = plan(65536, HEADER)?;
    assert_eq!(empty.preallocate, 0);
    for bytes in [
        HEADER,
        HEADER + 1,
        frame,
        HEADER + 1024 * 1024,
        HEADER + 16 * 1024 * 1024,
    ] {
        let configured = plan(64 * 1024 * 1024, bytes)?;
        assert!(configured.buffers * bytes <= 64 * 1024 * 1024);
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn minimal_outbound_runs_and_all_credits_return() -> Result<()> {
    let (_tmp, mut s) = server(1, &["--outbound", "28"])?;
    let mut peer = connect(&s)?;
    s.front.accept()?;
    for id in 0..5 {
        s.admit(0, req(id, 1))?;
        s.dispatch()?;
        reap_all(&mut s)?;
        s.step_writer()?;
        let mut response = [0; HEADER + 1];
        peer.read_exact(&mut response)?;
        assert_eq!(wire::reply(&response)?.unwrap().id, id);
        drained(&s);
    }
    assert_eq!(s.workers[0].stats.max_buffers, 1);
    assert!(s.workers[0].reads.allocated() <= 2);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn depth_can_grow_after_a_burst_without_losing_held_jobs() -> Result<()> {
    let (_tmp, mut s) = server(4096, &["--initial-limit", "8"])?;
    assert_eq!(s.workers[0].depth.limit, 4);
    let _peer = connect(&s)?;
    s.front.accept()?;
    for id in 0..8 {
        s.admit(0, req(id, 0))?;
    }
    s.dispatch()?;
    assert_eq!(s.workers[0].reads.pending(), 4);
    assert_eq!(s.workers[0].held.len(), 4);
    assert_eq!(s.workers[0].stats.depth_stalls, 4);
    assert_eq!(s.workers[0].depth.limit, 8);
    reap_all(&mut s)?;
    s.step_writer()?;
    assert_eq!(s.front.stats.completed, 8);
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn a_stream_can_borrow_idle_capacity_but_leaves_room_for_a_neighbor() -> Result<()> {
    let (_tmp, mut s) = server(0, &["--initial-limit", "24"])?;
    let _bulk = connect(&s)?;
    let _occasional = connect(&s)?;
    s.front.accept()?;
    for id in 0..24 {
        s.admit(0, req(id, 42))?;
    }
    assert_eq!(s.front.conns[0].outstanding, 23);
    assert_eq!(s.front.stats.rejected_stream, 1);
    s.admit(1, req(1000, 42))?;
    s.admit(0, req(1001, 42))?;
    assert_eq!(s.front.stats.rejected_stream, 2);
    assert_eq!(s.front.stats.max_active_streams, 2);
    assert_eq!(s.front.stats.max_stream_outstanding, 23);
    s.dispatch()?;
    s.step_writer()?;
    assert_eq!(s.front.stats.completed, 24);
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn borrowers_can_use_spare_credits_but_the_last_one_favors_a_smaller_peer() -> Result<()> {
    let (_tmp, mut s) = server(0, &["--initial-limit", "12"])?;
    let _peers = (0..4).map(|_| connect(&s)).collect::<Result<Vec<_>>>()?;
    s.front.accept()?;
    for id in 0..4 {
        s.admit(id, req(id as u64, 42))?;
    }
    // All four streams already have a credit. Leave one opportunity
    // for a smaller stream as the current burst takes the rest.
    for id in 4..12 {
        s.admit(0, req(id, 42))?;
    }
    assert_eq!(s.front.conns[0].outstanding, 8);
    assert_eq!(s.front.admission.outstanding(), 11);
    assert_eq!(s.front.stats.rejected_stream, 1);
    assert_eq!(s.front.stats.rejected_global, 0);
    s.admit(1, req(12, 42))?;
    assert_eq!(s.front.conns[1].outstanding, 2);
    assert_eq!(s.front.admission.outstanding(), 12);
    // Once full, only a request from an eligible stream signals pressure.
    s.admit(0, req(13, 42))?;
    s.admit(1, req(14, 42))?;
    assert_eq!(s.front.stats.rejected_stream, 2);
    assert_eq!(s.front.stats.rejected_global, 1);
    s.dispatch()?;
    for _ in 0..4 {
        s.step_writer()?;
    }
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn every_bit_in_the_writer_wakeup_mask_can_deliver_replies() -> Result<()> {
    check_wakeup_masks(1)?;
    check_wakeup_masks(8)
}

fn check_wakeup_masks(queries: usize) -> Result<()> {
    let (_tmp, s) = server(
        0,
        &[
            "--queries",
            &queries.to_string(),
            "--writers",
            "8",
            "--initial-limit",
            "16",
            "--clients",
            "16",
        ],
    )?;
    let handle_addr = s.front.listener.local_addr()?;
    let thread = thread::spawn(move || s.run());
    let mut peers = (0..16)
        .map(|_| TcpStream::connect(handle_addr))
        .collect::<io::Result<Vec<_>>>()?;
    for (i, peer) in peers.iter_mut().enumerate() {
        peer.set_read_timeout(Some(Duration::from_secs(3)))?;
        peer.write_all(&wire::query(i as u64, 100, 10))?;
    }
    for (i, mut peer) in peers.into_iter().enumerate() {
        let mut bytes = [0; HEADER];
        peer.read_exact(&mut bytes)?;
        assert_eq!(bytes, wire::header(i as u64, Status::Miss, 0));
    }
    let stats = thread.join().unwrap()?;
    assert_eq!(stats.rx.completed, 16);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn automatic_gather_splits_the_allowance_and_retries_a_partial_frame_alone() -> Result<()> {
    let (_tmp, mut s) = server(0, &["--writers", "1", "--initial-limit", "16"])?;
    let _peer = connect(&s)?;
    s.front.accept()?;
    for id in 1..=5 {
        s.admit(0, req(id, 42))?;
    }
    s.dispatch()?;
    let w = &mut s.writers[0];
    let gather = send::Gather::new(None, 4 * HEADER)?;
    assert_eq!(gather.share(1).count(&w.outputs[0]), 4);
    assert_eq!(gather.share(2).count(&w.outputs[0]), 2);
    assert_eq!(gather.share(500).count(&w.outputs[0]), 1);
    w.written(0, 2)?;
    assert_eq!(gather.share(1).count(&w.outputs[0]), 1);
    w.written(0, HEADER - 2)?;
    assert_eq!(gather.share(1).count(&w.outputs[0]), 4);
    s.step_writer()?;
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn direct_and_ring_sends_leave_excess_replies_for_the_next_round() -> Result<()> {
    for width in [1, 2] {
        for cap in [1, 2] {
            let (_tmp, mut s) = server(
                0,
                &[
                    "--writers",
                    "1",
                    "--initial-limit",
                    "16",
                    "--frames-per-write",
                    &cap.to_string(),
                ],
            )?;
            let mut peers = (0..width)
                .map(|_| connect(&s))
                .collect::<Result<Vec<_>>>()?;
            s.front.accept()?;
            for id in 0..width {
                for req_id in 1..=3 {
                    s.admit(id, req(req_id, 42))?;
                }
            }
            s.dispatch()?;
            s.step_writer()?;
            assert_eq!(s.front.stats.completed as usize, cap * width);
            assert_eq!(s.writers[0].stats.max_frames_per_write, cap);
            for _ in 1..3usize.div_ceil(cap) {
                s.step_writer()?;
            }
            for stream in &mut peers {
                for id in 1..=3 {
                    let mut header = [0; HEADER];
                    stream.read_exact(&mut header)?;
                    assert_eq!(header, wire::header(id, Status::Miss, 0));
                }
            }
            drained(&s);
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn recycled_slots_deliver_only_the_new_streams_frames_after_churn() -> Result<()> {
    check_slot_reuse(&[])?;
    check_slot_reuse(&[
        "--queries",
        "3",
        "--writers",
        "2",
        "--receive-polls",
        "0",
        "--query-spins",
        "0",
        "--writer-spins",
        "0",
    ])
}

fn check_slot_reuse(extra: &[&str]) -> Result<()> {
    let mut args = vec![
        "--clients",
        "256",
        "--max-connections",
        "4",
        "--target-us",
        "1000000",
        "--event-burst",
        "3",
        "--read-bytes",
        "7",
        "--accept-burst",
        "2",
        "--receipt-burst",
        "1",
        "--query-burst",
        "1",
        "--collect-burst",
        "1",
        "--output-burst",
        "1",
    ];
    args.extend_from_slice(extra);
    let (_tmp, s) = server(64, &args)?;
    let addr = s.front.listener.local_addr()?;
    let worker = thread::spawn(move || s.run());
    for round in 0..64 {
        let mut group = Vec::new();
        for i in 0..4 {
            let mut peer = connect_addr(addr)?;
            let id = 4 * round + i;
            let key = id % 4;
            let q = wire::query(id, 1, key);
            peer.write_all(&q[..3])?;
            peer.write_all(&q[3..])?;
            // A disconnect can race a read, reply, or retirement.
            if i != round % 4 {
                group.push((peer, id, key));
            }
        }
        for (mut peer, id, key) in group.into_iter().rev() {
            let mut bytes = [0; HEADER + 64];
            peer.read_exact(&mut bytes)?;
            assert_eq!(bytes[..HEADER], wire::header(id, Status::Hit, 64));
            let mut value = [0; 64];
            fixture::pattern(key, &mut value);
            assert_eq!(bytes[HEADER..], value);
        }
    }
    let stats = worker.join().unwrap()?;
    assert!(stats.rx.max_connections <= 4);
    assert!(stats.rx.completed >= 192);
    assert_eq!(stats.rx.rejected_full, 0);
    assert_eq!(stats.rx.received, stats.rx.completed + stats.rx.canceled);
    Ok(())
}

#[test]
fn fallback_settings_work_without_timing_or_topology() -> Result<()> {
    for args in [&[][..], &["--max-connections", "1"], &["--target-us", "1"]] {
        let cfg = config(args);
        let plan = tuning::Plan::resolve(&cfg, HEADER + 64, Default::default())?;
        assert_eq!(plan.writers, 1);
        assert!(plan.write_batch <= cfg.max_connections);
        assert_eq!(
            (plan.receive_polls, plan.query_spins, plan.writer_spins),
            (0, 0, 0)
        );
        assert!(!plan.fallbacks.is_empty());
        assert!(plan.initial_limit <= plan.channel_capacity);
        assert!(plan.depth <= plan.ring_depth);
        assert!(plan.ring_depth <= plan.buffers);
        assert!(plan.per_connection <= plan.buffers / 2);
    }
    Ok(())
}
