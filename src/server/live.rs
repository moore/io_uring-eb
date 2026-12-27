//! Real loopback and io_uring checks. Run with cargo test -- --include-ignored.
use super::*;
use crate::{Cli, Command, fixture};
use clap::Parser;
use std::time::Duration;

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
    let stream = TcpStream::connect(s.listener.local_addr()?)?;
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
        let mut fds = [interest(s.reads.fd(), libc::POLLIN)];
        wait(&mut fds, 3000)?;
        ensure!(fds[0].revents != 0, "read did not complete");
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
    assert!(
        s.conns
            .iter()
            .all(|(_, c)| c.outstanding == 0 && c.ready.is_empty() && !c.rejecting)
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
    ] {
        assert!(Server::new(config(args)).is_err());
    }
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn admission_is_final_and_a_rejection_is_never_a_retirement() -> Result<()> {
    let (_tmp, mut s) = server(4096, &["--initial-limit", "1", "--reject-overload"])?;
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
            s.stats.overload_replies,
            s.stats.dropped_full
        ),
        (1, 1, 1, 1)
    );
    s.dispatch()?;
    assert!(s.queue.is_empty());
    assert_eq!(s.reads.pending(), 1);
    s.write_ready(0);
    let mut header = [0; HEADER];
    client.read_exact(&mut header)?;
    assert_eq!(header, wire::header(2, Status::Rejected, 0));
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
    assert_eq!((s.stats.admitted, s.stats.dropped_full), (2, 8));
    s.dispatch()?;
    reap_all(&mut s)?;
    s.conns[0].blocked = true;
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
    drained(&s);
    Ok(())
}
