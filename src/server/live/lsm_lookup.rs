use super::*;
use crate::lsm;
use std::fs;

// Stepped tests issue I/O on this thread instead of calling Server::run.
fn stepped(cfg: Config) -> Result<Server> {
    let server = Server::new(cfg)?;
    #[cfg(feature = "ebpf")]
    let server = {
        let mut s = server;
        s.worker.attach()?;
        s
    };
    Ok(server)
}

fn runs(bytes: u32, options: &[&str]) -> Result<(tempfile::TempDir, Server)> {
    let tmp = tempfile::tempdir()?;
    let mut cfg = config(options);
    cfg.dir = tmp.path().join("db");
    cfg.fixed.writers = Some(1);
    lsm::build(lsm::Build {
        file: cfg.dir.clone(),
        records: 8,
        tables: 2,
        bytes,
        runs: vec![],
    })?;
    Ok((tmp, stepped(cfg)?))
}

#[cfg(not(feature = "ebpf"))]
#[test]
#[ignore = "requires io_uring memory advice and loopback TCP"]
fn disconnect_during_shared_fill_only_cancels_that_peer() -> Result<()> {
    let (_tmp, mut s) = runs(
        0,
        &[
            "--lsm-index",
            "advisory",
            "--index-pages",
            "1",
            "--initial-limit",
            "8",
            "--query-burst",
            "8",
            "--depth",
            "4",
        ],
    )?;
    let _a = connect(&s)?;
    let _b = connect(&s)?;
    s.front.accept()?;
    if s.front.conns.len() < 2 {
        s.front.accept()?;
    }
    s.admit(0, req(0, 0))?; // first use reads into scratch
    s.admit(0, req(1, 0))?; // one shared population
    s.admit(1, req(2, 0))?;
    s.admit(1, req(3, 0))?;
    s.dispatch()?;
    assert_eq!(s.worker.reads.pending(), 2);
    assert_eq!(s.worker.reads.counters.advice_sqes, 1);
    s.front.disconnect(0, &s.shared)?;
    reap_all(&mut s)?;
    s.step_writer()?;
    assert_eq!(s.worker.reads.counters.advice_cqes, 1);
    assert_eq!(s.worker.stats.key_reads, 2);
    assert_eq!(s.front.stats.canceled, 2);
    assert_eq!(s.front.stats.completed, 2);
    drained(&s);
    s.worker.finish(s.front.plan.buffers)?;
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn disconnect_during_each_dependent_read_releases_credits_once() -> Result<()> {
    // The Rust worker sees each dependent CQE. The eBPF worker only
    // regains control when it can start the value read.
    let payload = if cfg!(feature = "ebpf") { 0 } else { 2 };
    for phase in 0..=payload {
        let (_tmp, mut s) = runs(100, &[])?;
        let _client = connect(&s)?;
        s.front.accept()?;
        s.admit(0, req(1, 0))?;
        s.dispatch()?;
        for _ in 0..phase {
            readable(s.worker.reads.fd())?;
            s.dispatch()?;
        }
        assert_eq!(s.worker.reads.pending(), 1);
        s.front.disconnect(0, &s.shared)?;
        reap_all(&mut s)?;
        s.step_writer()?;
        assert_eq!(s.front.stats.canceled, 1);
        assert_eq!(s.worker.stats.file_reads, u64::from(phase == payload));
        assert_eq!(
            s.worker.stats.key_reads,
            u64::from(phase >= 1 || payload == 0)
        );
        assert_eq!(s.worker.io_errors, 0);
        assert!(s.front.conns.is_empty());
        drained(&s);
        s.worker.finish(s.front.plan.buffers)?;
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn index_io_failure_cancels_without_a_false_miss() -> Result<()> {
    let (tmp, mut s) = runs(100, &[])?;
    let _client = connect(&s)?;
    s.front.accept()?;
    fs::OpenOptions::new()
        .write(true)
        .open(tmp.path().join("db"))?
        .set_len(4100)?;
    s.admit(0, req(1, 0))?;
    s.dispatch()?;
    reap_all(&mut s)?;
    s.step_writer()?;
    assert_eq!(s.worker.io_errors, 1);
    // The BPF search ring sees the short page. The shared ring has
    // no value to submit. Rust retries the page remainder on that ring.
    let entries = if cfg!(feature = "ebpf") { 0 } else { 2 };
    assert_eq!(s.worker.reads.counters.file_sqes, entries);
    assert_eq!(s.writers[0].stats.output_calls, 0);
    assert_eq!(s.front.stats.canceled, 1);
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn empty_hits_and_misses_still_overlap_without_buffers() -> Result<()> {
    let (_tmp, mut s) = runs(0, &["--initial-limit", "16"])?;
    let _client = connect(&s)?;
    s.front.accept()?;
    for i in 0..8 {
        s.admit(0, req(i, if i % 2 == 0 { 0 } else { 100 }))?;
    }
    s.dispatch()?;
    assert_eq!(
        s.worker.reads.pending(),
        if cfg!(feature = "ebpf") { 0 } else { 8 }
    );
    reap_all(&mut s)?;
    s.step_writer()?;
    assert_eq!(s.worker.stats.searches, 8);
    assert_eq!(s.worker.stats.tables_visited, 12);
    assert_eq!(s.worker.stats.file_reads, 0);
    assert_eq!(s.worker.reads.allocated(), 0);
    assert_eq!(s.front.stats.completed, 8);
    drained(&s);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn resolved_payloads_wait_without_repeating_the_lookup() -> Result<()> {
    for cancel in [false, true] {
        let (_tmp, mut s) = runs(
            2048,
            &["--buffers", "2", "--depth", "2", "--initial-limit", "8"],
        )?;
        let _clients = [connect(&s)?, connect(&s)?, connect(&s)?];
        s.front.accept()?;
        for i in 0..3 {
            s.admit(i, req(i as u64, 0))?;
        }
        s.dispatch()?;
        reap_all(&mut s)?;
        assert_eq!(s.worker.reads.available(), 0);
        assert_eq!(s.worker.stats.searches, 3);
        assert_eq!(s.worker.stats.file_reads, 2);
        if cancel {
            s.front.disconnect(2, &s.shared)?;
        }
        s.step_writer()?;
        s.dispatch()?;
        reap_all(&mut s)?;
        s.step_writer()?;
        assert_eq!(s.worker.stats.key_reads, 3);
        assert_eq!(s.worker.stats.file_reads, if cancel { 2 } else { 3 });
        assert_eq!(s.front.stats.canceled, u64::from(cancel));
        drained(&s);
        s.worker.finish(2)?;
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn two_get_walkthrough_keeps_independent_searches_in_one_worker() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut cfg = config(&["--initial-limit", "8", "--writers", "1", "--depth", "2"]);
    cfg.dir = tmp.path().join("db");
    lsm::build(lsm::Build {
        file: cfg.dir.clone(),
        records: 4096,
        bytes: 4096,
        tables: 4,
        runs: vec![],
    })?;
    let mut s = stepped(cfg)?;
    let _client = connect(&s)?;
    s.front.accept()?;
    s.admit(0, req(12, 783))?;
    s.admit(0, req(20, 4096))?;
    s.dispatch()?;
    assert_eq!(
        s.worker.reads.pending(),
        if cfg!(feature = "ebpf") { 1 } else { 2 }
    );
    assert_eq!(s.worker.stats.max_searches, 2);
    reap_all(&mut s)?;
    s.step_writer()?;
    drained(&s);
    assert_eq!(s.front.stats.completed, 2);
    assert_eq!(s.worker.stats.tables_visited, 8);
    // 783 lies on page 0 of the fourth table. The absent 4096 probes
    // pages 0, 3 and 4 in all four tables.
    assert_eq!(s.worker.stats.index_pages, 4 + 4 * 3);
    assert_eq!(s.worker.stats.key_reads, 1);
    assert_eq!(s.worker.stats.file_reads, 1);
    let io = &s.worker.reads.counters;
    assert_eq!(io.file_sqes, io.file_cqes);
    if cfg!(feature = "ebpf") {
        assert_eq!(io.file_sqes, 1);
        assert_eq!(io.file_bytes, 4096);
    } else {
        assert!(io.file_sqes >= 18);
        assert_eq!(io.file_bytes, 17 * 4096 + 264);
    }
    s.worker.finish(s.front.plan.buffers)?;
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn invalid_record_after_startup_is_never_a_negative_reply() -> Result<()> {
    use std::os::unix::fs::FileExt;
    let (tmp, mut s) = runs(32, &[])?;
    let _client = connect(&s)?;
    s.front.accept()?;
    // Fault injection into the record kind after validation. Reading the
    // expected number of bytes does not make this a valid tombstone.
    fs::OpenOptions::new()
        .write(true)
        .open(tmp.path().join("db"))?
        .write_all_at(&[9], 8192 + 2)?;
    s.admit(0, req(4, 0))?;
    s.dispatch()?;
    reap_all(&mut s)?;
    s.step_writer()?;
    assert_eq!(s.worker.stats.index_pages, 1);
    assert_eq!(s.worker.stats.key_reads, 1);
    assert_eq!(s.worker.stats.file_reads, 0);
    assert_eq!(s.worker.io_errors, 1);
    assert_eq!(s.front.stats.canceled, 1);
    assert_eq!(s.writers[0].stats.output_calls, 0);
    drained(&s);
    s.worker.finish(s.front.plan.buffers)?;
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn only_exact_eight_byte_keys_match_in_the_hash_control() -> Result<()> {
    let (_tmp, s) = server(0, &["--clients", "1"])?;
    let mut stream = connect(&s)?;
    let worker = std::thread::spawn(move || s.run());
    for len in [1, 7, 8, 9, 256] {
        let id = len as u64;
        stream.write_all(&wire::binary_query(id, 5000, &vec![0; len])?)?;
        let mut frame = [0; HEADER];
        stream.read_exact(&mut frame)?;
        let status = if len == 8 { Status::Hit } else { Status::Miss };
        assert_eq!(frame, wire::header(id, status, 0));
    }
    drop(stream);
    let stats = worker.join().unwrap()?;
    assert_eq!(stats.rx.completed, 5);
    assert_eq!(stats.query.searches, 0);
    assert_eq!(stats.query.io.file_sqes, 0);
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn corrupt_lane_does_not_cancel_the_neighboring_peer() -> Result<()> {
    use std::os::unix::fs::FileExt;
    let (tmp, mut s) = runs(32, &["--initial-limit", "8", "--query-burst", "8"])?;
    let mut failed = connect(&s)?;
    let mut healthy = connect(&s)?;
    s.front.accept()?;
    fs::OpenOptions::new()
        .write(true)
        .open(tmp.path().join("db"))?
        .write_all_at(&[9], 8192 + 2)?;
    s.admit(0, req(11, 0))?;
    s.admit(1, req(22, 2))?;
    s.dispatch()?;
    reap_all(&mut s)?;
    s.step_writer()?;
    let mut header = [0; HEADER];
    assert_eq!(failed.read(&mut header)?, 0);
    healthy.read_exact(&mut header)?;
    assert_eq!(header, wire::header(22, Status::Hit, 32));
    let mut value = [0; 32];
    healthy.read_exact(&mut value)?;
    let mut expected = [0; 32];
    fixture::pattern(2, &mut expected);
    assert_eq!(value, expected);
    assert_eq!(s.worker.stats.max_searches, 2);
    assert_eq!(s.worker.io_errors, 1);
    assert_eq!((s.front.stats.completed, s.front.stats.canceled), (1, 1));
    drained(&s);
    s.worker.finish(s.front.plan.buffers)?;
    Ok(())
}

#[cfg(feature = "ebpf")]
#[test]
#[ignore = "requires io_uring struct_ops and loopback TCP"]
fn partial_group_is_flushed_in_the_same_dispatch_turn() -> Result<()> {
    let (_tmp, mut s) = runs(
        0,
        &[
            "--initial-limit",
            "64",
            "--depth",
            "64",
            "--query-burst",
            "64",
            "--collect-burst",
            "64",
            "--frames-per-write",
            "32",
        ],
    )?;
    let mut client = connect(&s)?;
    s.front.accept()?;
    for i in 0..19 {
        s.admit(0, req(i, i % 8))?;
    }
    s.dispatch()?;
    let stats = serde_json::to_value(&s.worker.stats)?;
    assert_eq!(stats["searches"], 19);
    assert_eq!(stats["max_searches"], 16);
    assert_eq!(stats["bpf_enters"], 2);
    assert_eq!(stats["file_reads"], 0);
    for _ in 0..19 {
        if s.front.admission.outstanding() == 0 {
            break;
        }
        s.step_writer()?;
    }
    for i in 0..19 {
        let mut header = [0; HEADER];
        client.read_exact(&mut header)?;
        assert_eq!(header, wire::header(i, Status::Hit, 0));
    }
    assert_eq!(s.front.stats.completed, 19);
    drained(&s);
    s.worker.finish(s.front.plan.buffers)?;
    Ok(())
}
