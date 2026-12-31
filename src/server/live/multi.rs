//! Stepped query and writer turns make completion order independent of the disk.
use super::*;

fn two_queries(buffers: usize, depth: usize) -> Result<(tempfile::TempDir, Server)> {
    server(
        64,
        &[
            "--queries",
            "2",
            "--writers",
            "1",
            "--buffers",
            &buffers.to_string(),
            "--depth",
            &depth.to_string(),
            "--per-connection",
            &(buffers / 4).to_string(),
            "--fixed-limit",
            "6",
            "--frames-per-write",
            "1",
        ],
    )
}

fn hit(peer: &mut TcpStream, id: u64, key: u64) -> Result<()> {
    let mut frame = [0; HEADER + 64];
    peer.read_exact(&mut frame)?;
    assert_eq!(frame[..HEADER], wire::header(id, Status::Hit, 64));
    let mut expected = [0; 64];
    fixture::pattern(key, &mut expected);
    assert_eq!(frame[HEADER..], expected);
    Ok(())
}

fn blocked(s: &Server, counts: [usize; 2]) {
    for (q, n) in s.shared.queries.iter().zip(counts) {
        assert_eq!(q.blocked_buffers.load(Acquire), n);
    }
    assert_eq!(
        s.shared.blocked_buffers.load(Acquire),
        counts.iter().sum::<usize>()
    );
}

fn finish(s: &mut Server) -> Result<()> {
    drained(s);
    for (i, q) in s.shared.queries.iter().enumerate() {
        assert_eq!(q.published.load(Acquire), s.front.route.admitted[i]);
    }
    let open: Vec<_> = s.front.conns.iter().map(|(id, _)| id).collect();
    for id in open {
        s.front.disconnect(id, &s.shared)?;
    }
    assert!(s.front.route.drained());
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn out_of_order_hits_keep_frame_boundaries_and_return_to_their_own_pools() -> Result<()> {
    let (_tmp, mut s) = two_queries(8, 2)?;
    let mut peer = connect(&s)?;
    s.front.accept()?;
    s.admit(0, req(11, 1))?;
    let first = s.workers.iter().position(|w| !w.jobs.is_empty()).unwrap();
    let second = 1 - first;
    s.admit(0, req(12, 2))?;
    assert_eq!(s.front.route.admitted, [1, 1]);
    s.dispatch()?;

    // Retire only the second read, then send a real prefix and simulate
    // EAGAIN before collecting the first read on this same connection.
    let worker = &mut s.workers[second];
    while worker.reads.pending() != 0 {
        readable(worker.reads.fd())?;
        worker.turn(&s.shared)?;
    }
    s.writers[0].collect(&s.shared)?;
    let Frame::Value(data, origin) = &s.writers[0].outputs[0].ready[0].frame else {
        panic!("expected the second hit");
    };
    assert_eq!(*origin, second);
    (&s.front.conns[0].peer.stream).write_all(&data[..HEADER + 3])?;
    s.writers[0].written(0, HEADER + 3)?;
    s.block_writer(0)?;
    assert_eq!(s.shared.queries[second].blocked_buffers.load(Acquire), 1);
    reap_all(&mut s)?;
    blocked(&s, [1, 1]);
    assert!(s.writers[0].active.is_empty());
    s.admit(0, req(13, 0))?;
    assert_eq!(s.front.stats.rejected_blocked, 1);

    s.writers[0].unblock(0, &s.shared)?;
    blocked(&s, [0, 0]);
    s.write_ready(0)?;
    hit(&mut peer, 12, 2)?;
    assert_eq!(s.front.conns[0].outstanding, 1);
    assert_eq!(s.workers[second].reads.in_use(), 0);
    assert_eq!(s.workers[first].reads.in_use(), 1);
    s.write_ready(0)?;
    hit(&mut peer, 11, 1)?;
    finish(&mut s)
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn disconnect_cancels_held_inflight_and_blocked_hits_across_workers() -> Result<()> {
    let (_tmp, mut s) = two_queries(24, 2)?;
    let _closing = connect(&s)?;
    let _other = connect(&s)?;
    s.front.accept()?;
    for id in 0..2 {
        s.admit(0, req(id, 2))?;
    }
    s.dispatch()?;
    reap_all(&mut s)?;
    for id in 2..6 {
        s.admit(0, req(id, 2))?;
    }
    s.dispatch()?;
    s.block_writer(0)?;
    blocked(&s, [1, 1]);
    for w in &s.workers {
        assert_eq!((w.reads.pending(), w.held.len()), (1, 1));
    }
    s.admit(1, req(6, 1))?;
    assert_eq!(s.front.stats.rejected_global, 1);
    s.front.disconnect(0, &s.shared)?;
    for q in &s.shared.queries {
        assert!(q.cancel_pending.load(Acquire));
    }
    reap_all(&mut s)?;
    s.settle()?;
    assert_eq!(s.front.stats.canceled, 4);
    assert_eq!(s.front.conns[0].outstanding, 2);
    blocked(&s, [1, 1]);
    // The two writer receipts still own the old connection ID.
    let _third = connect(&s)?;
    s.front.accept()?;
    assert!(s.front.conns.contains(2));
    s.writers[0].unblock(0, &s.shared)?;
    s.step_writer()?;
    assert_eq!(s.front.stats.canceled, 6);
    assert!(!s.front.conns.contains(0));
    drained(&s);

    let mut replacement = connect(&s)?;
    s.front.accept()?;
    s.admit(0, req(7, 3))?;
    s.dispatch()?;
    reap_all(&mut s)?;
    s.step_writer()?;
    hit(&mut replacement, 7, 3)?;
    finish(&mut s)
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn full_pools_stop_and_resume_admission_independently() -> Result<()> {
    let (_tmp, mut s) = two_queries(4, 4)?;
    let mut peers = (0..5).map(|_| connect(&s)).collect::<Result<Vec<_>>>()?;
    s.front.accept()?;
    for id in 0..4 {
        s.admit(id, req(id as u64, 1))?;
    }
    s.dispatch()?;
    reap_all(&mut s)?;
    let mut origins = [Vec::new(), Vec::new()];
    for id in 0..4 {
        let Frame::Value(_, origin) = &s.writers[0].outputs[id].ready[0].frame else {
            panic!("expected a payload");
        };
        origins[*origin].push(id);
    }
    let [slow, fast] = origins;
    assert_eq!((slow.len(), fast.len()), (2, 2));
    for &id in &slow {
        s.block_writer(id)?;
    }
    blocked(&s, [2, 0]);
    s.step_writer()?;
    for &id in &fast {
        hit(&mut peers[id], id as u64, 1)?;
        s.admit(id, req(10 + id as u64, 2))?;
    }
    // The second GET must still use worker 1 despite its longer queue.
    assert!(s.workers[0].jobs.is_empty());
    assert_eq!(s.workers[1].jobs.len(), 2);
    s.dispatch()?;
    reap_all(&mut s)?;
    for &id in &fast {
        s.block_writer(id)?;
    }
    blocked(&s, [2, 2]);
    s.admit(4, req(20, 3))?;
    assert_eq!(s.front.stats.rejected_blocked, 1);
    assert_eq!(s.front.conns[4].outstanding, 0);

    s.writers[0].unblock(slow[0], &s.shared)?;
    s.write_ready(slow[0])?;
    hit(&mut peers[slow[0]], slow[0] as u64, 1)?;
    blocked(&s, [1, 2]);
    s.admit(4, req(21, 3))?;
    assert_eq!(s.workers[0].jobs.len(), 1);
    s.dispatch()?;
    reap_all(&mut s)?;
    s.writers[0].unblock(slow[1], &s.shared)?;
    for &id in &fast {
        s.writers[0].unblock(id, &s.shared)?;
    }
    s.step_writer()?;
    hit(&mut peers[4], 21, 3)?;
    hit(&mut peers[slow[1]], slow[1] as u64, 1)?;
    for id in fast {
        hit(&mut peers[id], 10 + id as u64, 2)?;
    }
    finish(&mut s)
}
