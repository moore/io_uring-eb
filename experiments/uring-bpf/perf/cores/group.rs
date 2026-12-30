// The same grouped BPF bridge and Item ABI as the TCP server. The caller
// materializes the same owned Jobs for all engines before the counters start.
pub(super) fn replay_open(fd: i32, h: lsm_reader::Header) -> u32 {
    // SAFETY: one process owns the file and the bridge for the entire replay.
    unsafe { group_open(fd, h.size, h.tables, h.max_value) }
}

pub(super) fn replay(
    jobs: &mut std::vec::IntoIter<Job>,
    answers: &mut [u64],
    width: usize,
    stats: &mut Stats,
) -> Result<()> {
    let mut items = [Item::default(); 16];
    let batch = &jobs.as_slice()[..width];
    for (it, job) in items.iter_mut().zip(batch) {
        it.key = job.key.bytes().as_ptr();
        it.key_len = job.key.bytes().len() as u32;
    }
    // SAFETY: the synchronous bridge returns before any Job is dropped.
    stats.bpf_submits += unsafe { group_run(items.as_mut_ptr(), width as u32) } as u64;
    stats.bpf_enters += 1;
    for it in &items[..width] {
        let job = jobs.next().unwrap();
        answers[job.id as usize] = match it.op {
            3 if it.len == 4096 => it.offset,
            4 => 0,
            _ => anyhow::bail!("unexpected kernel lookup result"),
        };
        stats.searches += 1;
        stats.index_pages += it.pages as u64;
        stats.key_reads += it.keys as u64;
        stats.tables_visited += it.tables as u64;
    }
    Ok(())
}
