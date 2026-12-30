//! Guest-only adapter. A batch never waits for another client to fill a lane.
//! A call drains its own search CQEs, then normal payload I/O and writers resume.
use super::*;

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct Item {
    key: *const u8,
    offset: u64,
    key_len: u32,
    op: u32,
    len: u32,
    pages: u32,
    keys: u32,
    tables: u32,
}
const _: () = assert!(size_of::<Item>() == 40);

unsafe extern "C" {
    fn fixture_open(fd: i32, size: u64, tables: u32, max_value: u32) -> u32;
    fn fixture_run(items: *mut Item, n: u32) -> u32;
    fn wide_open(fd: i32, size: u64, tables: u32, max_value: u32) -> u32;
    fn wide_run(items: *mut Item, n: u32) -> u32;
    fn group_open(fd: i32, size: u64, tables: u32, max_value: u32) -> u32;
    fn group_run(items: *mut Item, n: u32) -> u32;
}

#[derive(Default)]
pub(super) struct Batch {
    pub(super) jobs: VecDeque<Job>,
    pub(super) limit: usize,
    run: Option<unsafe extern "C" fn(*mut Item, u32) -> u32>,
}

impl Worker {
    pub(in crate::server) fn open_bpf(&mut self) -> Result<()> {
        let Ok(mode) = std::env::var("UKV_LOOKUP") else {
            return Ok(());
        };
        let Index::Lsm(runs) = &self.index else {
            anyhow::bail!("expected LSM")
        };
        let h = runs.file;
        let open = if mode == "fixture" {
            self.bpf.limit = 2;
            self.bpf.run = Some(fixture_run);
            fixture_open
        } else if matches!(mode.as_str(), "group" | "checkpoint") {
            self.bpf.limit = 16;
            self.bpf.run = Some(group_run);
            group_open
        } else {
            self.bpf.run = Some(wide_run);
            self.bpf.limit = mode.parse()?;
            ensure!((1..=16).contains(&self.bpf.limit), "invalid batch size");
            wide_open
        };
        self.bpf.jobs.reserve(self.bpf.limit);
        // SAFETY: exactly one worker per process. It owns this fd through drain.
        self.stats.bpf_jit_bytes =
            unsafe { open(self.reads.snapshot_fd(), h.size, h.tables, h.max_value) };
        ensure!(self.stats.bpf_jit_bytes > 0, "BPF not JIT compiled");
        Ok(())
    }

    pub(super) fn flush_bpf(&mut self) -> Result<()> {
        let n = self.bpf.jobs.len();
        ensure!(n > 0 && n <= self.bpf.limit, "bad batch");
        let mut items = [Item::default(); 16];
        for (it, job) in items.iter_mut().zip(&self.bpf.jobs) {
            let key = job.key.bytes();
            it.key = key.as_ptr();
            it.key_len = key.len() as u32;
        }
        let run = self.bpf.run.expect("BPF program selected at startup");
        // SAFETY: the synchronous bridge copies all keys before entering the
        // ring and only writes the first n items. The deque is stable throughout.
        self.stats.bpf_submits += u64::from(unsafe { run(items.as_mut_ptr(), n as u32) });
        self.stats.searches += n as u64;
        self.stats.bpf_enters += 1;
        self.stats.max_searches = self.stats.max_searches.max(n);
        for it in &items[..n] {
            let job = self.bpf.jobs.pop_front().unwrap();
            self.stats.index_pages += u64::from(it.pages);
            self.stats.key_reads += u64::from(it.keys);
            self.stats.tables_visited += u64::from(it.tables);
            self.stats.tombstones += u64::from(it.op == 5);
            let frame = if job.peer.closed.load(Acquire) {
                Frame::Canceled
            } else if it.op == 3 && it.len != 0 {
                let Index::Lsm(runs) = &mut self.index else {
                    unreachable!()
                };
                ensure!(
                    it.len <= runs.file.max_value
                        && it.offset <= runs.file.size
                        && u64::from(it.len) <= runs.file.size - it.offset,
                    "invalid payload"
                );
                runs.ready.push_back((
                    job,
                    Record {
                        offset: it.offset,
                        len: it.len,
                    },
                ));
                continue;
            } else {
                let status = match it.op {
                    3 => Status::Hit,
                    4 | 5 => Status::Miss,
                    _ => anyhow::bail!("BPF lookup failed"),
                };
                Frame::Empty(wire::header(job.id, status, 0))
            };
            self.publish(Reply {
                peer: job.peer,
                frame,
            })?;
        }
        self.start_ready(false)
    }
}
