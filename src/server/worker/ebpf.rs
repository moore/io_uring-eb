//! Cold tables only. Batch only already admitted work.
//! Each search enter returns a complete set of offsets or terminal answers.
//! Value reads, writer ownership and retirement stay on the common path.
use super::{End, Index, Job, Payload, Record, Status, Worker};
use anyhow::{Context, Result, ensure};
use lsm_reader::Header;
use serde::Serialize;
use std::{
    collections::VecDeque, ffi::c_void, io, os::fd::AsRawFd, ptr::NonNull,
    sync::atomic::Ordering::Acquire,
};

const PROGRAM: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/obj/lookup.bpf.o"));
const LANES: usize = 16;
const HIT: u32 = 3;
const MISS: u32 = 4;
const DELETED: u32 = 5;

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

#[repr(C)]
#[derive(Default)]
struct Counts {
    submits: u32,
    callbacks: u32,
    idle: u32,
}

const _: () = {
    assert!(size_of::<Item>() == 40);
    assert!(size_of::<Counts>() == 12);
};

unsafe extern "C" {
    fn ukv_open(
        program: *const u8,
        bytes: usize,
        fd: i32,
        size: u64,
        tables: u32,
        max_value: u32,
        out: *mut *mut c_void,
    ) -> i32;
    fn ukv_lookup(ring: *mut c_void, items: *mut Item, n: u32, stats: *mut Counts) -> i32;
    fn ukv_close(ring: *mut c_void);
}

struct Driver(NonNull<c_void>);

// SAFETY: exclusive ownership. The query thread attaches and issues all
// batches synchronously. Only teardown can move to the parent after join.
// The C driver keeps no Rust references and has no thread-local state.
unsafe impl Send for Driver {}

impl Drop for Driver {
    fn drop(&mut self) {
        // SAFETY: the one owning handle, with no call in progress.
        unsafe { ukv_close(self.0.as_ptr()) };
    }
}

#[derive(Debug, Default, Serialize)]
pub(super) struct Counters {
    bpf_jit_bytes: u32,
    bpf_enters: u64,
    bpf_submits: u64,
    bpf_callbacks: u64,
    bpf_idle_callbacks: u64,
}

pub(in crate::server) struct Runs {
    file: Header,
    driver: Option<Driver>,
    jobs: VecDeque<Job>,
    pub(super) ready: VecDeque<(Job, Payload)>,
}

impl Counters {
    pub(super) fn merge(&mut self, other: &Self) {
        self.bpf_jit_bytes += other.bpf_jit_bytes;
        self.bpf_enters += other.bpf_enters;
        self.bpf_submits += other.bpf_submits;
        self.bpf_callbacks += other.bpf_callbacks;
        self.bpf_idle_callbacks += other.bpf_idle_callbacks;
    }
}

impl Runs {
    pub(super) fn fresh(&self) -> Self {
        // Attach a private struct_ops program and ring on the issuing thread.
        Self::new(self.file)
    }

    pub(super) fn new(file: Header) -> Self {
        Self {
            file,
            driver: None,
            jobs: VecDeque::with_capacity(LANES),
            ready: VecDeque::new(),
        }
    }

    pub(super) fn reserved(&self) -> usize {
        // A staged search can turn into a value read at the next flush.
        self.jobs.len() + self.ready.len()
    }

    pub(super) fn drained(&self) -> bool {
        self.reserved() == 0
    }

    pub(super) fn stage(&mut self, job: Job) -> bool {
        self.jobs.push_back(job);
        self.jobs.len() == LANES
    }
}

impl Worker {
    pub(in crate::server) fn attach(&mut self) -> Result<()> {
        let Index::Cold(runs) = &mut self.index else {
            return Ok(());
        };
        let h = runs.file;
        let mut handle = std::ptr::null_mut();
        // SAFETY: the embedded object is static. Registration takes its own
        // file reference. On failure the C side releases partial state.
        let size = unsafe {
            ukv_open(
                PROGRAM.as_ptr(),
                PROGRAM.len(),
                self.reads.snapshot().as_raw_fd(),
                h.size,
                h.tables,
                h.max_value,
                &mut handle,
            )
        };
        if size < 0 {
            return Err(io::Error::from_raw_os_error(-size))
                .context("load io_uring struct_ops and register file");
        }
        runs.driver = Some(Driver(NonNull::new(handle).context("missing eBPF ring")?));
        self.stats.bpf.bpf_jit_bytes = size as u32;
        Ok(())
    }

    pub(super) fn flush_search(&mut self) -> Result<()> {
        let Index::Cold(runs) = &mut self.index else {
            return Ok(());
        };
        let n = runs.jobs.len();
        if n == 0 {
            return Ok(());
        }
        ensure!(n <= LANES, "oversized search batch");
        let driver = runs.driver.as_mut().context("missing eBPF program")?;
        let mut items = [Item::default(); LANES];
        for (it, job) in items.iter_mut().zip(&runs.jobs) {
            let key = job.key.bytes();
            it.key = key.as_ptr();
            it.key_len = key.len() as u32;
        }
        let mut batch = Counts::default();
        // SAFETY: jobs and their keys stay alive and immobile until return.
        // The bridge copies them into the shared region, writes the first n
        // results, and never gives the kernel a pointer into these arrays.
        let rc = unsafe { ukv_lookup(driver.0.as_ptr(), items.as_mut_ptr(), n as u32, &mut batch) };
        if rc < 0 {
            return Err(io::Error::from_raw_os_error(-rc)).context("execute eBPF batch");
        }
        let counters = &mut self.stats.bpf;
        counters.bpf_enters += 1;
        counters.bpf_submits += u64::from(batch.submits);
        counters.bpf_callbacks += u64::from(batch.callbacks);
        counters.bpf_idle_callbacks += u64::from(batch.idle);
        self.stats.searches += n as u64;
        self.stats.max_searches = self.stats.max_searches.max(n);
        for item in &items[..n] {
            let Index::Cold(runs) = &mut self.index else {
                unreachable!()
            };
            let job = runs.jobs.pop_front().unwrap();
            self.stats.index_pages += u64::from(item.pages);
            self.stats.key_reads += u64::from(item.keys);
            self.stats.tables_visited += u64::from(item.tables);
            self.stats.tombstones += u64::from(item.op == DELETED);
            let outcome = if job.peer.closed.load(Acquire) {
                End::Disconnected
            } else {
                match item.op {
                    HIT if item.len == 0 => End::Empty(Status::Hit),
                    HIT if item.len <= runs.file.max_value
                        && item.offset <= runs.file.size
                        && u64::from(item.len) <= runs.file.size - item.offset =>
                    {
                        runs.ready.push_back((
                            job,
                            Payload::Read(Record {
                                offset: item.offset,
                                len: item.len,
                            }),
                        ));
                        continue;
                    }
                    MISS | DELETED => End::Empty(Status::Miss),
                    // CORRUPT and IO_ERROR cancel this peer. Other lanes
                    // still reach the normal writer and receipt path.
                    _ => End::Failed,
                }
            };
            self.answer(job, outcome)?;
        }
        self.start_ready(false)
    }
}
