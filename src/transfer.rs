//! Exactly one batch per active slot. A partial link is reconciled only after
//! every completion (including -ECANCELED) is present, in submission order.
use std::{
    collections::VecDeque,
    io,
    os::fd::{AsRawFd, RawFd},
};

use anyhow::{Context, Result, ensure};
use io_uring::{IoUring, opcode, squeue, types::Fd};

use crate::{fixture::Snapshot, wire::HEADER};

mod control;
pub use control::Options;
use control::{Control, Executor, Path};

pub struct Pipe {
    read: io::PipeReader,
    write: io::PipeWriter,
    pub capacity: u32,
}

impl Pipe {
    pub fn new() -> io::Result<Self> {
        let (read, write) = io::pipe()?;
        // SAFETY: query on an open pipe. No pointer argument.
        let capacity = unsafe { libc::fcntl(read.as_raw_fd(), libc::F_GETPIPE_SZ) };
        if capacity < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            read,
            write,
            capacity: capacity as u32,
        })
    }

    pub fn empty(&self) -> io::Result<bool> {
        let mut n: libc::c_int = 0;
        // SAFETY: FIONREAD writes one int into a live local.
        if unsafe { libc::ioctl(self.read.as_raw_fd(), libc::FIONREAD, &mut n) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(n == 0)
    }
}

#[derive(Default, Debug)]
pub struct Progress {
    pub header: u32,
    pub buffered: u32,
    pub sent: u32,
}

const FILL: usize = 0;
const SEND: usize = 1;
const DRAIN: usize = 2;

#[derive(Clone, Copy, Default)]
pub struct Batch {
    wanted: [u32; 3],
    results: [Option<i32>; 3],
    pending: u8,
}

impl Batch {
    pub fn reads_file(&self) -> bool {
        self.wanted[FILL] > 0
    }

    // Called after all the requests in this batch have completed. A broken
    // link cancels successors, which must not be counted as transferring bytes.
    pub fn apply(self, state: &mut Progress) -> io::Result<bool> {
        let mut broken = false;
        let mut wait_writable = false;
        for (op, wanted) in self.wanted.into_iter().enumerate() {
            if wanted == 0 {
                continue;
            }
            let n = self.results[op].expect("missing completion");
            if broken && n == -libc::ECANCELED {
                continue;
            }
            if broken || n == 0 || n > wanted as i32 {
                return Err(io::Error::other(
                    "broken chain, EOF or impossible transfer length",
                ));
            }
            if n == -libc::EAGAIN && op != FILL {
                wait_writable = true;
                broken = true;
                continue;
            }
            if n < 0 {
                return Err(io::Error::from_raw_os_error(-n));
            }
            let n = n as u32;
            broken = n < wanted;
            match op {
                FILL => state.buffered += n,
                SEND => {
                    // A contiguous send or writev may stop before, at, or
                    // after the boundary between the header and the body.
                    let h = n.min(HEADER as u32 - state.header);
                    state.header += h;
                    let payload = n - h;
                    if payload > state.buffered {
                        return Err(io::Error::other("send exceeds available payload"));
                    }
                    state.buffered -= payload;
                    state.sent += payload;
                }
                DRAIN => {
                    state.buffered -= n;
                    state.sent += n;
                }
                _ => unreachable!(),
            }
        }
        Ok(wait_writable)
    }
}

pub struct Ring {
    inner: IoUring,
    // Fixed backing allocation. A slot can't be written again until reaped.
    headers: Box<[[u8; HEADER]]>,
    batches: Vec<Batch>,
    control: Control,
    local: VecDeque<usize>,
    // Reused by the opt-in server groups. These entries are independent.
    reads: Vec<squeue::Entry>,
    pub counters: Counters,
    #[cfg(test)]
    pub gate: Option<(u64, io::PipeReader)>,
}

#[derive(Clone, Copy, Default)]
pub struct FileRead {
    pub slot: usize,
    pub offset: u64,
    pub len: u32,
}

#[derive(Default, serde::Serialize)]
pub struct Counters {
    sqes: u64,
    cqes: u64,
    pushes: u64,
    enters: u64,
    direct_batches: u64,
}

impl Drop for Ring {
    fn drop(&mut self) {
        // Fatal error / unwind only. A ring close may finish asynchronously.
        // Never free memory still referenced by SEND, even on this path.
        if self.batches.iter().any(|batch| batch.pending != 0) {
            Box::leak(std::mem::take(&mut self.headers));
            // A pending READ or SEND can still refer to a slot buffer.
            std::mem::forget(std::mem::take(&mut self.control.frames));
        }
    }
}

impl Ring {
    pub fn new(
        slots: usize,
        opts: Options,
        db: &Snapshot,
        budget: usize,
        linked: bool,
    ) -> Result<Self> {
        let control = Control::new(opts, slots, db, budget, linked)?;
        let inner = IoUring::new((slots * 4) as u32)
            .context("io_uring_setup failed (check kernel and sandbox policy)")?;
        Ok(Self {
            inner,
            headers: vec![[0; HEADER]; slots].into_boxed_slice(),
            batches: vec![Batch::default(); slots],
            control,
            local: VecDeque::with_capacity(slots),
            reads: Vec::with_capacity(if opts.buffered_ring_reads() {
                slots.min(32)
            } else {
                0
            }),
            counters: Counters::default(),
            #[cfg(test)]
            gate: None,
        })
    }

    pub fn fd(&self) -> RawFd {
        self.inner.as_raw_fd()
    }

    pub fn busy(&self, slot: usize) -> bool {
        self.batches[slot].pending != 0
    }

    pub fn start(&mut self, slot: usize, header: [u8; HEADER]) {
        assert!(!self.busy(slot));
        self.headers[slot] = header;
        if self.control.options.transfer == Path::Buffer {
            self.control.frames[slot][..HEADER].copy_from_slice(&header);
        }
    }

    pub fn has_local_completions(&self) -> bool {
        !self.local.is_empty()
    }

    fn post_local(&mut self, slot: usize, mut done: Batch) {
        assert!(!self.busy(slot));
        done.pending = 1;
        self.batches[slot] = done;
        self.local.push_back(slot);
        self.counters.direct_batches += 1;
    }

    pub fn last_direct(&mut self, slot: usize) -> Batch {
        assert_eq!(self.local.pop_back(), Some(slot));
        self.batches[slot].pending = 0;
        self.batches[slot]
    }

    pub fn frame(&self, slot: usize, len: usize) -> &[u8] {
        assert!(!self.busy(slot));
        &self.control.frames[slot][..len]
    }

    pub fn sent(&mut self, slot: usize, wanted: u32, sent: u32) {
        assert!(sent > 0 && sent <= wanted);
        let mut done = Batch::default();
        done.wanted[SEND] = wanted;
        done.results[SEND] = Some(sent as i32);
        self.post_local(slot, done);
    }

    /// A fill alone, a linked fill/header/drain, or the remaining output.
    pub fn submit_batch(&mut self, slot: usize, io: Transfer<'_>) -> Result<()> {
        assert!(!self.busy(slot));
        let opts = self.control.options;
        let executor = if io.fill > 0 {
            opts.read_mode
        } else {
            opts.write_mode
        };
        let header = &self.headers[slot][io.progress.header as usize..];
        if executor == Executor::Direct {
            // Hold the same slot until the next completion pass, even when
            // the syscall already finished on the reactor thread.
            let done = self.control.direct(slot, header, &io);
            self.post_local(slot, done);
            return Ok(());
        }
        let mut batch = Batch::default();
        let mut entries = std::array::from_fn::<_, 4, _>(|_| opcode::Nop::new().build());
        let mut push = |op: usize, len: u32, entry: squeue::Entry| {
            if op < 3 {
                batch.wanted[op] = len;
            }
            let i = batch.pending as usize;
            if i > 0 {
                entries[i - 1] = entries[i - 1].clone().flags(squeue::Flags::IO_LINK);
            }
            let flags = if executor == Executor::Worker {
                squeue::Flags::ASYNC
            } else {
                squeue::Flags::empty()
            };
            entries[i] = entry.flags(flags).user_data((slot * 4 + op) as u64);
            batch.pending += 1;
        };
        if io.fill > 0 {
            #[cfg(test)]
            if let Some((offset, fd)) = &self.gate
                && io.offset == *offset
            {
                push(
                    3,
                    0,
                    opcode::PollAdd::new(Fd(fd.as_raw_fd()), libc::POLLIN as u32).build(),
                );
            }
            let entry = if opts.transfer == Path::Splice {
                opcode::Splice::new(
                    Fd(io.file),
                    io.offset as i64,
                    Fd(io.pipe.unwrap().write.as_raw_fd()),
                    -1,
                    io.fill,
                )
                .build()
            } else {
                let dst = &mut self.control.frames[slot][HEADER + io.progress.sent as usize..]
                    [..io.fill as usize];
                opcode::Read::new(Fd(io.file), dst.as_mut_ptr(), io.fill)
                    .offset(io.offset)
                    .build()
            };
            push(FILL, io.fill, entry);
        }
        if io.output {
            let body = io.progress.buffered + io.fill;
            if opts.transfer == Path::Buffer {
                let start = (io.progress.header + io.progress.sent) as usize;
                let bytes = &self.control.frames[slot][start..][..header.len() + body as usize];
                push(
                    SEND,
                    bytes.len() as u32,
                    opcode::Send::new(Fd(io.socket), bytes.as_ptr(), bytes.len() as u32)
                        .flags(libc::MSG_NOSIGNAL | libc::MSG_WAITALL)
                        .build(),
                );
            } else if !header.is_empty() {
                let flags = libc::MSG_NOSIGNAL
                    | libc::MSG_WAITALL
                    | if body > 0 { libc::MSG_MORE } else { 0 };
                push(
                    SEND,
                    header.len() as u32,
                    opcode::Send::new(Fd(io.socket), header.as_ptr(), header.len() as u32)
                        .flags(flags)
                        .build(),
                );
            }
            if body > 0 && opts.transfer == Path::Split {
                let bytes = &self.control.frames[slot][HEADER + io.progress.sent as usize..]
                    [..body as usize];
                push(
                    DRAIN,
                    body,
                    opcode::Send::new(Fd(io.socket), bytes.as_ptr(), body)
                        .flags(libc::MSG_NOSIGNAL | libc::MSG_WAITALL)
                        .build(),
                );
            } else if body > 0 && opts.transfer == Path::Splice {
                let pipe = io.pipe.unwrap();
                push(
                    DRAIN,
                    body,
                    opcode::Splice::new(Fd(pipe.read.as_raw_fd()), -1, Fd(io.socket), -1, body)
                        .flags(libc::SPLICE_F_NONBLOCK)
                        .build(),
                );
            }
        }
        assert!(batch.pending > 0);
        self.batches[slot] = batch;
        self.push(&entries[..batch.pending as usize])
    }

    /// First chunks of several buffered GETs. Publish together, but never
    /// link two GETs or wait for another slot's completion to recycle a slot.
    pub fn submit_reads(&mut self, file: RawFd, reads: &[FileRead]) -> Result<()> {
        assert!(self.control.options.buffered_ring_reads());
        let mut entries = std::mem::take(&mut self.reads);
        entries.clear();
        entries.reserve(reads.len());
        for &FileRead { slot, offset, len } in reads {
            assert!(len > 0 && !self.busy(slot));
            let mut batch = Batch {
                pending: 1,
                ..Batch::default()
            };
            batch.wanted[FILL] = len;
            #[cfg(test)]
            if let Some((blocked, fd)) = &self.gate
                && offset == *blocked
            {
                entries.push(
                    opcode::PollAdd::new(Fd(fd.as_raw_fd()), libc::POLLIN as u32)
                        .build()
                        .flags(squeue::Flags::IO_LINK)
                        .user_data((slot * 4 + 3) as u64),
                );
                batch.pending += 1;
            }
            let dst = &mut self.control.frames[slot][HEADER..HEADER + len as usize];
            entries.push(
                opcode::Read::new(Fd(file), dst.as_mut_ptr(), len)
                    .offset(offset)
                    .build()
                    .user_data((slot * 4 + FILL) as u64),
            );
            self.batches[slot] = batch;
        }
        let result = self.push(&entries);
        self.reads = entries;
        result
    }

    fn push(&mut self, entries: &[squeue::Entry]) -> Result<()> {
        self.counters.pushes += 1;
        self.counters.sqes += entries.len() as u64;
        // SAFETY: file, socket and pipe are retained until each slot retires.
        // READ and SEND point into stable per-slot allocations. busy() prevents
        // access (including resizing or freeing) until the last CQE is reaped.
        unsafe { self.inner.submission().push_multiple(entries) }
            .context("submission queue capacity invariant")?;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        while !self.inner.submission().is_empty() {
            self.counters.enters += 1;
            match self.inner.submit() {
                Ok(0) => anyhow::bail!("io_uring_enter made no progress"),
                Ok(_) => (),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e).context("io_uring_enter"),
            }
        }
        Ok(())
    }

    pub fn reap(&mut self) -> Result<Option<(usize, Batch)>> {
        if let Some(slot) = self.local.pop_front() {
            self.batches[slot].pending = 0;
            return Ok(Some((slot, self.batches[slot])));
        }
        let mut cq = self.inner.completion();
        ensure!(cq.overflow() == 0, "completion queue overflow");
        for cqe in &mut cq {
            self.counters.cqes += 1;
            let token = cqe.user_data() as usize;
            let (slot, op) = (token / 4, token % 4);
            let batch = &mut self.batches[slot];
            if op < 3 {
                ensure!(
                    batch.wanted[op] != 0 && batch.results[op].is_none(),
                    "stray completion"
                );
                batch.results[op] = Some(cqe.result());
            }
            batch.pending -= 1;
            if batch.pending == 0 {
                return Ok(Some((slot, *batch)));
            }
        }
        Ok(None)
    }
}

pub struct Transfer<'a> {
    pub file: RawFd,
    pub socket: RawFd,
    pub pipe: Option<&'a Pipe>,
    pub offset: u64,
    pub fill: u32,
    pub output: bool,
    pub progress: &'a Progress,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(wanted: [u32; 3], results: [i32; 3]) -> Batch {
        Batch {
            wanted,
            results: results.map(Some),
            pending: 0,
        }
    }

    #[test]
    fn partial_links_preserve_every_offset() -> io::Result<()> {
        let mut p = Progress::default();
        let canceled = -libc::ECANCELED;
        batch([32, 13, 32], [19, canceled, canceled]).apply(&mut p)?;
        assert_eq!((p.buffered, p.header, p.sent), (19, 0, 0));
        batch([0, 13, 19], [0, 5, canceled]).apply(&mut p)?;
        assert_eq!((p.buffered, p.header, p.sent), (19, 5, 0));
        batch([0, 8, 19], [0, 8, 7]).apply(&mut p)?;
        assert_eq!((p.buffered, p.header, p.sent), (12, 13, 7));
        assert!(batch([0, 0, 12], [0, 0, -libc::EAGAIN]).apply(&mut p)?);
        batch([0, 0, 12], [0, 0, 12]).apply(&mut p)?;
        assert_eq!((p.buffered, p.header, p.sent), (0, 13, 19));
        Ok(())
    }

    #[test]
    fn contiguous_sends_resume_inside_header_and_body() -> io::Result<()> {
        let mut p = Progress {
            buffered: 17,
            ..Default::default()
        };
        for (remaining, got, h, sent) in [(30, 7, 7, 0), (23, 8, 13, 2), (15, 15, 13, 17)] {
            batch([0, remaining, 0], [0, got, 0]).apply(&mut p)?;
            assert_eq!((p.header, p.sent, p.buffered), (h, sent, 17 - sent));
        }
        assert!(batch([0, 1, 0], [0, 1, 0]).apply(&mut p).is_err());
        Ok(())
    }

    #[test]
    fn unexpected_eof_and_errors_never_count_as_completed() {
        for n in [0, -libc::EIO, -libc::ECANCELED, 17] {
            let mut p = Progress::default();
            assert!(batch([16, 0, 0], [n, 0, 0]).apply(&mut p).is_err());
            assert_eq!(p.buffered, 0);
        }
    }
}
