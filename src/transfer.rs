//! One file ring for lookup scratch reads and final payloads. Only the
//! latter borrow from the response pool until the last socket write.
use std::{
    fs::File,
    io,
    os::fd::{AsFd, AsRawFd, BorrowedFd},
};

use anyhow::{Context, Result, ensure};
use io_uring::{IoUring, opcode, types::Fixed};
use slab::Slab;

use crate::{
    fixture::Record,
    wire::{self, HEADER, Status},
};

struct Read<T> {
    conn: T,
    frame: Vec<u8>,
    offset: u64,
    filled: usize,
}

enum Pending<T> {
    Read(Read<T>),
    #[cfg(not(feature = "ebpf"))]
    Advice(T),
}

impl<T> Read<T> {
    fn advance(&mut self, result: i32) -> io::Result<bool> {
        if result == -libc::EINTR {
            return Ok(false);
        }
        if result < 0 {
            return Err(io::Error::from_raw_os_error(-result));
        }
        if result == 0 || result as usize > self.frame.len() - self.filled {
            return Err(io::Error::other("unexpected snapshot read length"));
        }
        self.filled += result as usize;
        self.offset += result as u64;
        Ok(self.filled == self.frame.len())
    }
}

pub struct Completion<T = usize> {
    pub conn: T,
    pub frame: Vec<u8>,
    pub result: io::Result<()>,
}

/// Each read carries its connection handle through the kernel completion.
/// The handle can keep the socket alive across a concurrent disconnect.
pub struct Reads<T = usize> {
    ring: IoUring,
    #[cfg(feature = "ebpf")]
    file: File,
    depth: usize,
    pending: Slab<Pending<T>>,
    pool: Pool,
    pub counters: Counters,
}

#[derive(Default, Debug, serde::Serialize)]
pub struct Counters {
    pub file_sqes: u64,
    pub file_enters: u64,
    pub file_cqes: u64,
    pub file_bytes: u64,
    pub advice_sqes: u64,
    pub advice_cqes: u64,
}

// A credit may be unallocated, free, in the ring or owned by a writer.
// Only the query worker allocates frames, and it always reuses one first.
struct Pool {
    free: Vec<Vec<u8>>,
    frame_size: usize,
    unallocated: usize,
    capacity: usize,
}

impl Pool {
    fn new(capacity: usize, initial: usize, frame_size: usize) -> Self {
        assert!(initial <= capacity);
        let mut free = Vec::with_capacity(capacity);
        free.resize_with(initial, || vec![0; frame_size]);
        Self {
            free,
            frame_size,
            capacity,
            unallocated: capacity - initial,
        }
    }

    fn available(&self) -> usize {
        self.free.len() + self.unallocated
    }

    fn take(&mut self) -> Vec<u8> {
        self.free.pop().unwrap_or_else(|| {
            assert!(self.unallocated > 0);
            self.unallocated -= 1;
            vec![0; self.frame_size]
        })
    }

    fn recycle(&mut self, frame: Vec<u8>) {
        debug_assert_eq!(frame.capacity(), self.frame_size);
        debug_assert!(self.available() < self.capacity);
        self.free.push(frame);
    }
}

#[cfg_attr(
    feature = "ebpf",
    expect(
        clippy::infallible_destructuring_match,
        reason = "only Rust has advice completions"
    )
)]
impl<T> Reads<T> {
    pub fn new(
        file: File,
        ring: IoUring,
        depth: usize,
        buffers: usize,
        initial: usize,
        frame_size: usize,
    ) -> Result<Self> {
        // One immutable file for the life of the ring. Slot zero holds
        // its own reference, also for continuations after a short read.
        ring.submitter()
            .register_files(&[file.as_raw_fd()])
            .context("register snapshot on file ring")?;
        Ok(Self {
            ring,
            #[cfg(feature = "ebpf")]
            file,
            depth,
            pending: Slab::with_capacity(depth),
            pool: Pool::new(buffers, initial, frame_size),
            counters: Counters::default(),
        })
    }

    #[cfg(feature = "ebpf")]
    pub fn snapshot(&self) -> BorrowedFd<'_> {
        self.file.as_fd()
    }

    pub fn fd(&self) -> BorrowedFd<'_> {
        self.ring.as_fd()
    }

    pub fn pending(&self) -> usize {
        self.pending.len()
    }

    pub fn available(&self) -> usize {
        self.pool.available()
    }

    pub fn in_use(&self) -> usize {
        self.pool.capacity - self.available()
    }

    pub fn allocated(&self) -> usize {
        self.pool.capacity - self.pool.unallocated
    }

    pub fn can_start(&self, limit: usize) -> bool {
        debug_assert!(limit <= self.depth);
        self.pending.len() < limit && self.available() != 0
    }

    pub fn recycle(&mut self, frame: Vec<u8>) {
        self.pool.recycle(frame);
    }

    #[cfg(not(feature = "ebpf"))]
    pub fn copy_value(&mut self, id: u64, value: &[u8]) -> Vec<u8> {
        let mut frame = self.pool.take();
        debug_assert!(HEADER + value.len() <= frame.capacity());
        frame.clear();
        frame.extend_from_slice(&wire::header(id, Status::Hit, value.len() as u32));
        frame.extend_from_slice(value);
        frame
    }

    pub fn start(&mut self, conn: T, id: u64, record: Record) -> Result<()> {
        debug_assert!(self.can_start(self.depth) && record.len != 0);
        let mut frame = self.pool.take();
        debug_assert!(HEADER + record.len as usize <= frame.capacity());
        frame.resize(HEADER + record.len as usize, 0);
        frame[..HEADER].copy_from_slice(&wire::header(id, Status::Hit, record.len));
        let slot = self.pending.insert(Pending::Read(Read {
            conn,
            frame,
            offset: record.offset,
            filled: HEADER,
        }));
        self.enqueue(slot)
    }

    /// Move an independently owned scratch allocation into the ring.
    /// Its caller recovers it only through the terminal completion.
    #[cfg(not(feature = "ebpf"))]
    pub fn scratch(&mut self, conn: T, offset: u64, frame: Vec<u8>) -> Result<()> {
        ensure!(
            self.pending.len() < self.depth && !frame.is_empty(),
            "invalid scratch read"
        );
        let slot = self.pending.insert(Pending::Read(Read {
            conn,
            frame,
            offset,
            filled: 0,
        }));
        self.enqueue(slot)
    }

    /// # Safety
    /// The token must keep the whole range mapped until the CQE, including
    /// during shutdown. The caller must exclude borrowers before discard.
    #[cfg(not(feature = "ebpf"))]
    pub unsafe fn advise(
        &mut self,
        token: T,
        address: *const libc::c_void,
        len: u32,
        advice: i32,
    ) -> Result<()> {
        ensure!(
            self.pending.len() < self.depth && len > 0,
            "invalid advice submission"
        );
        let slot = self.pending.insert(Pending::Advice(token));
        let entry = opcode::Madvise::new(address, len.into(), advice)
            .build()
            .user_data(slot as u64);
        // SAFETY: the owned token keeps this address valid, as required above.
        unsafe { self.ring.submission().push(&entry) }.context("advice queue full")?;
        self.counters.advice_sqes += 1;
        Ok(())
    }

    fn enqueue(&mut self, slot: usize) -> Result<()> {
        let read = match &mut self.pending[slot] {
            Pending::Read(read) => read,
            #[cfg(not(feature = "ebpf"))]
            Pending::Advice(_) => anyhow::bail!("attempted to retry advice as a read"),
        };
        let dst = &mut read.frame[read.filled..];
        let entry = opcode::Read::new(Fixed(0), dst.as_mut_ptr(), dst.len() as u32)
            .offset(read.offset)
            .build()
            .user_data(slot as u64);
        // SAFETY: each pending read owns a distinct allocation, which stays
        // untouched until its CQE, even when the client has disconnected.
        unsafe { self.ring.submission().push(&entry) }.context("submission queue full")?;
        self.counters.file_sqes += 1;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        while !self.ring.submission().is_empty() {
            self.counters.file_enters += 1;
            match self.ring.submit() {
                Ok(0) => anyhow::bail!("io_uring_enter made no progress"),
                Ok(_) => (),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e).context("io_uring_enter"),
            }
        }
        Ok(())
    }

    pub fn reap(&mut self) -> Result<Option<Completion<T>>> {
        while let Some(cqe) = {
            let mut cq = self.ring.completion();
            ensure!(cq.overflow() == 0, "completion queue overflow");
            cq.next()
        } {
            let slot = cqe.user_data() as usize;
            let pending = self
                .pending
                .get_mut(slot)
                .context("stray read completion")?;
            let read = match pending {
                Pending::Read(read) => read,
                #[cfg(not(feature = "ebpf"))]
                Pending::Advice(_) => {
                    self.counters.advice_cqes += 1;
                    let Pending::Advice(conn) = self.pending.remove(slot) else {
                        unreachable!()
                    };
                    let result = match cqe.result() {
                        0 => Ok(()),
                        n if n < 0 => Err(io::Error::from_raw_os_error(-n)),
                        _ => Err(io::Error::other("unexpected advice result")),
                    };
                    return Ok(Some(Completion {
                        conn,
                        frame: Vec::new(),
                        result,
                    }));
                }
            };
            self.counters.file_cqes += 1;
            self.counters.file_bytes += cqe.result().max(0) as u64;
            let result = match read.advance(cqe.result()) {
                Ok(false) => {
                    self.enqueue(slot)?;
                    continue;
                }
                Ok(true) => Ok(()),
                Err(e) => Err(e),
            };
            let Read { conn, frame, .. } = match self.pending.remove(slot) {
                Pending::Read(read) => read,
                #[cfg(not(feature = "ebpf"))]
                Pending::Advice(_) => unreachable!(),
            };
            return Ok(Some(Completion {
                conn,
                frame,
                result,
            }));
        }
        Ok(None)
    }
}

impl<T> Drop for Reads<T> {
    fn drop(&mut self) {
        // Only possible on a fatal reactor failure. Ring teardown may finish
        // asynchronously, so never free memory the kernel could still write.
        for op in self.pending.drain() {
            match op {
                Pending::Read(read) => std::mem::forget(read.frame),
                #[cfg(not(feature = "ebpf"))]
                Pending::Advice(token) => std::mem::forget(token),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credits_grow_lazily_and_shorter_frames_reuse_full_allocations() {
        let mut pool = Pool::new(3, 1, 4096);
        let mut a = pool.take();
        let b = pool.take();
        assert_eq!(pool.available(), 1);
        a.truncate(99);
        let ptr = a.as_ptr();
        pool.recycle(a);
        let c = pool.take();
        assert_eq!(c.as_ptr(), ptr);
        assert_eq!(pool.unallocated, 1);
        let d = pool.take();
        assert_eq!(pool.available(), 0);
        for frame in [b, c, d] {
            pool.recycle(frame);
        }
        assert_eq!(pool.available(), 3);
        assert_eq!(pool.unallocated, 0);
    }

    #[test]
    fn short_reads_advance_both_offsets_without_exposing_partial_data() {
        let mut read = Read {
            conn: 0,
            frame: vec![0; HEADER + 9],
            offset: 123,
            filled: HEADER,
        };
        assert!(!read.advance(-libc::EINTR).unwrap());
        assert!(!read.advance(4).unwrap());
        assert_eq!((read.offset, read.filled), (127, HEADER + 4));
        assert!(read.advance(0).is_err());
        assert!(read.advance(6).is_err());
        assert!(read.advance(-libc::EIO).is_err());
        assert!(read.advance(5).unwrap());
    }
}
