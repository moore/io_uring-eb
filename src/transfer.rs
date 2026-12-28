//! One independent io_uring READ per nonempty hit. A buffer moves from
//! the free pool to the ring, then to a connection until the final write.
use std::{
    fs::File,
    io,
    os::fd::{AsFd, AsRawFd, BorrowedFd},
};

use anyhow::{Context, Result, ensure};
use io_uring::{IoUring, opcode, types::Fd};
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
    file: File,
    depth: usize,
    pending: Slab<Read<T>>,
    free: Vec<Vec<u8>>,
}

impl<T> Reads<T> {
    pub fn new(file: File, depth: usize, buffers: usize, frame_size: usize) -> Result<Self> {
        let ring = IoUring::new(depth as u32)
            .context("io_uring_setup failed (check kernel and sandbox policy)")?;
        Ok(Self {
            ring,
            file,
            depth,
            pending: Slab::with_capacity(depth),
            free: vec![vec![0; frame_size]; buffers],
        })
    }

    pub fn fd(&self) -> BorrowedFd<'_> {
        self.ring.as_fd()
    }

    pub fn pending(&self) -> usize {
        self.pending.len()
    }

    pub fn available(&self) -> usize {
        self.free.len()
    }

    pub fn can_start(&self) -> bool {
        self.pending.len() < self.depth && !self.free.is_empty()
    }

    pub fn recycle(&mut self, frame: Vec<u8>) {
        self.free.push(frame);
    }

    pub fn start(&mut self, conn: T, id: u64, record: Record) -> Result<()> {
        debug_assert!(self.can_start() && record.len != 0);
        let mut frame = self.free.pop().unwrap();
        frame.resize(HEADER + record.len as usize, 0);
        frame[..HEADER].copy_from_slice(&wire::header(id, Status::Hit, record.len));
        let slot = self.pending.insert(Read {
            conn,
            frame,
            offset: record.offset,
            filled: HEADER,
        });
        self.enqueue(slot)
    }

    fn enqueue(&mut self, slot: usize) -> Result<()> {
        let read = &mut self.pending[slot];
        let dst = &mut read.frame[read.filled..];
        let entry = opcode::Read::new(
            Fd(self.file.as_raw_fd()),
            dst.as_mut_ptr(),
            dst.len() as u32,
        )
        .offset(read.offset)
        .build()
        .user_data(slot as u64);
        // SAFETY: each pending read owns a distinct allocation, which stays
        // untouched until its CQE, even when the client has disconnected.
        unsafe { self.ring.submission().push(&entry) }.context("submission queue full")
    }

    pub fn flush(&mut self) -> Result<()> {
        while !self.ring.submission().is_empty() {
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
            let read = self
                .pending
                .get_mut(slot)
                .context("stray read completion")?;
            let result = match read.advance(cqe.result()) {
                Ok(false) => {
                    self.enqueue(slot)?;
                    continue;
                }
                Ok(true) => Ok(()),
                Err(e) => Err(e),
            };
            let Read { conn, frame, .. } = self.pending.remove(slot);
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
        for read in self.pending.drain() {
            std::mem::forget(read.frame);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
