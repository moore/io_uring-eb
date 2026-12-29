//! One nonblocking send per ready TCP stream. The writer owns the sole
//! submitter and reaps this whole group before touching any output queue.
use std::{io, mem, os::fd::AsRawFd};

use anyhow::{Context, Result, ensure};
use io_uring::{IoUring, opcode, squeue::Entry, types::Fd};

use super::{BATCH, MAX_WRITE, Output, Stats};

struct Message {
    hdr: libc::msghdr,
    vecs: [libc::iovec; MAX_WRITE],
}

impl Message {
    fn prepare(&mut self, output: &Output, count: usize) -> Entry {
        let first = &output.ready[0];
        let fd = Fd(first.peer.stream.as_raw_fd());
        let flags = libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT;
        if count == 1 {
            let bytes = &first.frame.bytes()[output.sent..];
            return opcode::Send::new(fd, bytes.as_ptr(), bytes.len().try_into().unwrap())
                .flags(flags)
                .build();
        }

        for (i, (reply, v)) in output
            .ready
            .iter()
            .take(count)
            .zip(&mut self.vecs)
            .enumerate()
        {
            let start = if i == 0 { output.sent } else { 0 };
            let bytes = &reply.frame.bytes()[start..];
            v.iov_base = bytes.as_ptr().cast_mut().cast();
            v.iov_len = bytes.len();
        }
        self.hdr.msg_iov = self.vecs.as_mut_ptr();
        self.hdr.msg_iovlen = count;
        opcode::SendMsg::new(fd, &self.hdr)
            .flags(flags as u32)
            .build()
    }
}

pub(super) struct Batch {
    messages: Box<[Message]>,
    results: [i32; BATCH],
}

// A fatal ring error can leave operations in flight even after close. As
// with the file ring, retain their storage on that terminal path, including
// during unwinding. Normal socket errors have CQEs and never take this path.
struct InFlight<'a> {
    ids: &'a [usize],
    outputs: &'a mut [Output],
    messages: &'a mut Box<[Message]>,
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        mem::forget(mem::take(self.messages));
        for &id in self.ids {
            // Retains the socket Arc, inline headers and value allocations.
            mem::forget(mem::take(&mut self.outputs[id].ready));
        }
    }
}

impl Batch {
    pub(super) fn new(cap: usize) -> Self {
        let messages = (0..cap)
            .map(|_| {
                // SAFETY: all fields are integers or raw pointers. Unused
                // address, ancillary data and length fields must start at zero.
                unsafe { mem::zeroed::<Message>() }
            })
            .collect();
        Self {
            messages,
            results: [0; BATCH],
        }
    }

    pub(super) fn send(
        &mut self,
        ring: &mut IoUring,
        ids: &[usize],
        outputs: &mut [Output],
        gather: super::Gather,
        stats: &mut Stats,
    ) -> Result<&[i32]> {
        debug_assert!((2..=self.messages.len()).contains(&ids.len()));
        debug_assert!(ids.iter().enumerate().all(|(i, id)| !ids[..i].contains(id)));
        let group = InFlight {
            ids,
            outputs,
            messages: &mut self.messages,
        };
        {
            let mut sq = ring.submission();
            for (i, (&id, msg)) in ids.iter().zip(group.messages.iter_mut()).enumerate() {
                let output = &group.outputs[id];
                let count = gather.count(output);
                stats.max_frames_per_write = stats.max_frames_per_write.max(count);
                stats.grouped_calls += u64::from(count > 1);
                let sqe = msg.prepare(output, count).user_data(i as u64);
                self.results[i] = i32::MIN;
                // SAFETY: the guard holds exclusive access to the queues
                // and stable message storage until every send has a CQE.
                unsafe { sq.push(&sqe) }.context("socket submission queue full")?;
            }
        }
        let mut completed = 0;
        while completed < ids.len() {
            // Harvest every available result. Wait for only one so a short
            // submission can be retried without waiting on unsubmitted work.
            stats.ring_enters += 1;
            match ring.submit_and_wait(1) {
                Ok(_) => (),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
                Err(e) => return Err(e).context("submit socket sends"),
            }
            let mut cq = ring.completion();
            ensure!(cq.overflow() == 0, "socket completion queue overflow");
            for cqe in &mut cq {
                let i = cqe.user_data() as usize;
                ensure!(
                    i < ids.len() && self.results[i] == i32::MIN,
                    "stray socket completion"
                );
                self.results[i] = cqe.result();
                completed += 1;
            }
        }
        // Disarm the fatal-error guard. The queues still own their frames.
        mem::forget(group);
        stats.output_calls += completed as u64;
        stats.ring_sends += completed as u64;
        stats.ring_groups += 1;
        stats.max_send_batch = stats.max_send_batch.max(completed);
        Ok(&self.results[..completed])
    }
}
