//! Userspace search. One private page and candidate buffer per active key.
use super::{Counts, LANES};
use anyhow::{Result, bail, ensure};
use io_uring::{
    IoUring, opcode,
    squeue::Entry,
    types::{Fd, Fixed},
};
use lsm_reader::{Action, Header, KEY_READ, PAGE, Search};
use std::os::fd::RawFd;

#[repr(C, align(64))]
struct Slot {
    page: [u8; PAGE],
    probe: [u8; KEY_READ],
    state: Search,
}

pub struct Native {
    submit: io_uring::Submitter<'static>,
    sq: io_uring::SubmissionQueue<'static, Entry>,
    cq: io_uring::CompletionQueue<'static, io_uring::cqueue::Entry>,
    file: RawFd,
    header: Header,
    flags: u32,
    slots: &'static mut [Slot],
}

impl Native {
    pub fn new(file: RawFd, header: Header, flags: u32) -> Result<Self> {
        let ring = IoUring::builder()
            .setup_single_issuer()
            .setup_defer_taskrun()
            .setup_no_sqarray()
            .build(LANES as u32)?;
        // Each engine lives until guest teardown. The kernel can never outlive
        // these allocations, even if setup or a later read fails.
        let slots = (0..LANES)
            .map(|_| Slot {
                page: [0; PAGE],
                probe: [0; KEY_READ],
                state: Search::new(header),
            })
            .collect::<Vec<_>>()
            .leak();
        if flags & 1 != 0 {
            ring.submitter().register_files(&[file])?;
        }
        if flags & 2 != 0 {
            let iov = slots
                .iter_mut()
                .flat_map(|s| {
                    [
                        libc::iovec {
                            iov_base: s.page.as_mut_ptr().cast(),
                            iov_len: PAGE,
                        },
                        libc::iovec {
                            iov_base: s.probe.as_mut_ptr().cast(),
                            iov_len: KEY_READ,
                        },
                    ]
                })
                .collect::<Vec<_>>();
            // SAFETY: the two nonoverlapping buffers per lane have stable
            // addresses, and each is read only after its CQE is consumed.
            unsafe { ring.submitter().register_buffers(&iov)? };
        }
        // The registered ring index belongs to this particular Submitter.
        // Keep the split handles for the life of this guest-only driver.
        let (mut submit, sq, cq) = Box::leak(Box::new(ring)).split();
        if flags & 4 != 0 {
            submit.register_ring_fd()?;
        }
        Ok(Self {
            submit,
            sq,
            cq,
            slots,
            file,
            header,
            flags: flags & 3,
        })
    }

    pub fn batch(&mut self, keys: &[u64], answers: &mut [u64], stats: &mut Counts) -> Result<()> {
        // Specialize the SQE setup once per batch, as in each BPF object.
        match self.flags {
            0 => self.drive::<0>(keys, answers, stats),
            1 => self.drive::<1>(keys, answers, stats),
            2 => self.drive::<2>(keys, answers, stats),
            3 => self.drive::<3>(keys, answers, stats),
            _ => unreachable!(),
        }
    }

    fn drive<const FLAGS: u32>(
        &mut self,
        keys: &[u64],
        answers: &mut [u64],
        stats: &mut Counts,
    ) -> Result<()> {
        let (submit, sq, cq) = (&self.submit, &mut self.sq, &mut self.cq);
        for (i, s) in self.slots[..keys.len()].iter_mut().enumerate() {
            s.state = Search::new(self.header);
            let op = s.read(i, self.file, FLAGS, stats)?;
            // SAFETY: exactly one read per lane, stable storage through its CQE.
            unsafe {
                sq.push(&op)?;
            }
        }
        let mut remaining = keys.len();
        while remaining != 0 {
            sq.sync();
            cq.sync();
            let staged = sq.len();
            let n = if staged != 0 {
                submit.submit()?
            } else {
                submit.submit_and_wait(1)?
            };
            ensure!(n == staged, "partial submission");
            stats.entries += 1;
            stats.submissions += u64::from(n != 0);
            sq.sync();
            cq.sync();
            for cqe in &mut *cq {
                let i = cqe.user_data() as usize;
                ensure!(i < keys.len(), "invalid completion");
                let s = &mut self.slots[i];
                let len = match s.state.action() {
                    Action::ReadPage { .. } => PAGE,
                    Action::ReadKey { len, .. } => usize::from(len),
                    _ => bail!("duplicate completion"),
                };
                ensure!(
                    cqe.result() == len as i32,
                    "short or failed read {}",
                    cqe.result()
                );
                let record = if len == PAGE {
                    &[][..]
                } else {
                    &s.probe[..len]
                };
                answers[i] = match s.state.resume(&keys[i].to_ne_bytes(), &s.page, record) {
                    Action::Found(r) if r.len == 4096 => r.offset,
                    Action::Miss => 0,
                    Action::ReadPage { .. } | Action::ReadKey { .. } => {
                        let op = s.read(i, self.file, FLAGS, stats)?;
                        // SAFETY: preceding read in the lane completed above.
                        unsafe {
                            sq.push(&op)?;
                        }
                        continue;
                    }
                    _ => bail!("invalid search result"),
                };
                remaining -= 1;
            }
        }
        ensure!(cq.overflow() == 0 && sq.is_empty(), "ring failed to drain");
        Ok(())
    }
}

impl Slot {
    #[inline(always)]
    fn read(&mut self, i: usize, fd: RawFd, flags: u32, stats: &mut Counts) -> Result<Entry> {
        let (addr, len, offset, buffer) = match self.state.action() {
            Action::ReadPage { offset, first } => {
                stats.tables += u64::from(first);
                stats.pages += 1;
                (self.page.as_mut_ptr(), PAGE as u32, offset, 2 * i)
            }
            Action::ReadKey { offset, len } => {
                stats.keys += 1;
                (self.probe.as_mut_ptr(), u32::from(len), offset, 2 * i + 1)
            }
            _ => bail!("terminal search"),
        };
        let op = match flags {
            0 => opcode::Read::new(Fd(fd), addr, len).offset(offset).build(),
            1 => opcode::Read::new(Fixed(0), addr, len)
                .offset(offset)
                .build(),
            2 => opcode::ReadFixed::new(Fd(fd), addr, len, buffer as u16)
                .offset(offset)
                .build(),
            3 => opcode::ReadFixed::new(Fixed(0), addr, len, buffer as u16)
                .offset(offset)
                .build(),
            _ => bail!("invalid registration"),
        };
        Ok(op.user_data(i as u64))
    }
}
