//! Opt-in transfer controls. A direct operation still posts a result to
//! the reactor. A blocking file operation can therefore stall every stream.
use std::{
    io,
    os::{fd::AsRawFd, unix::fs::FileExt},
    ptr,
};

use anyhow::{Result, ensure};
use clap::{Args, ValueEnum};

use super::{Batch, DRAIN, FILL, HEADER, SEND, Transfer};
use crate::fixture::Snapshot;

#[derive(Clone, Copy, Debug, Default, ValueEnum, PartialEq, Eq)]
pub enum Path {
    /// File to pipe, header send, pipe to socket.
    #[default]
    Splice,
    /// Read into a slot buffer and send header + body together.
    Buffer,
    /// Same buffer but separate header and body sends.
    Split,
    /// Direct pread followed by direct writev.
    Writev,
    /// Load the file into RAM before accepting clients and use direct writev.
    Memory,
}

#[derive(Clone, Copy, Debug, Default, ValueEnum, PartialEq, Eq)]
pub enum Executor {
    #[default]
    Ring,
    /// Issue the syscall on the reactor thread.
    Direct,
    /// Set IOSQE_ASYNC on a buffered operation.
    Worker,
}

#[derive(Args, Clone, Copy, Debug, Default)]
pub struct Options {
    /// Experimental transfer control. The default is the original splice path.
    #[arg(
        long,
        value_enum,
        default_value = "splice",
        default_value_if("preset", "retire", "buffer")
    )]
    pub transfer: Path,
    /// How to execute the file stage.
    #[arg(long, value_enum, default_value = "ring")]
    pub read_mode: Executor,
    /// How to execute the socket stage.
    #[arg(
        long,
        value_enum,
        default_value = "ring",
        default_value_if("preset", "retire", "direct")
    )]
    pub write_mode: Executor,
}

impl Options {
    pub fn buffered_ring_reads(self) -> bool {
        self.transfer == Path::Buffer && self.read_mode == Executor::Ring
    }

    pub fn check_output(self, group: bool, batch: bool, skip_probe: bool) -> Result<()> {
        ensure!(
            !group || self.write_mode == Executor::Direct,
            "drain and batch require --write-mode direct"
        );
        ensure!(
            !batch || self.transfer == Path::Buffer,
            "batch requires --transfer buffer"
        );
        ensure!(
            !skip_probe || self.transfer != Path::Splice,
            "splice requires pipe verification"
        );
        Ok(())
    }
}

pub(super) struct Control {
    pub options: Options,
    // Each Vec has a stable, independent allocation. Never resize a buffer
    // or access a slot while its read/send completion is outstanding.
    pub frames: Vec<Vec<u8>>,
    memory: Vec<u8>,
}

impl Control {
    pub fn new(
        options: Options,
        slots: usize,
        db: &Snapshot,
        budget: usize,
        linked: bool,
    ) -> Result<Self> {
        let Options {
            transfer,
            read_mode,
            write_mode,
        } = options;
        let ring_only = read_mode == Executor::Ring && write_mode == Executor::Ring;
        ensure!(
            !linked || (transfer == Path::Splice && ring_only),
            "--linked requires the original splice path"
        );
        ensure!(
            transfer == Path::Buffer
                || (read_mode != Executor::Worker && write_mode != Executor::Worker),
            "worker controls require --transfer buffer"
        );
        ensure!(
            !matches!(transfer, Path::Writev | Path::Memory)
                || (read_mode == Executor::Direct && write_mode == Executor::Direct),
            "writev and memory require --read-mode direct --write-mode direct"
        );
        let mut frames = Vec::new();
        let mut memory = Vec::new();
        match transfer {
            Path::Splice => (),
            Path::Memory => {
                memory.resize(db.data.metadata()?.len().try_into()?, 0);
                db.data.read_exact_at(&mut memory, 0)?;
            }
            _ => {
                let len = HEADER + db.index.values().map(|r| r.len as usize).max().unwrap_or(0);
                ensure!(
                    len <= budget / slots,
                    "slot buffers exceed --outbound, increase it for larger records"
                );
                frames = vec![vec![0; len]; slots];
            }
        }
        Ok(Self {
            options,
            frames,
            memory,
        })
    }

    // A short positive return breaks a two-operation chain. Let Batch::apply
    // advance only the bytes that were actually transferred.
    pub fn direct(&mut self, slot: usize, header: &[u8], t: &Transfer<'_>) -> Batch {
        let mut b = Batch::default();
        let path = self.options.transfer;
        let consumed = t.progress.sent as usize;
        let len = t.progress.buffered as usize;
        if t.fill != 0 {
            b.wanted[FILL] = t.fill;
            let n = match path {
                Path::Splice => {
                    let mut offset = t.offset as libc::loff_t;
                    // SAFETY: the job retains both fds and offset is private.
                    syscall(|| unsafe {
                        libc::splice(
                            t.file,
                            &mut offset,
                            t.pipe.unwrap().write.as_raw_fd(),
                            ptr::null_mut(),
                            t.fill as usize,
                            0,
                        )
                    })
                }
                Path::Memory => t.fill as i32,
                _ => {
                    let dst = &mut self.frames[slot][HEADER + consumed..][..t.fill as usize];
                    // SAFETY: this is the idle slot's unique writable slice.
                    syscall(|| unsafe {
                        libc::pread(t.file, dst.as_mut_ptr().cast(), dst.len(), t.offset as _)
                    })
                }
            };
            b.results[FILL] = Some(n);
            return b;
        }
        let bytes = || match path {
            Path::Memory => &self.memory[t.offset as usize..][..len],
            _ => &self.frames[slot][HEADER + consumed..][..len],
        };
        if matches!(path, Path::Writev | Path::Memory) {
            let body = if len > 0 { bytes() } else { &[] };
            let vecs = [header, body].map(|s| libc::iovec {
                iov_base: s.as_ptr().cast_mut().cast(),
                iov_len: s.len(),
            });
            b.wanted[SEND] = (header.len() + len) as u32;
            // SAFETY: writev only reads the two borrowed slices during the call.
            b.results[SEND] = Some(syscall(|| unsafe {
                libc::writev(t.socket, vecs.as_ptr(), 2)
            }));
        } else if path == Path::Buffer {
            let start = t.progress.header as usize + consumed;
            let frame = &self.frames[slot][start..][..header.len() + len];
            b.wanted[SEND] = frame.len() as u32;
            b.results[SEND] = Some(send(t.socket, frame, false));
        } else {
            if !header.is_empty() {
                b.wanted[SEND] = header.len() as u32;
                b.results[SEND] = Some(send(t.socket, header, len > 0));
            }
            if len > 0 {
                b.wanted[DRAIN] = len as u32;
                b.results[DRAIN] = Some(
                    if !header.is_empty() && b.results[SEND] != Some(header.len() as i32) {
                        -libc::ECANCELED
                    } else if path == Path::Splice {
                        // SAFETY: both fds are held by the job and use no offsets.
                        syscall(|| unsafe {
                            libc::splice(
                                t.pipe.unwrap().read.as_raw_fd(),
                                ptr::null_mut(),
                                t.socket,
                                ptr::null_mut(),
                                len,
                                libc::SPLICE_F_NONBLOCK,
                            )
                        })
                    } else {
                        send(t.socket, bytes(), false)
                    },
                );
            }
        }
        b
    }
}

fn send(fd: libc::c_int, data: &[u8], more: bool) -> i32 {
    let flags = libc::MSG_NOSIGNAL | if more { libc::MSG_MORE } else { 0 };
    // SAFETY: send reads only the provided slice and the socket is nonblocking.
    syscall(|| unsafe { libc::send(fd, data.as_ptr().cast(), data.len(), flags) })
}

fn syscall(mut call: impl FnMut() -> isize) -> i32 {
    loop {
        let n = call();
        if n >= 0 {
            return n as i32;
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return -err.raw_os_error().unwrap_or(libc::EIO);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn experimental_writes_require_compatible_transfers() {
        let original = Options::default();
        assert!(original.check_output(false, false, false).is_ok());
        assert!(original.check_output(false, false, true).is_err());
        assert!(original.check_output(true, false, false).is_err());
        let direct = Options {
            write_mode: Executor::Direct,
            ..original
        };
        assert!(direct.check_output(true, true, false).is_err());
        let buffer = Options {
            transfer: Path::Buffer,
            ..direct
        };
        assert!(buffer.check_output(true, true, true).is_ok());
    }
}
