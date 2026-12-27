//! Isolate the cost of reading time after reaping real io_uring READs.
//! No network, no admission controller, no invented timestamp opcode.
use std::{hint::black_box, io::Write, os::fd::AsRawFd, time::Instant};

use anyhow::{Result, ensure};
use io_uring::{IoUring, Probe, opcode, types::Fd};

const WIDTH: usize = 16;
const BYTES: usize = 4096;
const BATCHES: usize = 10_000;
const REPS: usize = 10;

fn clock_ns(id: libc::clockid_t, resolution: bool) -> u64 {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: both calls write one timespec to this local variable.
    let rc = unsafe {
        if resolution {
            libc::clock_getres(id, &mut t)
        } else {
            libc::clock_gettime(id, &mut t)
        }
    };
    assert_eq!(rc, 0);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

#[derive(Clone, Copy, Debug)]
enum Timing {
    Plain,
    PerGet,
    PerBatch,
    CoarseBatch,
    PerTenThousand,
}

fn main() -> Result<()> {
    let mut file = tempfile::tempfile_in("target")?;
    for i in 0..WIDTH {
        file.write_all(&[i as u8; BYTES])?;
    }
    // Buffers and file outlive the ring, even when a checked operation fails.
    let mut buffers = vec![[0u8; BYTES]; WIDTH];
    let mut ring = IoUring::new(32)?;
    let mut probe = Probe::new();
    ring.submitter().register_probe(&mut probe)?;
    ensure!(probe.is_supported(opcode::Read::CODE));
    let supported: Vec<_> = (0..=u8::MAX).filter(|&op| probe.is_supported(op)).collect();
    eprintln!("supported opcodes {supported:?}");
    eprintln!(
        "monotonic resolution {} ns, coarse {} ns",
        clock_ns(libc::CLOCK_MONOTONIC, true),
        clock_ns(libc::CLOCK_MONOTONIC_COARSE, true)
    );
    let modes = [
        Timing::Plain,
        Timing::PerGet,
        Timing::PerBatch,
        Timing::CoarseBatch,
        Timing::PerTenThousand,
    ];
    println!("rep,position,mode,width,reads,timestamps,elapsed_ns");
    for rep in 0..REPS {
        for pos in 0..modes.len() {
            let offset = if rep < modes.len() {
                pos
            } else {
                modes.len() - 1 - pos
            };
            let mode = modes[(rep + offset) % modes.len()];
            let mut clocks = 0usize;
            let mut completed = 0usize;
            let start = Instant::now();
            for _ in 0..BATCHES {
                {
                    let mut queue = ring.submission();
                    for (i, buf) in buffers.iter_mut().enumerate() {
                        let entry =
                            opcode::Read::new(Fd(file.as_raw_fd()), buf.as_mut_ptr(), BYTES as u32)
                                .offset((i * BYTES) as u64)
                                .build()
                                .user_data(i as u64);
                        // SAFETY: each operation has its own fixed-size buffer.
                        // We drain all completions before using those buffers again.
                        unsafe { queue.push(&entry).expect("room for 16 reads") };
                    }
                }
                ensure!(ring.submit_and_wait(WIDTH)? == WIDTH);
                let mut seen = 0u32;
                for cqe in ring.completion() {
                    ensure!(cqe.result() == BYTES as i32 && cqe.user_data() < WIDTH as u64);
                    seen |= 1 << cqe.user_data();
                    completed += 1;
                    if matches!(mode, Timing::PerGet)
                        || matches!(mode, Timing::PerTenThousand)
                            && completed.is_multiple_of(10_000)
                    {
                        black_box(Instant::now());
                        clocks += 1;
                    }
                }
                ensure!(seen == (1 << WIDTH) - 1);
                match mode {
                    Timing::PerBatch => {
                        black_box(Instant::now());
                        clocks += 1;
                    }
                    Timing::CoarseBatch => {
                        black_box(clock_ns(libc::CLOCK_MONOTONIC_COARSE, false));
                        clocks += 1;
                    }
                    _ => {}
                }
            }
            let elapsed = start.elapsed().as_nanos();
            ensure!(completed == WIDTH * BATCHES);
            for (i, buf) in buffers.iter().enumerate() {
                ensure!(buf == &[i as u8; BYTES]);
            }
            println!(
                "{},{},{mode:?},{WIDTH},{completed},{clocks},{elapsed}",
                rep + 1,
                pos + 1
            );
        }
    }
    Ok(())
}
