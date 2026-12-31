//! Guest-only cost of fetching a known record. Each process measures one
//! randomized sweep over the same 65,536 warm hits, with no network or timer
//! in the batch loop. The production server interleaves completions instead.
use anyhow::{Context, Result, ensure};
use io_uring::{IoUring, opcode, squeue, types::Fixed};
use lsm_reader::{Header, KEY_READ, PAGE, Table};
use serde_json::json;
use std::{
    fs::{self, File},
    hint::black_box,
    os::fd::AsRawFd,
    time::Instant,
};

const LEN: usize = 16 + PAGE;
const N: usize = 65536;

#[derive(Clone, Copy)]
struct Hit {
    offset: usize,
    key: [u8; 8],
    first: u8,
    last: u8,
}

fn order(file: &[u8], mut seed: u64) -> Result<Vec<Hit>> {
    let header = Header::parse(file, file.len() as u64).context("header")?;
    ensure!(header.tables == 8 && header.max_value == PAGE as u32);
    let mut table = PAGE;
    let mut hits = Vec::with_capacity(N);
    for t in 0..header.tables {
        let body = Table::parse(header, table as u64, t, &file[table..]).context("table")?;
        ensure!(body.rows == 8192 && body.end - body.data == (8192 * LEN) as u64);
        for i in 0..body.rows {
            let offset = body.data as usize + LEN * i as usize;
            let key = u64::from(8 * i + t).to_be_bytes();
            ensure!(file[offset + 8..offset + 16] == key);
            hits.push(Hit {
                offset,
                key,
                first: file[offset + 16],
                last: file[offset + LEN - 1],
            });
        }
        table = body.next as usize;
    }
    for i in (1..hits.len()).rev() {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        hits.swap(i, seed as usize % (i + 1));
    }
    Ok(hits)
}

fn finish(ring: &mut IoUring, n: usize, expected: i32) -> Result<()> {
    ensure!(ring.submit_and_wait(n)? == n);
    while ring.completion().len() < n {
        ring.submit_and_wait(n)?;
    }
    let mut seen = 0u64;
    for cqe in ring.completion() {
        ensure!(
            cqe.result() == expected && cqe.user_data() < n as u64,
            "CQE {}",
            cqe.result()
        );
        seen |= 1 << cqe.user_data();
    }
    ensure!(seen == (1 << n) - 1);
    Ok(())
}

fn usage() -> libc::rusage {
    // SAFETY: getrusage initializes a local structure.
    unsafe {
        let mut out = std::mem::zeroed();
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, &mut out), 0);
        out
    }
}

fn worker_cpus() -> Result<Vec<u32>> {
    let mut cpus = Vec::new();
    for task in fs::read_dir("/proc/self/task")? {
        let task = task?.path();
        if fs::read_to_string(task.join("comm"))?.starts_with("iou-wrk-") {
            let line = fs::read_to_string(task.join("stat"))?;
            cpus.push(
                line.rsplit_once(')')
                    .context("stat")?
                    .1
                    .split_whitespace()
                    .nth(39 - 3)
                    .context("cpu")?
                    .parse()?,
            );
        }
    }
    cpus.sort_unstable();
    Ok(cpus)
}

fn main() -> Result<()> {
    let args = std::env::args().collect::<Vec<_>>();
    ensure!(args.len() == 5 && unsafe { libc::sched_getcpu() } == 2);
    let f = File::open(&args[1])?;
    let mode = args[2].strip_suffix("-other").unwrap_or(&args[2]);
    let batch = args[3].parse::<usize>()?;
    ensure!(matches!(batch, 1 | 8 | 32));
    let split = matches!(mode, "read" | "forced");
    let buffered = split || mode == "whole";
    ensure!(buffered || matches!(mode, "direct" | "inline" | "populate"));

    // This child owns one immutable snapshot mapping and its fixed scratch
    // allocations until process exit, including on any short or failed I/O.
    let size = usize::try_from(f.metadata()?.len())?;
    ensure!(size == 270569472);
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            size,
            libc::PROT_READ,
            libc::MAP_PRIVATE,
            f.as_raw_fd(),
            0,
        )
    };
    ensure!(ptr != libc::MAP_FAILED && !ptr.is_null());
    ensure!(unsafe { libc::madvise(ptr, size, libc::MADV_POPULATE_READ) } == 0);
    // SAFETY: read-only mapping of the guest fixture, never unmapped in this child.
    let file = unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), size) };
    let hits = order(file, args[4].parse()?)?;
    let records = Box::leak(vec![[0u8; LEN]; batch].into_boxed_slice());
    let frames = Box::leak(vec![[0u8; PAGE]; batch].into_boxed_slice());
    let mut ring = IoUring::new(64)?;
    ring.submitter().register_files(&[f.as_raw_fd()])?;
    // Establish the task context before configuring the worker affinity.
    unsafe {
        ring.submission().push(&opcode::Nop::new().build())?;
    }
    finish(&mut ring, 1, 0)?;
    if args[2].ends_with("-other") {
        let mask = unsafe {
            let mut mask = std::mem::zeroed();
            libc::CPU_SET(4, &mut mask);
            mask
        };
        ring.submitter().register_iowq_aff(&mask)?;
    }
    let mut run = |work: &[Hit], validate: bool| -> Result<()> {
        for chunk in work.chunks_exact(batch) {
            let read_len = if split { KEY_READ } else { LEN };
            if mode != "direct" {
                let mut sq = ring.submission();
                for (i, h) in chunk.iter().enumerate() {
                    let op = if buffered {
                        let op =
                            opcode::Read::new(Fixed(0), records[i].as_mut_ptr(), read_len as u32)
                                .offset(h.offset as u64)
                                .build();
                        if mode == "forced" {
                            op.flags(squeue::Flags::ASYNC)
                        } else {
                            op
                        }
                    } else {
                        let start = h.offset / PAGE * PAGE;
                        let addr = file[start..].as_ptr().cast();
                        let len = h.offset + LEN - start;
                        if mode == "inline" {
                            // SAFETY: same live, page-aligned range as the ring variant.
                            ensure!(
                                unsafe {
                                    libc::madvise(addr as *mut _, len, libc::MADV_POPULATE_READ)
                                } == 0
                            );
                            continue;
                        }
                        opcode::Madvise::new(addr, len as libc::off_t, libc::MADV_POPULATE_READ)
                            .build()
                    };
                    // SAFETY: all io_uring buffers survive the child. Each
                    // destination is distinct and used only after finish().
                    unsafe {
                        sq.push(&op.user_data(i as u64))?;
                    }
                }
                drop(sq);
                if mode != "inline" {
                    finish(&mut ring, batch, if buffered { read_len as i32 } else { 0 })?;
                }
            }
            for (i, h) in chunk.iter().enumerate() {
                let data = if buffered {
                    &records[i][..]
                } else {
                    &file[h.offset..h.offset + LEN]
                };
                ensure!(data[..8] == [0, 8, 0, 0, 0, 0, 16, 0] && data[8..16] == h.key);
                if split {
                    let op = opcode::Read::new(Fixed(0), frames[i].as_mut_ptr(), PAGE as u32)
                        .offset((h.offset + 16) as u64)
                        .build()
                        .user_data(i as u64);
                    // SAFETY: same buffer ownership and CQE barrier as above.
                    unsafe {
                        ring.submission().push(&op)?;
                    }
                } else {
                    frames[i].copy_from_slice(&data[16..]);
                }
            }
            if split {
                finish(&mut ring, batch, PAGE as i32)?;
            }
            for (h, value) in chunk.iter().zip(frames.iter()) {
                ensure!(value[0] == h.first && value[PAGE - 1] == h.last);
                if validate {
                    ensure!(value[..] == file[h.offset + 16..h.offset + LEN]);
                }
            }
            black_box(&*frames);
        }
        Ok(())
    };
    run(&hits[..2048], true)?;
    let before_cpu = worker_cpus()?;
    let start = Instant::now();
    black_box(start.elapsed());
    let a = usage();
    let start = Instant::now();
    run(&hits, false)?;
    let ns = start.elapsed().as_nanos() as u64;
    let b = usage();
    let after_cpu = worker_cpus()?;
    println!(
        "{}",
        json!({"hits":hits.len(),"ns":ns,"minor":b.ru_minflt-a.ru_minflt,
        "major":b.ru_majflt-a.ru_majflt,"voluntary":b.ru_nvcsw-a.ru_nvcsw,
        "involuntary":b.ru_nivcsw-a.ru_nivcsw,"before":before_cpu,"after":after_cpu})
    );
    Ok(())
}
