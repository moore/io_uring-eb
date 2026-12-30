//! Fixed-work guest measurement. No receiver, writer, scheduler loop or payload I/O.
use super::{Stats, Token, bpf, cursor_runs, runs};
use crate::server::{Job, Key, Peer};
use crate::transfer::Reads;
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{fs, io::Error, os::fd::AsRawFd, sync::Arc, time::Instant};

mod pmu;

fn storage() -> Result<(u64, u64)> {
    let io = fs::read_to_string("/proc/self/io")?;
    let bytes = io
        .lines()
        .find_map(|s| s.strip_prefix("read_bytes: "))
        .context("read_bytes")?
        .parse()?;
    let block = fs::read_to_string("/sys/block/loop0/stat")?;
    let sectors = block
        .split_whitespace()
        .nth(2)
        .context("sectors")?
        .parse()?;
    Ok((bytes, sectors))
}

// Independent oracle for the fixture builder's numeric, round-robin layout.
// Header size, record length and key width are fixed for these experiments.
fn jobs(
    f: lsm_reader::Header,
    count: usize,
    mut seed: u64,
    miss: usize,
    fixed: Option<u64>,
) -> Result<(Vec<Job>, Vec<u64>, u64)> {
    use socket2::{Domain, Socket, Type};
    // A never-connected handle, for the unmodified Runs::resume peer check.
    let peer = Arc::new(Peer {
        id: 0,
        writer: 0,
        closed: false.into(),
        blocked: false.into(),
        stream: Socket::new(Domain::IPV4, Type::STREAM, None)?.into(),
    });
    let tables = u64::from(f.tables);
    let rows = 4096 / tables;
    let data = (rows * 16 + 32u64).next_multiple_of(4096);
    let stride = (data + rows * 4112).next_multiple_of(4096);
    let mut js = Vec::with_capacity(count);
    let mut offsets = Vec::with_capacity(count);
    let mut hash = 0u64;
    for i in 0..count {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let key = if let Some(key) = fixed {
            key
        } else if (i + 1) % miss == 0 {
            4096u64
        } else {
            seed & 4095
        };
        let expected = if key == 4096 {
            0
        } else {
            4096 + (key % tables) * stride + data + (key / tables) * 4112 + 16
        };
        hash = hash.rotate_left(7) ^ key.wrapping_mul(0x9e3779b97f4a7c15) ^ expected;
        js.push(Job {
            peer: peer.clone(),
            id: i as u64,
            key: Key::Eight(key.to_be_bytes()),
        });
        offsets.push(expected);
    }
    Ok((js, offsets, hash))
}

pub(crate) fn run() -> Result<()> {
    ensure!(
        unsafe { libc::getppid() } == 1 && std::path::Path::new("/ukv-plan.json").exists(),
        "guest only"
    );
    let args: Vec<_> = std::env::args().collect();
    let c: Value = serde_json::from_str(&args[3])?;
    let number = |name: &str| c[name].as_u64().context("invalid case");
    let width = number("width")? as usize;
    let count = number("count")? as usize;
    let mode = c["mode"].as_str().context("backend")?;
    let scope = c["scope"].as_str().context("PMU scope")?;
    ensure!(
        matches!(width, 1 | 2 | 4 | 8 | 16) && count.is_multiple_of(width) && count >= 4096,
        "bad size"
    );
    let (file, h) = crate::lsm::open(std::path::Path::new(&args[2]))?;
    ensure!(
        h.max_value == 4096
            && matches!(h.tables, 1 | 8)
            && u64::from(h.tables) == number("tables")?,
        "wrong fixture"
    );
    let mut native = runs::Runs::new(h);
    let mut cursor = cursor_runs::Runs::new(h);
    let jit = if matches!(mode, "group" | "checkpoint") {
        bpf::replay_open(file.as_raw_fd(), h)
    } else {
        0
    };
    let mut reads = Reads::<Token>::new(file, io_uring::IoUring::new(16)?, 16, 1, 0, 4109);
    let mut pmu = match scope {
        "task" => Some(pmu::Counters::open(0, -1)?),
        "cpu" => Some(pmu::Counters::open(-1, 2)?),
        "off" => None,
        _ => anyhow::bail!("unknown PMU scope"),
    };
    for (warm, n) in [(true, 4096), (false, count)] {
        let (input, expected, hash) = jobs(
            h,
            n,
            number("seed")?,
            number("miss")? as usize,
            c["key"].as_u64(),
        )?;
        let mut queries = input.into_iter();
        let mut answers = vec![u64::MAX; n];
        // Pre-fault every output page, even under allocator/optimizer changes.
        for v in answers.iter_mut().step_by(512) {
            unsafe { std::ptr::write_volatile(v, u64::MAX) }
        }
        let mut stats = Stats::default();
        reads.counters = Default::default();
        let mut read_counts = || -> Result<Value> {
            Ok(match &mut pmu {
                Some(p) => p.read()?,
                None => Value::Null,
            })
        };
        let disk0 = storage()?;
        ensure!(unsafe { libc::sched_getcpu() } == 2, "wrong CPU");
        let before = read_counts()?;
        let start = Instant::now();
        for _ in 0..n / width {
            match mode {
                "rust" => {
                    native.replay(&mut reads, &mut stats, &mut queries, &mut answers, width)?
                }
                "cursor" => {
                    cursor.replay(&mut reads, &mut stats, &mut queries, &mut answers, width)?
                }
                "group" | "checkpoint" => {
                    bpf::replay(&mut queries, &mut answers, width, &mut stats)?
                }
                _ => anyhow::bail!("wrong mode"),
            }
        }
        let ns = start.elapsed().as_nanos() as u64;
        let after = read_counts()?;
        let disk1 = storage()?;
        ensure!(
            unsafe { libc::sched_getcpu() } == 2 && disk0 == disk1,
            "CPU changed or cold reads: {disk0:?} {disk1:?}"
        );
        ensure!(
            queries.len() == 0 && reads.pending() == 0 && stats.searches == n as u64,
            "unreconciled work"
        );
        if let Some(i) = answers.iter().zip(&expected).position(|(a, b)| a != b) {
            anyhow::bail!("result {i}, got {} expected {}", answers[i], expected[i]);
        }
        if !warm {
            stats.io = std::mem::take(&mut reads.counters);
            stats.bpf_jit_bytes = jit;
            println!(
                "{}",
                json!({"stats":stats,"elapsed_ns":ns,"before":before,"after":after,"verified":n,
                "checksum":hash,"cpu":2,"storage":[disk0,disk1]})
            );
        }
    }
    Ok(())
}
