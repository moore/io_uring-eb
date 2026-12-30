//! Guest-only Linux perf counters. Count user and kernel work on a task or a vCPU.
//! No sampling interrupts, no host perf/paranoid changes, no instrumentation per GET.
use super::*;
use std::fs::File;
use std::io::Read;
use std::os::fd::FromRawFd;

const HARDWARE: u32 = 0;
const RAW: u32 = 4;
// AMD Zen 3, L2CacheReqStat. Masks 8 (data) and 1 (instruction) exclude L2 prefetch.
const EVENTS: [(&str, u32, u64); 4] = [
    ("instructions", HARDWARE, 1),
    ("cycles", HARDWARE, 0),
    ("l2_data", RAW, 0x0864),
    ("l2_inst", RAW, 0x0164),
];

pub struct Counters(Vec<File>);

impl Counters {
    pub fn open(tid: i32, cpu: i32) -> Result<Self> {
        ensure!(
            tid == -1 && cpu == 2 || tid >= 0 && cpu == -1,
            "unexpected perf target"
        );
        let mut files = Vec::new();
        for (name, kind, config) in EVENTS {
            // perf_event_attr v0 on little-endian x86-64, counting enabled.
            // Include time_enabled and time_running for multiplexing checks.
            let mut attr = [0u64; 8];
            attr[0] = u64::from(kind) | (64u64 << 32);
            attr[1] = config;
            attr[4] = 3;
            // SAFETY: attr is the full 64-byte v0 structure, cpu=-1 follows the
            // task, group_fd=-1. CLOEXEC prevents leaking fds into the clients.
            let fd = unsafe {
                libc::syscall(
                    libc::SYS_perf_event_open,
                    attr.as_ptr(),
                    tid,
                    cpu,
                    -1i32,
                    8u64,
                )
            };
            if fd < 0 {
                return Err(Error::last_os_error()).context(format!("perf_event_open {name}"));
            }
            // SAFETY: each successful call returns a fresh file descriptor.
            files.push(unsafe { File::from_raw_fd(fd as i32) });
        }
        Ok(Self(files))
    }

    pub fn read(&mut self) -> Result<Value> {
        let mut snap = json!({});
        for ((name, _, _), f) in EVENTS.iter().zip(&mut self.0) {
            let mut buf = [0u8; 24];
            f.read_exact(&mut buf)?;
            let word =
                |offset: usize| u64::from_le_bytes(buf[offset..offset + 8].try_into().unwrap());
            snap[*name] = json!({"count":word(0),"enabled":word(8),"running":word(16)});
        }
        Ok(snap)
    }
}

// Before the timed trials, verify retired instructions and the direction
// of both the cycle and L2 data counters on the same guest query CPU.
pub fn check() -> Result<Value> {
    let ident = fs::read_to_string("/proc/cpuinfo")?;
    let field = |k: &str| {
        ident
            .lines()
            .filter_map(|l| l.split_once(':'))
            .find(|(s, _)| s.trim() == k)
            .map(|(_, s)| s.trim())
    };
    println!(
        "UKV_PMU {:?} family={:?} model={:?}",
        field("model name"),
        field("cpu family"),
        field("model")
    );
    ensure!(
        field("vendor_id") == Some("AuthenticAMD")
            && field("cpu family") == Some("25")
            && field("model") == Some("80"),
        "expected AMD Zen 3 Cezanne"
    );
    pin(0, &[2])?;
    let mut counters = Counters::open(0, -1)?;
    let before = counters.read()?;
    let n = 5_000_000u64;
    // SAFETY: local countdown touches only its own general-purpose register.
    unsafe {
        std::arch::asm!("2:", "dec {x}", "jnz 2b", x=inout(reg) n=>_, options(nostack,nomem));
    }
    let after = counters.read()?;
    let mut record = json!({"loop_before":before, "loop_after":after, "expected":2*n});
    // A deterministic pseudo-random circular chain with a single node per
    // cache line. Warm the chain before chasing the same number of links.
    for (label, lines) in [("small", 1024usize), ("large", 262144)] {
        let mut order: Vec<usize> = (0..lines).collect();
        let mut x = 42u64;
        for i in (1..lines).rev() {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            order.swap(i, (x as usize) % (i + 1));
        }
        let mut links = vec![0usize; lines * 8];
        for i in 0..lines {
            links[order[i] * 8] = order[(i + 1) % lines] * 8;
        }
        let mut p = 0;
        for _ in 0..lines {
            p = links[p];
        }
        std::hint::black_box(p);
        let a = counters.read()?;
        let loads = 1 << 20;
        for _ in 0..loads {
            p = links[p];
        }
        std::hint::black_box(p);
        let b = counters.read()?;
        record[label] = json!({"before":a,"after":b,"loads":loads,"bytes":lines*64});
    }
    pin(0, &[1])?;
    Ok(record)
}
