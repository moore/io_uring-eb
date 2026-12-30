//! Single-threaded search microbenchmark. The two drivers share a query
//! stream, an immutable LSM file and an array of resulting payload offsets.
use anyhow::{Context, Result, ensure};
use lsm_reader::{Header, PAGE, Table};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    ffi::{CString, c_char, c_void},
    fs,
    io::{Error, Write},
    mem::{size_of, zeroed},
    os::fd::AsRawFd,
    time::Instant,
};
mod guest;
mod native;
#[path = "../cores/pmu.rs"]
mod pmu;
use guest::pin;

const LANES: usize = 16;
const RECORDS: u64 = 4096;
const VALUE: u32 = 4096;
const STRIDE: u64 = VALUE as u64 + 16;

#[repr(C)]
#[derive(Default, serde::Serialize)]
struct Counts {
    entries: u64,
    submissions: u64,
    pages: u64,
    keys: u64,
    tables: u64,
    callbacks: u64,
    idle: u64,
}

unsafe extern "C" {
    fn open_search(
        program: *const c_char,
        fd: i32,
        size: u64,
        tables: u32,
        flags: u32,
        jit: *mut u32,
    ) -> *mut c_void;
    fn search_batch(
        driver: *mut c_void,
        keys: *const u64,
        answers: *mut u64,
        n: u32,
        stats: *mut Counts,
    );
}

#[derive(Deserialize)]
struct Case {
    mode: String,
    program: String,
    flags: u32,
    width: usize,
    tables: u32,
    scope: String,
    count: usize,
    seed: u64,
    miss: usize,
    key: Option<u64>,
}

enum Engine {
    Rust(Box<native::Native>),
    Bpf(*mut c_void, u32),
}
impl Engine {
    fn open(c: &Case, file: &fs::File, header: Header) -> Result<Self> {
        let fd = file.as_raw_fd();
        ensure!(
            matches!(c.flags, 0..=3 | 5) && c.tables == header.tables,
            "bad engine plan"
        );
        if c.mode == "rust" {
            ensure!(c.program.is_empty(), "unexpected BPF object");
            return Ok(Self::Rust(Box::new(native::Native::new(
                fd, header, c.flags,
            )?)));
        }
        ensure!(
            c.mode == "group"
                && !c.program.is_empty()
                && c.program
                    .bytes()
                    .all(|x| x.is_ascii_alphanumeric() || x == b'_')
        );
        let obj = CString::new(format!("/{}.bpf.o", c.program))?;
        let mut jit = 0;
        // SAFETY: the ring, the open snapshot and the guest-owned memory
        // remain live for the full experiment. Each driver has one issuer.
        let p = unsafe { open_search(obj.as_ptr(), fd, header.size, c.tables, c.flags, &mut jit) };
        ensure!(!p.is_null() && jit != 0, "missing BPF driver");
        Ok(Self::Bpf(p, jit))
    }

    fn measure(&mut self, c: &Case, n: usize, warm: bool) -> Result<Value> {
        let (keys, expected, hash) = queries(c, n);
        let mut out = vec![u64::MAX; n];
        let mut stats = Counts::default();
        let mut perf = if c.scope == "task" && !warm {
            Some(pmu::Counters::open(0, -1)?)
        } else {
            None
        };
        let mut read = || perf.as_mut().map(pmu::Counters::read).transpose();
        let disk0 = guest::storage()?;
        ensure!(unsafe { libc::sched_getcpu() } == 2);
        let before = read()?;
        let start = Instant::now();
        for (k, a) in keys
            .chunks_exact(c.width)
            .zip(out.chunks_exact_mut(c.width))
        {
            match self {
                Self::Rust(io) => io.batch(k, a, &mut stats)?,
                Self::Bpf(p, _) => {
                    // SAFETY: separate input/output slices of width <= LANES.
                    // The synchronous call drains the entire batch.
                    unsafe {
                        search_batch(*p, k.as_ptr(), a.as_mut_ptr(), c.width as u32, &mut stats)
                    }
                }
            }
        }
        let elapsed = start.elapsed().as_nanos() as u64;
        let after = read()?;
        let disk1 = guest::storage()?;
        ensure!(
            unsafe { libc::sched_getcpu() } == 2 && (warm || disk0 == disk1),
            "cold I/O or CPU migration, warm={warm}, storage {disk0:?} -> {disk1:?}"
        );
        if let Some(i) = out.iter().zip(&expected).position(|(v, w)| v != w) {
            anyhow::bail!("wrong result at {i}: {} expected {}", out[i], expected[i]);
        }
        let jit = match self {
            Self::Rust(_) => 0,
            Self::Bpf(_, v) => *v,
        };
        Ok(
            json!({"stats":stats,"elapsed_ns":elapsed,"before":before,"after":after,"verified":n,
                "checksum":hash,"cpu":2,"storage":[disk0,disk1],"jit":jit}),
        )
    }
}

fn queries(c: &Case, n: usize) -> (Vec<u64>, Vec<u64>, u64) {
    let mut seed = c.seed;
    let tables = u64::from(c.tables);
    let rows = RECORDS / tables;
    let index = (rows * 16 + 32).next_multiple_of(4096);
    let span = (index + rows * STRIDE).next_multiple_of(4096);
    let mut keys = Vec::with_capacity(n);
    let mut expected = Vec::with_capacity(n);
    let mut hash = 0u64;
    for i in 1..=n {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let key = c.key.unwrap_or_else(|| {
            if i.is_multiple_of(c.miss) {
                RECORDS
            } else {
                seed & (RECORDS - 1)
            }
        });
        let off = if key >= RECORDS {
            0
        } else {
            4096 + key % tables * span + index + key / tables * STRIDE + 16
        };
        hash = hash.rotate_left(7) ^ key.wrapping_mul(0x9e3779b97f4a7c15) ^ off;
        keys.push(key.to_be());
        expected.push(off);
    }
    (keys, expected, hash)
}

// The usual round-robin numeric UKVLSM1 layout. Payload bytes are zero,
// because the experiment stops before the payload read.
fn snapshot(tables: u32) -> Result<(fs::File, Header)> {
    let rows = RECORDS as u32 / tables;
    let length = u64::from(rows) * STRIDE;
    let mut buf = vec![0; PAGE];
    for t in 0..tables {
        let base = buf.len().next_multiple_of(PAGE);
        let data = base + lsm_reader::pages(rows) as usize * PAGE;
        let end = data + length as usize;
        buf.resize(end, 0);
        let next = if t + 1 == tables {
            0
        } else {
            lsm_reader::align(end as u64).unwrap()
        };
        buf[base..base + 32].copy_from_slice(&Table::encode(rows, length, next));
        for i in 0..rows as usize {
            let key = (i as u64 * u64::from(tables) + u64::from(t)).to_be_bytes();
            let off = i * STRIDE as usize;
            let ix = base + 32 + 16 * i;
            buf[ix..ix + 8].copy_from_slice(&key);
            buf[ix + 8..ix + 16].copy_from_slice(&(off as u64).to_be_bytes());
            let pos = data + off;
            buf[pos..pos + 2].copy_from_slice(&8u16.to_be_bytes());
            buf[pos + 4..pos + 8].copy_from_slice(&VALUE.to_be_bytes());
            buf[pos + 8..pos + 16].copy_from_slice(&key);
        }
    }
    let header = Header {
        tables,
        max_value: VALUE,
        size: buf.len() as u64,
    };
    buf[..32].copy_from_slice(&header.encode());
    let path = format!("/tmp/t{tables}");
    let mut writer = fs::File::create(&path)?;
    writer.write_all(&buf)?;
    writer.sync_all()?;
    drop(writer);
    ensure!(fs::read(&path)? == buf, "snapshot readback");
    let f = fs::File::open(&path)?;
    Ok((f, header))
}

fn run() -> Result<()> {
    guest::setup()?;
    let plan: Vec<Value> = serde_json::from_slice(&fs::read("/ukv-plan.json")?)?;
    let mut calibration = if plan.iter().any(|p| p["scope"] == "task") {
        Some(pmu::check()?)
    } else {
        None
    };
    pin(0, &[2])?;
    let mut files = HashMap::new();
    let mut drivers = HashMap::new();
    for config in plan {
        let c: Case = serde_json::from_value(config.clone())?;
        ensure!(
            matches!(c.tables, 1 | 8)
                && matches!(c.width, 1 | 2 | 4 | 8 | 16)
                && c.count >= 4096
                && c.count.is_multiple_of(c.width)
        );
        ensure!(c.key.is_some() || matches!(c.miss, 1 | 20));
        ensure!(matches!(c.scope.as_str(), "off" | "task"));
        if let std::collections::hash_map::Entry::Vacant(e) = files.entry(c.tables) {
            e.insert(snapshot(c.tables)?);
        }
        let (f, h) = &files[&c.tables];
        let id = (c.tables, c.mode.clone(), c.program.clone(), c.flags);
        let driver = match drivers.entry(id) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => e.insert(Engine::open(&c, f, *h)?),
        };
        driver.measure(&c, 4096, true)?;
        let result = driver.measure(&c, c.count, false)?;
        let mut record = json!({"config":config,"lookup":result});
        if let Some(c) = calibration.take() {
            record["pmu_control"] = c;
        }
        guest::output(&record)?;
    }
    Ok(())
}

fn main() {
    if std::process::id() != 1 || !std::path::Path::new("/ukv-plan.json").exists() {
        eprintln!("Launch using run.py in the disposable KVM guest.");
        std::process::exit(1);
    }
    match run() {
        Ok(()) => println!("UKV_PERF PASS"),
        Err(e) => println!("UKV_PERF FAIL {e:#}"),
    }
    loop {
        unsafe {
            libc::pause();
        }
    }
}
