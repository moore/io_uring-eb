//! Extra guest code for flash.py. Its build adds the shared PID 1 routines.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Error, ErrorKind, Read, Write},
    mem::{size_of, zeroed},
    net::TcpStream,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::{fs::FileExt, process::CommandExt},
    },
    process::{Command, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

const DB: &str = "/tmp/db";
const PAGE: usize = 4096;
const INDEX: usize = 33;
const TABLE: usize = INDEX + 8192 + 32;
const PAGES: usize = 1 + 8 * TABLE;
const MISS: u64 = 65536;
const FRAME: usize = 13 + PAGE;
const SERVER: &[usize] = &[0, 2, 4, 6, 8];
const READAHEAD: &str = "/sys/class/block/vda/queue/read_ahead_kb";

fn mount_disk() -> Result<()> {
    let dev = "/sys/class/block/vda/dev";
    let start = Instant::now();
    while !std::path::Path::new(dev).exists() {
        ensure!(start.elapsed().as_secs() < 5, "no virtio disk");
        sleep(Duration::from_millis(5));
    }
    let id = fs::read_to_string(dev)?;
    let (major, minor) = id.trim().split_once(':').context("device")?;
    ensure!(fs::read_to_string("/sys/class/block/vda/ro")?.trim() == "1");
    // Only the guest has /dev/vda. It is read-only at both layers.
    unsafe {
        ensure!(
            libc::mknod(
                c"/dev/vda".as_ptr(),
                libc::S_IFBLK | 0o400,
                libc::makedev(major.parse()?, minor.parse()?)
            ) == 0,
            "mknod: {}",
            Error::last_os_error()
        );
        ensure!(
            libc::mount(
                c"/dev/vda".as_ptr(),
                c"/tmp".as_ptr(),
                c"ext4".as_ptr(),
                libc::MS_RDONLY | libc::MS_NOATIME,
                std::ptr::null()
            ) == 0,
            "mount: {}",
            Error::last_os_error()
        );
    }
    ensure!(fs::metadata(DB)?.len() == (PAGES * PAGE) as u64);
    println!("UKV_FS ext4 vda={} ro=1 pages={PAGES}", id.trim());
    Ok(())
}

fn device() -> Result<[u64; 2]> {
    let start = Instant::now();
    loop {
        let v: Vec<u64> = fs::read_to_string("/sys/class/block/vda/stat")?
            .split_whitespace()
            .map(|s| s.parse())
            .collect::<Result<_, _>>()?;
        if v[8] == 0 {
            return Ok([v[0], v[2]]);
        }
        ensure!(start.elapsed().as_secs() < 1, "I/O did not drain");
        sleep(Duration::from_micros(50));
    }
}

fn faults(path: &str) -> Result<[u64; 2]> {
    let s = fs::read_to_string(path)?;
    let fields: Vec<_> = s
        .rsplit_once(')')
        .context("stat")?
        .1
        .split_whitespace()
        .collect();
    Ok([fields[7].parse()?, fields[9].parse()?])
}

// Retain an untouched mapping for mincore, separate from all server VMAs.
struct Monitor {
    file: File,
    addr: *mut libc::c_void,
}
impl Drop for Monitor {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.addr, PAGES * PAGE);
        }
    }
}
impl Monitor {
    fn open() -> Result<Self> {
        let file = File::open(DB)?;
        let addr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                PAGES * PAGE,
                libc::PROT_READ,
                libc::MAP_PRIVATE,
                file.as_raw_fd(),
                0,
            )
        };
        ensure!(addr != libc::MAP_FAILED);
        Ok(Self { file, addr })
    }

    fn residency(&self) -> Result<[usize; 3]> {
        let mut bits = vec![0u8; PAGES];
        ensure!(unsafe { libc::mincore(self.addr, PAGES * PAGE, bits.as_mut_ptr()) } == 0);
        let count = |s: &[u8]| s.iter().filter(|b| **b & 1 != 0).count();
        let index = (0..8)
            .map(|i| count(&bits[1 + i * TABLE..1 + i * TABLE + INDEX]))
            .sum();
        let first = count(&bits[1..1 + INDEX + 2]);
        Ok([count(&bits), index, first])
    }

    // Each numeric fixture row spans two pages. Count exactly how many
    // of those pages are already cached before issuing its burst.
    fn record_pages(&self, key: u64) -> Result<usize> {
        let k = key as usize;
        ensure!(k < MISS as usize);
        let p = 1 + (k % 8) * TABLE + INDEX + (k / 8) * (PAGE + 16) / PAGE;
        let mut bits = [0u8; 2];
        // SAFETY: both pages are in this validated file mapping.
        ensure!(
            unsafe { libc::mincore(self.addr.add(p * PAGE), 2 * PAGE, bits.as_mut_ptr()) } == 0
        );
        Ok(bits.iter().filter(|v| **v & 1 != 0).count())
    }

    fn drop_pages(&self, off: usize, len: usize) -> Result<()> {
        let rc = unsafe {
            libc::posix_fadvise(
                self.file.as_raw_fd(),
                (off * PAGE) as i64,
                (len * PAGE) as i64,
                libc::POSIX_FADV_DONTNEED,
            )
        };
        ensure!(rc == 0, "fadvise: {}", Error::from_raw_os_error(rc));
        Ok(())
    }

    fn isolate_edges(&self) -> Result<()> {
        // An earlier sequential scan can leave a large folio shared by
        // an index and its records. Create exact 4 KiB boundaries before
        // validation. The server uses a separate, unmodified file handle.
        device()?;
        for _ in 0..30 {
            self.drop_pages(0, 0)?;
            if self.residency()? == [0, 0, 0] {
                break;
            }
            sleep(Duration::from_millis(2));
        }
        ensure!(self.residency()? == [0, 0, 0]);
        ensure!(
            unsafe { libc::posix_fadvise(self.file.as_raw_fd(), 0, 0, libc::POSIX_FADV_RANDOM) }
                == 0
        );
        for t in 0..8 {
            for p in [1, INDEX] {
                let off = ((t * TABLE + p) * PAGE) as u64;
                self.file.read_exact_at(&mut [0u8; PAGE], off)?;
            }
        }
        let b = self.residency()?;
        ensure!(b == [16, 16, 2], "boundary pages: {b:?}");
        Ok(())
    }

    fn prepare(&self, state: &str, mode: &str, pid: u32) -> Result<[usize; 3]> {
        device()?;
        if state == "stale" {
            pageout(pid)?;
        }
        for _ in 0..30 {
            if state == "cold" {
                self.drop_pages(0, 0)?;
            } else if state == "known" || state == "stale" {
                for t in 1..8 {
                    self.drop_pages(1 + t * TABLE, INDEX)?;
                }
            }
            let bits = self.residency()?;
            let ok = match state {
                "warm" | "ready" => bits == [PAGES, 8 * INDEX, INDEX + 2],
                "cold" if mode == "locked" => bits == [8 * INDEX, 8 * INDEX, INDEX],
                "cold" => bits == [0, 0, 0],
                "known" | "stale" => bits == [PAGES - 7 * INDEX, INDEX, INDEX + 2],
                _ => false,
            };
            if ok {
                return Ok(bits);
            }
            sleep(Duration::from_millis(2));
        }
        anyhow::bail!("residency {mode} {state}: {:?}", self.residency()?)
    }
}

// Force one specific failure mode of a hint. The PID is the test server's
// live child handle. Only page-aligned index VMAs over this fixture qualify.
fn pageout(pid: u32) -> Result<()> {
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    ensure!(fd >= 0, "pidfd: {}", Error::last_os_error());
    let fd = unsafe { OwnedFd::from_raw_fd(fd as i32) };
    let mut ranges = Vec::new();
    for line in fs::read_to_string(format!("/proc/{pid}/maps"))?.lines() {
        let f: Vec<_> = line.split_whitespace().collect();
        if f.last() != Some(&DB) {
            continue;
        }
        let off = usize::from_str_radix(f[2], 16)?;
        if off == PAGE {
            continue;
        }
        ensure!(f[1] == "r--p" && (1..8).any(|t| off == (1 + t * TABLE) * PAGE));
        let (a, b) = f[0].split_once('-').context("VMA")?;
        let start = usize::from_str_radix(a, 16)?;
        let len = usize::from_str_radix(b, 16)? - start;
        ensure!(len == INDEX * PAGE);
        ranges.push(libc::iovec {
            iov_base: start as *mut _,
            iov_len: len,
        });
    }
    ensure!(ranges.len() == 7, "missing advisory mapping");
    let got = unsafe {
        libc::syscall(
            libc::SYS_process_madvise,
            fd.as_raw_fd(),
            ranges.as_ptr(),
            ranges.len(),
            libc::MADV_PAGEOUT,
            0,
        )
    };
    ensure!(
        got == (7 * INDEX * PAGE) as i64,
        "pageout {got}: {}",
        Error::last_os_error()
    );
    Ok(())
}

fn start_query(id: u64, key: u64) -> [u8; 26] {
    let mut q = [0; 26];
    q[..8].copy_from_slice(&id.to_be_bytes());
    q[8..16].copy_from_slice(&2000u64.to_be_bytes());
    q[16..18].copy_from_slice(&8u16.to_be_bytes());
    q[18..].copy_from_slice(&key.to_be_bytes());
    q
}

struct Reply {
    buf: [u8; FRAME],
    want: usize,
    got: usize,
    begin: u64,
    elapsed: u64,
}

// Independent TCP streams. Drain complete replies in readiness order, then
// verify every byte after stopping all timers, including late answers.
fn burst(
    sockets: &mut [TcpStream],
    keys: &[u64],
    id: u64,
    gap_ns: u64,
) -> Result<(Vec<u64>, Vec<u64>)> {
    let n = keys.len();
    let reqs: Vec<_> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| start_query(id + i as u64, *k))
        .collect();
    let mut replies: Vec<_> = keys
        .iter()
        .map(|k| Reply {
            buf: [0; FRAME],
            want: if *k == MISS { 13 } else { FRAME },
            got: 0,
            begin: 0,
            elapsed: 0,
        })
        .collect();
    let mut events: Vec<_> = sockets[..n]
        .iter()
        .map(|s| libc::pollfd {
            fd: s.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        })
        .collect();
    let epoch = Instant::now();
    let now = || epoch.elapsed().as_nanos() as u64;
    for i in 0..n {
        if gap_ns != 0 && i == 1 {
            while now() - replies[0].begin < gap_ns {
                std::hint::spin_loop();
            }
        }
        replies[i].begin = now();
        sockets[i].write_all(&reqs[i])?;
    }
    let mut done = 0;
    while done < n {
        ensure!(
            now() < 2_000_000_000 && unsafe { libc::poll(events.as_mut_ptr(), n as _, 2000) } > 0,
            "response timeout: {done} of {n}"
        );
        for (i, e) in events.iter_mut().enumerate() {
            if e.revents == 0 {
                continue;
            }
            let r = &mut replies[i];
            match sockets[i].read(&mut r.buf[r.got..r.want]) {
                Ok(0) => anyhow::bail!("unexpected EOF"),
                Ok(m) => r.got += m,
                Err(err) if err.kind() == ErrorKind::WouldBlock => continue,
                Err(err) => return Err(err.into()),
            }
            if r.got == r.want {
                r.elapsed = now() - r.begin;
                done += 1;
                e.fd = -1;
            }
        }
    }
    let mut expected = [0; PAGE];
    for (i, r) in replies.iter().enumerate() {
        ensure!(
            r.buf[..8] == (id + i as u64).to_be_bytes() && r.buf[8] == u8::from(keys[i] == MISS)
        );
        ensure!(r.buf[9..13] == ((r.want - 13) as u32).to_be_bytes());
        if keys[i] != MISS {
            pattern(keys[i], &mut expected);
            ensure!(r.buf[13..] == expected);
        }
    }
    Ok((
        replies.iter().map(|r| r.begin).collect(),
        replies.iter().map(|r| r.elapsed).collect(),
    ))
}

fn keys(seed: u64) -> Vec<u64> {
    let mut v: Vec<_> = (0..MISS).collect();
    let mut s = seed;
    for i in (1..v.len()).rev() {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        v.swap(i, s as usize % (i + 1));
    }
    v
}

// Reset once per server. The second and third passes deliberately retain
// the first pass's bitmap, file cache and page tables. Only burst() is timed.
fn record_pass(
    m: &Monitor,
    query_stat: &str,
    process_stat: &str,
    sockets: &mut [TcpStream],
    keys: &[u64],
    id: &mut u64,
) -> Result<Value> {
    let mut ns = Vec::with_capacity(keys.len());
    let mut cached = [0usize; 3];
    let mut span = Vec::new();
    let [ops, sectors] = device()?;
    let [minor, major] = faults(query_stat)?;
    let [proc_minor, proc_major] = faults(process_stat)?;
    for batch in keys.chunks_exact(sockets.len()) {
        for key in batch {
            cached[m.record_pages(*key)?] += 1;
        }
        let (issued, elapsed) = burst(sockets, batch, *id, 0)?;
        *id += batch.len() as u64;
        span.push(issued[batch.len() - 1] - issued[0]);
        ns.extend(elapsed);
    }
    let [mi, ma] = faults(query_stat)?;
    let [proc_mi, proc_ma] = faults(process_stat)?;
    let [op, se] = device()?;
    Ok(json!({"cached":cached, "ops":op-ops, "sectors":se-sectors,
        "minor":mi-minor, "major":ma-major, "process_minor":proc_mi-proc_minor,
        "process_major":proc_ma-proc_major, "ns":ns, "issue_span_ns":span}))
}

fn trial(c: &Value, m: &Monitor) -> Result<Value> {
    let mode = c["mode"].as_str().context("mode")?;
    let state = c["state"].as_str().context("state")?;
    let paired = !matches!(state, "warm" | "cold");
    let width = c["width"].as_u64().context("width")? as usize;
    let count = c["bursts"].as_u64().context("bursts")? as usize;
    let seed = c["seed"].as_u64().context("seed")?;
    let records = c.get("record_mode").and_then(Value::as_str);
    let mut cmd = program(
        if mode == "ebpf" {
            "/uring-ebpf"
        } else {
            "/uring-kv"
        },
        SERVER,
    );
    cmd.args([
        "serve",
        DB,
        "--clients",
        &width.to_string(),
        "--addr",
        "127.0.0.1:0",
        "--cpu-map",
        "0,2,4,6,8",
        "--target-us",
        &c["target"].to_string(),
    ]);
    match mode {
        "locked" => {
            cmd.args(["--lsm-index", "locked"]);
        }
        "fences" => {
            cmd.arg("--lsm-fences");
        }
        "advisory" => {
            cmd.args(["--lsm-index", "advisory", "--index-pages", "96"]);
        }
        "buffered" | "ebpf" => {}
        _ => anyhow::bail!("unknown mode"),
    }
    if let Some(reader) = records {
        ensure!(mode == "locked" && !paired && count * width <= MISS as usize);
        cmd.args(["--lsm-fences", "--lsm-records", reader]);
    }
    let mut server = cmd.spawn()?;
    let pid = server.id();
    let mut out = BufReader::new(server.stdout.take().context("stdout")?);
    let mut line = String::new();
    out.read_line(&mut line)?;
    let hello: Value = serde_json::from_str(&line).context("listen")?;
    let mut sockets = Vec::new();
    for _ in 0..width {
        let s = TcpStream::connect(hello["listen"].as_str().context("address")?)?;
        s.set_nodelay(true)?;
        s.set_nonblocking(true)?;
        sockets.push(s);
    }
    let mut tid = None;
    for dir in fs::read_dir(format!("/proc/{pid}/task"))? {
        let entry = dir?;
        if fs::read_to_string(entry.path().join("comm"))?.trim() == "kv-query" {
            tid = Some(entry.file_name().to_string_lossy().parse::<u32>()?);
        }
    }
    let tid = tid.context("query thread")?;
    let query_stat = format!("/proc/{pid}/task/{tid}/stat");
    let process_stat = format!("/proc/{pid}/stat");
    if state != "cold" {
        // Read the guest file explicitly, separately from server validation.
        let mut file = File::open(DB)?;
        let mut chunk = vec![0u8; 1 << 20];
        while file.read(&mut chunk)? > 0 {}
        ensure!(m.residency()? == [PAGES, INDEX * 8, INDEX + 2]);
    }
    let mut id = 1;
    if matches!(state, "stale" | "ready") {
        for _ in 0..3 {
            burst(&mut sockets, &[MISS], id, 0)?;
            id += 1;
        }
    }
    for _ in 0..24 {
        // A range miss warms the TCP path without setting a record bit.
        let key = if records.is_some() { MISS } else { 0 };
        burst(&mut sockets, &[key], id, 0)?;
        id += 1;
    }
    let primers = id - 1;
    if records.is_some() {
        let readahead_kib = fs::read_to_string(READAHEAD)?.trim().parse::<u64>()?;
        let before = m.prepare(state, mode, pid)?;
        let random = keys(seed);
        let batch = &random[..count * width];
        let mut passes = Vec::new();
        for _ in 0..3 {
            passes.push(record_pass(
                m,
                &query_stat,
                &process_stat,
                &mut sockets,
                batch,
                &mut id,
            )?);
        }
        drop(sockets);
        let result: Value = serde_json::from_reader(out)?;
        ensure!(server.wait()?.success() && result["stats"]["completed"] == id - 1);
        return Ok(
            json!({"config":c, "hello":hello, "server":result, "primers":primers,
            "read_ahead_kib":readahead_kib, "before":before, "keys":batch, "passes":passes}),
        );
    }
    let (residency, gap_ns) = match state {
        "gap19" => ("known", 19_000),
        "gap500" => ("known", 500_000),
        _ => (state, if paired { 19_000 } else { 0 }),
    };
    let mut rows = Vec::new();
    let random = keys(seed);
    for b in 0..count {
        let batch = if paired {
            &[MISS, 0][..]
        } else {
            &random[b * width..(b + 1) * width]
        };
        let before = m.prepare(residency, mode, pid)?;
        let [ops, sectors] = device()?;
        let [minor, major] = faults(&query_stat)?;
        let (issued, ns) = burst(&mut sockets, batch, id, gap_ns)?;
        id += width as u64;
        let [mi, ma] = faults(&query_stat)?;
        let [op, se] = device()?;
        let after = m.residency()?;
        rows.push(json!({"before":before,"after":after,"ops":op-ops,
            "sectors":se-sectors,"minor":mi-minor,"major":ma-major,"keys":batch,"issued":issued,"ns":ns}));
    }
    drop(sockets);
    let server_result: Value = serde_json::from_reader(out)?;
    ensure!(server.wait()?.success() && server_result["stats"]["completed"] == id - 1);
    Ok(json!({"config":c,"hello":hello,"server":server_result,"primers":primers,"bursts":rows}))
}

fn run() -> Result<()> {
    setup()?;
    mount_disk()?;
    pin(0, &[10])?;
    let plan: Vec<Value> = serde_json::from_slice(&fs::read("/ukv-plan.json")?)?;
    if let Some(kib) = plan.first().and_then(|c| c["guest_readahead_kib"].as_u64()) {
        // Guest PID 1, after mount_disk verified the private read-only vda.
        // Set this before opening any file handles for validation or queries.
        ensure!(std::process::id() == 1 && kib <= 16384 && kib.is_multiple_of(4));
        ensure!(
            plan.iter()
                .all(|c| c["record_mode"].is_string() && c["guest_readahead_kib"] == kib)
        );
        fs::write(READAHEAD, format!("{kib}\n"))?;
        ensure!(fs::read_to_string(READAHEAD)?.trim().parse::<u64>()? == kib);
    }
    let m = Monitor::open()?;
    let mut isolated = false;
    for (i, c) in plan.iter().enumerate() {
        println!("UKV_START {i} {} {}", c["mode"], c["state"]);
        if !isolated && (c["state"] != "cold" || c["mode"] == "locked") {
            m.isolate_edges()?;
            isolated = true;
        }
        output(&trial(c, &m).with_context(|| format!("case {i} {c}"))?)?;
        if c["state"] == "cold" && c["mode"] != "locked" {
            isolated = false;
        }
    }
    Ok(())
}
