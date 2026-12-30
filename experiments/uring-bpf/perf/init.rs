//! Runs only as PID 1 in the diskless guest. Suppress serial traffic during trials.
mod pmu;
mod redis;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs,
    io::{BufRead, BufReader, Error, Write},
    mem::{size_of, zeroed},
    os::unix::process::CommandExt,
    process::{Command, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

#[derive(Serialize, Deserialize, Debug)]
struct Case {
    name: String,
    mode: String,
    connections: usize,
    records: u64,
    bytes: usize,
    tables: usize,
    rate: u64,
    miss: u64,
    ms: u64,
    seed: u64,
}

const SERVER: &[usize] = &[0, 2, 4, 6, 8];
const CLIENT: &[usize] = &[10, 11, 12, 13, 14, 15];

fn pin(tid: i32, cpus: &[usize]) -> std::io::Result<()> {
    unsafe {
        let mut set = zeroed();
        for &cpu in cpus {
            libc::CPU_SET(cpu, &mut set);
        }
        if libc::sched_setaffinity(tid, size_of::<libc::cpu_set_t>(), &set) != 0 {
            return Err(Error::last_os_error());
        }
    }
    Ok(())
}

fn setup() -> Result<()> {
    ensure!(std::process::id() == 1, "guest init only");
    unsafe {
        for (dir, kind) in [(c"/proc", c"proc"), (c"/sys", c"sysfs")] {
            ensure!(
                libc::mount(
                    kind.as_ptr(),
                    dir.as_ptr(),
                    kind.as_ptr(),
                    0,
                    std::ptr::null()
                ) == 0,
                "mount {dir:?}: {}",
                Error::last_os_error()
            );
        }
        for (which, n) in [
            (libc::RLIMIT_NOFILE, 65536),
            (libc::RLIMIT_MEMLOCK, libc::RLIM_INFINITY),
        ] {
            ensure!(
                libc::setrlimit(
                    which,
                    &libc::rlimit {
                        rlim_cur: n,
                        rlim_max: n
                    }
                ) == 0,
                "setrlimit: {}",
                Error::last_os_error()
            );
        }
        let fd = libc::socket(libc::AF_INET, libc::SOCK_DGRAM, 0);
        let mut ifr: libc::ifreq = zeroed();
        ifr.ifr_name[0] = b'l' as _;
        ifr.ifr_name[1] = b'o' as _;
        ensure!(
            fd >= 0 && libc::ioctl(fd, libc::SIOCGIFFLAGS, &mut ifr) == 0,
            "read lo flags"
        );
        ifr.ifr_ifru.ifru_flags |= libc::IFF_UP as i16;
        ensure!(
            libc::ioctl(fd, libc::SIOCSIFFLAGS, &ifr) == 0,
            "bring up lo: {}",
            Error::last_os_error()
        );
        libc::close(fd);
    }
    if std::path::Path::new("/empty.ext4").exists() {
        use std::os::fd::AsRawFd;
        let rw = |p: &str| fs::OpenOptions::new().read(true).write(true).open(p);
        let disk = rw("/empty.ext4")?;
        let dev = rw("/dev/loop0")?;
        unsafe {
            ensure!(
                libc::ioctl(dev.as_raw_fd(), 0x4c00, disk.as_raw_fd()) == 0,
                "LOOP_SET_FD: {}",
                Error::last_os_error()
            );
            ensure!(
                libc::mount(
                    c"/dev/loop0".as_ptr(),
                    c"/tmp".as_ptr(),
                    c"ext4".as_ptr(),
                    libc::MS_NOATIME,
                    std::ptr::null()
                ) == 0,
                "mount ext4: {}",
                Error::last_os_error()
            );
        }
    }
    let mut fs: libc::statfs = unsafe { zeroed() };
    ensure!(
        unsafe { libc::statfs(c"/tmp".as_ptr(), &mut fs) } == 0,
        "statfs"
    );
    println!("UKV_FS type=0x{:x}", fs.f_type);
    pin(0, &[1])?;
    println!(
        "UKV_BOOT {} online={} ticks={}",
        fs::read_to_string("/proc/sys/kernel/osrelease")?.trim(),
        fs::read_to_string("/sys/devices/system/cpu/online")?.trim(),
        unsafe { libc::sysconf(libc::_SC_CLK_TCK) }
    );
    Ok(())
}

fn ids(pid: u32) -> Result<Vec<i32>> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(format!("/proc/{pid}/task"))? {
        ids.push(entry?.file_name().to_string_lossy().parse()?);
    }
    ids.sort_unstable();
    Ok(ids)
}

fn sample(tids: &[i32], cli: u32, epoch: Instant) -> Result<Value> {
    let mut threads = Vec::new();
    let elapsed = epoch.elapsed().as_nanos() as u64;
    for (i, t) in tids.iter().enumerate() {
        let pid = if i < SERVER.len() {
            tids[0]
        } else {
            cli as i32
        };
        let s = fs::read_to_string(format!("/proc/{pid}/task/{t}/stat"))?;
        let (name, fields) = s.rsplit_once(')').context("bad stat")?;
        let fields: Vec<_> = fields.split_whitespace().collect();
        let field = |i: usize| fields[i - 3].parse::<u64>();
        let rt = fs::read_to_string(format!("/proc/{t}/schedstat"))?;
        let runtime = rt
            .split_whitespace()
            .next()
            .context("no schedstat")?
            .parse::<u64>()?;
        threads.push(json!([
            t,
            name.split_once('(').unwrap().1,
            field(39)?,
            runtime,
            field(14)?,
            field(15)?
        ]));
    }
    let sys = fs::read_to_string("/proc/stat")?;
    let cpus: Vec<Vec<u64>> = sys
        .lines()
        .skip(1)
        .take(16)
        .map(|s| {
            s.split_whitespace()
                .skip(1)
                .map(|i| i.parse().unwrap())
                .collect()
        })
        .collect();
    let io = fs::read_to_string(format!("/proc/{}/io", tids[0]))?;
    let read_bytes: u64 = io
        .lines()
        .find_map(|l| l.strip_prefix("read_bytes: "))
        .context("read_bytes")?
        .parse()?;
    Ok(json!([elapsed, threads, cpus, read_bytes]))
}

fn kv(cpus: &'static [usize]) -> Command {
    program("/uring-kv", cpus)
}

fn program(exe: &str, cpus: &'static [usize]) -> Command {
    let mut c = Command::new(exe);
    c.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    unsafe {
        c.pre_exec(move || pin(0, cpus));
    }
    c
}

fn trial(c: &Case, file: &str) -> Result<Value> {
    let mut cmd = kv(SERVER);
    cmd.args([
        "serve",
        file,
        "--addr",
        "127.0.0.1:0",
        "--clients",
        &c.connections.to_string(),
        "--target-us",
        "700",
        "--cpu-map",
        "0,2,4,6,8",
    ]);
    if !matches!(c.mode.as_str(), "rust" | "hash") {
        cmd.env("UKV_LOOKUP", &c.mode);
    }
    let mut srv = cmd.spawn().context("serve")?;
    let mut server = BufReader::new(srv.stdout.take().unwrap()).lines();
    let hello: Value = serde_json::from_str(&server.next().context("missing ready")??)?;
    let tasks = ids(srv.id())?;
    let mut pmu = if c.name.starts_with("pmu-") {
        ensure!(
            fs::read_to_string(format!("/proc/{}/comm", tasks[1]))?.trim() == "kv-query",
            "wrong counter target"
        );
        Some(if c.name.starts_with("pmu-cpu-") {
            pmu::Counters::open(-1, 2)?
        } else {
            pmu::Counters::open(tasks[1], -1)?
        })
    } else {
        None
    };
    let (rows, cpu) = bench(c, tasks, hello["listen"].as_str().context("addr")?)?;
    let final_row: Value = serde_json::from_str(&server.next().context("missing final")??)?;
    ensure!(srv.wait()?.success(), "server failure");
    let mut result = json!({"config":c,"hello":hello,"server":final_row,"rows":rows,"cpu":cpu});
    if let Some(counters) = &mut pmu {
        result["pmu"] = counters.read()?;
    }
    Ok(result)
}

fn bench(c: &Case, mut tasks: Vec<i32>, addr: &str) -> Result<(Vec<Value>, Vec<Value>)> {
    ensure!(tasks.len() == SERVER.len(), "server threads {tasks:?}");
    let n = CLIENT.len().min(c.connections);
    let exe = if c.mode == "redis" {
        "/bench-redis"
    } else {
        "/uring-kv"
    };
    let mut cli = program(exe, CLIENT)
        .args([
            "bench",
            "--addr",
            addr,
            "--connections",
            &c.connections.to_string(),
            "--generators",
            &n.to_string(),
            "--bytes",
            &c.bytes.to_string(),
            "--records",
            &c.records.to_string(),
            "--rates",
            &format!("{0},{0}", c.rate),
            "--phase-ms",
            &c.ms.to_string(),
            "--sample-ms",
            "100",
            "--miss-every",
            &c.miss.to_string(),
            "--seed",
            &c.seed.to_string(),
        ])
        .spawn()
        .context("bench")?;
    let launch = Instant::now();
    let threads = loop {
        let threads = ids(cli.id())?;
        if threads.len() == n + 1 {
            break threads;
        }
        ensure!(
            cli.try_wait()?.is_none() && launch.elapsed().as_secs() < 20,
            "load generator startup"
        );
        sleep(Duration::from_millis(1));
    };
    for (&t, &cpu) in threads[1..].iter().zip(CLIENT) {
        pin(t, &[cpu])?;
    }
    tasks.extend_from_slice(&threads[1..]);
    // Generators start together after all sockets connect. Stay inside phase 2.
    let epoch = Instant::now();
    let mut cpu = Vec::new();
    for ms in [c.ms + 100, 2 * c.ms - 100] {
        sleep(Duration::from_millis(ms).saturating_sub(epoch.elapsed()));
        cpu.push(sample(&tasks, cli.id(), epoch)?);
    }
    let out = cli.wait_with_output()?;
    ensure!(out.status.success(), "client {}", out.status);
    let rows: Vec<Value> = out
        .stdout
        .lines()
        .map(|s| Ok(serde_json::from_str(&s?)?))
        .collect::<Result<_>>()?;
    Ok((rows, cpu))
}

// Keep complete results without guest disks or host networking.
#[link(name = "z")]
unsafe extern "C" {
    fn compressBound(n: usize) -> usize;
    fn compress2(dst: *mut u8, len: *mut usize, src: *const u8, n: usize, level: i32) -> i32;
}

fn output(data: &Value) -> Result<()> {
    let input = serde_json::to_vec(data)?;
    let mut len = unsafe { compressBound(input.len()) };
    let mut buf = vec![0u8; len];
    ensure!(
        unsafe { compress2(buf.as_mut_ptr(), &mut len, input.as_ptr(), input.len(), 1) } == 0,
        "zlib"
    );
    let mut out = std::io::stdout().lock();
    for part in buf[..len].chunks(1024) {
        let mut s = String::from("UKV_DATA ");
        use std::fmt::Write;
        for b in part {
            write!(s, "{b:02x}")?;
        }
        writeln!(out, "{s}")?;
    }
    writeln!(out, "UKV_END")?;
    Ok(())
}

fn run() -> Result<()> {
    setup()?;
    let plan: Vec<Case> = serde_json::from_slice(&fs::read("/ukv-plan.json")?)?;
    let mut control = if plan.iter().any(|c| c.name.starts_with("pmu-")) {
        Some(pmu::check()?)
    } else {
        None
    };
    let trace = plan.iter().any(|c| c.name.starts_with("trace-"));
    let event = "/sys/kernel/tracing/events/io_uring/io_uring_queue_async_work";
    if trace {
        ensure!(
            unsafe {
                libc::mount(
                    c"tracefs".as_ptr(),
                    c"/sys/kernel/tracing".as_ptr(),
                    c"tracefs".as_ptr(),
                    0,
                    std::ptr::null(),
                )
            } == 0,
            "mount guest tracefs: {}",
            Error::last_os_error()
        );
    }
    let mut built = BTreeSet::new();
    for (i, c) in plan.iter().enumerate() {
        let file = format!("/tmp/data-{}-{}-{}", c.records, c.bytes, c.tables);
        if built.insert(file.clone()) {
            let mut cmd = kv(CLIENT);
            if c.tables == 0 {
                cmd.arg("build");
            } else {
                cmd.args(["lsm-build", "--tables", &c.tables.to_string()]);
            }
            let status = cmd
                .args([
                    &file,
                    "--records",
                    &c.records.to_string(),
                    "--bytes",
                    &c.bytes.to_string(),
                ])
                .stdout(Stdio::null())
                .status()?;
            ensure!(status.success(), "create {file}");
        }
        println!("UKV_START {i} {} {} {}", c.name, c.mode, c.seed);
        if trace {
            fs::OpenOptions::new()
                .write(true)
                .open(format!("{event}/trigger"))?
                .write_all(b"hist:keys=opcode\n")?;
        }
        let result = if c.mode == "redis" {
            redis::trial(c, &file)
        } else {
            trial(c, &file)
        };
        let mut data = result.with_context(|| format!("trial {i}"))?;
        if trace {
            data["async_work"] = json!(fs::read_to_string(format!("{event}/hist"))?);
            fs::OpenOptions::new()
                .write(true)
                .open(format!("{event}/trigger"))?
                .write_all(b"!hist:keys=opcode\n")?;
        }
        if let Some(check) = control.take() {
            data["pmu_control"] = check;
        }
        output(&data)?;
    }
    Ok(())
}

fn main() {
    if std::process::id() != 1 {
        eprintln!("guest only");
        std::process::exit(1);
    }
    match run() {
        Ok(()) => println!("UKV_PERF PASS"),
        Err(err) => println!("UKV_PERF FAIL {err:#}"),
    }
    loop {
        unsafe {
            libc::pause();
        }
    }
}
