//! Guest init, CPU affinity and serial transport. No network device or sockets.
use super::*;
pub(super) fn pin(tid: i32, cpus: &[usize]) -> std::io::Result<()> {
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

pub(super) fn setup() -> Result<()> {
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

// Keep complete results without guest disks or host networking.
#[link(name = "z")]
unsafe extern "C" {
    fn compressBound(n: usize) -> usize;
    fn compress2(dst: *mut u8, len: *mut usize, src: *const u8, n: usize, level: i32) -> i32;
}

pub(super) fn output(data: &Value) -> Result<()> {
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

pub(super) fn storage() -> Result<(u64, u64)> {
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
