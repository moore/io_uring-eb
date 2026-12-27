use std::{io, os::fd::RawFd};

pub fn interest(fd: RawFd, events: i16) -> libc::pollfd {
    libc::pollfd {
        fd,
        events,
        revents: 0,
    }
}

pub fn wait(fds: &mut [libc::pollfd], ms: i32) -> io::Result<()> {
    // SAFETY: poll writes only to the supplied array of pollfd structures.
    let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as _, ms) };
    if rc < 0 {
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
        }
        for fd in fds {
            fd.revents = 0;
        }
    }
    Ok(())
}

pub fn cpu_us() -> u64 {
    cpu_clock(libc::CLOCK_PROCESS_CPUTIME_ID)
}

pub fn thread_cpu_us() -> u64 {
    let r = resources(libc::RUSAGE_THREAD);
    micros(r.ru_utime) + micros(r.ru_stime)
}

fn cpu_clock(clock: libc::clockid_t) -> u64 {
    let mut time = std::mem::MaybeUninit::<libc::timespec>::uninit();
    // SAFETY: clock_gettime initializes time on success.
    unsafe {
        assert_eq!(libc::clock_gettime(clock, time.as_mut_ptr()), 0);
        let time = time.assume_init();
        (time.tv_sec * 1_000_000 + time.tv_nsec / 1_000) as u64
    }
}

fn resources(who: libc::c_int) -> libc::rusage {
    let mut data = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage initializes this struct on success.
    unsafe {
        assert_eq!(libc::getrusage(who, data.as_mut_ptr()), 0);
        data.assume_init()
    }
}

fn micros(v: libc::timeval) -> u64 {
    v.tv_sec as u64 * 1_000_000 + v.tv_usec as u64
}

/// Take CPU accounting from the same resource snapshot at reporting time.
/// This needs no extra clock_gettime on the server or its helper.
pub fn usage() -> (u64, serde_json::Value) {
    let thread = resources(libc::RUSAGE_THREAD);
    let process = resources(libc::RUSAGE_SELF);
    let total = micros(process.ru_utime) + micros(process.ru_stime);
    (
        total,
        serde_json::json!({
            "thread_cpu_us": micros(thread.ru_utime) + micros(thread.ru_stime),
            "user_us": micros(process.ru_utime), "system_us": micros(process.ru_stime),
            "voluntary": process.ru_nvcsw, "involuntary": process.ru_nivcsw,
            "thread_voluntary": thread.ru_nvcsw, "thread_involuntary": thread.ru_nivcsw,
        }),
    )
}
