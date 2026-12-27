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
    let mut time = std::mem::MaybeUninit::<libc::timespec>::uninit();
    // SAFETY: clock_gettime initializes time on success.
    unsafe {
        assert_eq!(
            libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, time.as_mut_ptr()),
            0
        );
        let time = time.assume_init();
        (time.tv_sec * 1_000_000 + time.tv_nsec / 1_000) as u64
    }
}
