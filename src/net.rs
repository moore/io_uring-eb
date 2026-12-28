use std::os::fd::{AsFd, OwnedFd};

use rustix::{
    buffer::spare_capacity,
    event::{
        Timespec,
        epoll::{self, Event, EventData},
    },
    io::{Errno, Result},
};

pub use rustix::event::epoll::EventFlags as Interest;

pub const MAX_CONNECTIONS: usize = 65_536;

// Level triggering lets each stream do bounded work without losing the
// next wakeup when there are more bytes than fit in one turn.
pub struct Reactor(OwnedFd);

impl Reactor {
    pub fn new() -> Result<Self> {
        epoll::create(epoll::CreateFlags::CLOEXEC).map(Self)
    }

    pub fn add(&self, socket: impl AsFd, id: usize) -> Result<()> {
        epoll::add(&self.0, socket, EventData::new_u64(id as u64), Interest::IN)
    }

    pub fn add_writer(&self, socket: impl AsFd, id: usize) -> Result<()> {
        epoll::add(
            &self.0,
            socket,
            EventData::new_u64(id as u64),
            Interest::OUT,
        )
    }

    pub fn change(&self, socket: impl AsFd, id: usize, events: Interest) -> Result<()> {
        epoll::modify(&self.0, socket, EventData::new_u64(id as u64), events)
    }

    pub fn remove(&self, socket: impl AsFd) -> Result<()> {
        epoll::delete(&self.0, socket)
    }

    pub fn wait(&self, events: &mut Vec<Event>, timeout: Option<&Timespec>) -> Result<()> {
        events.clear();
        loop {
            match epoll::wait(&self.0, spare_capacity(events), timeout) {
                Err(Errno::INTR) => continue,
                result => return result.map(|_| ()),
            }
        }
    }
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
