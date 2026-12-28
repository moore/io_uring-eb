use std::os::fd::{AsFd, OwnedFd};

use rustix::{
    buffer::spare_capacity,
    event::{
        Timespec,
        epoll::{self, Event, EventData},
    },
    io::{Errno, Result},
};
use tokio::io::unix::AsyncFd;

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

    pub fn change(&self, socket: impl AsFd, id: usize, events: Interest) -> Result<()> {
        epoll::modify(&self.0, socket, EventData::new_u64(id as u64), events)
    }

    pub fn remove(&self, socket: impl AsFd) -> Result<()> {
        epoll::delete(&self.0, socket)
    }

    pub fn wait(&self, events: &mut Vec<Event>, timeout: Option<&Timespec>) -> Result<()> {
        wait(&self.0, events, timeout)
    }

    // Keep the registrations on the server and give Tokio an independent
    // handle to the same event list. Only this future consumes the list.
    pub fn subscribe(&self, capacity: usize) -> std::io::Result<ReadyBatch> {
        let fd = self.0.try_clone()?;
        // SAFETY: AsyncFd owns the open descriptor. OwnedFd cannot replace
        // or close it while registered with the runtime.
        let source = unsafe { AsyncFd::register_with_interest(fd, tokio::io::Interest::READABLE)? };
        Ok(ReadyBatch {
            source,
            events: Vec::with_capacity(capacity),
        })
    }
}

fn wait(fd: &OwnedFd, events: &mut Vec<Event>, timeout: Option<&Timespec>) -> Result<()> {
    events.clear();
    loop {
        match epoll::wait(fd, spare_capacity(events), timeout) {
            Err(Errno::INTR) => continue,
            result => return result.map(|_| ()),
        }
    }
}

pub struct ReadyBatch {
    source: AsyncFd<OwnedFd>,
    events: Vec<Event>,
}

impl ReadyBatch {
    // Tokio parks the server only when neither socket nor local work
    // remains. Keep the wakeup until a nonblocking wait finds no events.
    pub async fn next(&mut self, runnable: bool) -> std::io::Result<&[Event]> {
        let now = Timespec::default();
        let fd = self.source.get_ref();
        if runnable {
            tokio::task::consume_budget().await;
            wait(fd, &mut self.events, Some(&now))?;
        } else {
            loop {
                let mut ready = self.source.readable().await?;
                wait(fd, &mut self.events, Some(&now))?;
                if !self.events.is_empty() {
                    break;
                }
                ready.clear_ready();
            }
        }
        Ok(&self.events)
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
