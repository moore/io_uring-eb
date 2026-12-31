//! Park an idle thread in the same epoll wait as its socket or file events.
//! Producers publish work before notifying, once per batch. No syscall on
//! the hot path when the consumer is already running.
use std::{
    os::fd::OwnedFd,
    sync::atomic::{AtomicBool, Ordering::AcqRel},
};

use rustix::{
    event::{EventfdFlags, Timespec, epoll::Event, eventfd},
    io::{Errno, Result, read, write},
};

use crate::net::Reactor;

const WAKE: usize = usize::MAX - 1;

pub(super) struct Bell {
    fd: OwnedFd,
    armed: AtomicBool,
}

impl Bell {
    pub(super) fn new(reactor: &Reactor) -> Result<Self> {
        let fd = eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK)?;
        reactor.add(&fd, WAKE)?;
        Ok(Self {
            fd,
            armed: AtomicBool::new(false),
        })
    }

    pub(super) fn notify(&self) {
        // Pair with the consumer's swap even if it wasn't asleep. A later
        // arm must see the published work when it rechecks its queues.
        if self.armed.swap(false, AcqRel) {
            loop {
                match write(&self.fd, &1u64.to_ne_bytes()) {
                    Err(Errno::INTR) => continue,
                    Ok(_) | Err(Errno::AGAIN) => break,
                    Err(e) => panic!("eventfd notification failed: {e}"),
                }
            }
        }
    }

    pub(super) fn wait(
        &self,
        reactor: &Reactor,
        events: &mut Vec<Event>,
        runnable: impl FnOnce() -> bool,
    ) -> Result<()> {
        self.armed.swap(true, AcqRel);
        let result = if runnable() {
            events.clear();
            Ok(())
        } else {
            self.poll(reactor, events, None)
        };
        // Several workers can notify the same consumer. A second
        // producer may publish after the first has cleared armed, so it
        // sends no event. Acquire its publication even on this disarm.
        self.armed.swap(false, AcqRel);
        result
    }

    pub(super) fn poll(
        &self,
        reactor: &Reactor,
        events: &mut Vec<Event>,
        timeout: Option<&Timespec>,
    ) -> Result<()> {
        reactor.wait(events, timeout)?;
        // A socket or CQE can win the race with a notification. Consume
        // stale wakeups too. The channel is the source of truth.
        if let Some(i) = events.iter().position(|e| e.data.u64() as usize == WAKE) {
            events.swap_remove(i);
            loop {
                match read(&self.fd, &mut [0; 8][..]) {
                    Err(Errno::INTR) => continue,
                    Ok(_) | Err(Errno::AGAIN) => break,
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(())
    }
}
