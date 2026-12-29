use super::{Calibration, Instant, Serialize, io, median_cost};

// Measure the cost of an empty check and a cross-thread rendezvous.
// The helper terminates before any service socket is published.
#[derive(Debug, Default, Serialize)]
pub(crate) struct WaitCost {
    pub poll_ns: u64,
    pub channel_ns: u64,
    pub wake_ns: u64,
}

impl WaitCost {
    pub(super) fn measure(end: Instant) -> io::Result<Self> {
        if Instant::now() >= end {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let reactor = crate::net::Reactor::new()?;
        let mut events = Vec::with_capacity(1);
        let poll_ns = median_cost(end, || {
            reactor
                .wait(&mut events, Some(&Default::default()))
                .map_err(Into::into)
        })?;
        let (_sender, empty) = crossbeam_channel::bounded::<()>(1);
        let channel_ns = median_cost(end, || {
            let _ = std::hint::black_box(empty.try_recv());
            std::hint::spin_loop();
            Ok(())
        })?;
        let wake_ns = std::thread::scope(|scope| -> io::Result<u64> {
            use std::{
                io::{Read, Write},
                os::unix::net::UnixStream,
            };
            let (mut tx, mut rx) = UnixStream::pair()?;
            let left = end.saturating_duration_since(Instant::now());
            tx.set_read_timeout(Some(left))?;
            tx.set_write_timeout(Some(left))?;
            std::thread::Builder::new()
                .name("kv-probe".into())
                .spawn_scoped(scope, move || {
                    let mut token = [0];
                    while rx.read_exact(&mut token).is_ok() {
                        if rx.write_all(&token).is_err() {
                            break;
                        }
                    }
                })?;
            // Ping and pong each transfer control once. Dropping tx
            // releases the helper, including on error and timeout.
            let round = median_cost(end, || {
                tx.write_all(&[1])?;
                tx.read_exact(&mut [0])
            })?;
            Ok(round.div_ceil(2))
        })?;
        Ok(Self {
            poll_ns,
            channel_ns,
            wake_ns,
        })
    }
}

impl Calibration {
    pub(super) fn idle_turns(&self, writers: usize, target_us: u64, receiver: bool) -> usize {
        let Some(cost) = &self.wait else { return 0 };
        let available = self.allowed_cores.unwrap_or(0).min(self.parallelism);
        if available <= 1 {
            return 0;
        }
        let poll = if receiver {
            cost.poll_ns
        } else {
            cost.channel_ns
        };
        // Once the receiver gives up the CPU, receiving a job and
        // getting its receipt back may each require a wake. Use one
        // complete exchange for the whole cycle, prorated if several
        // roles must share a core.
        let roles = (2 + writers) as u64;
        let cycle = cost.wake_ns * 2;
        let budget = (cycle * roles.min(available as u64) / roles).min(target_us * 1000);
        (budget / poll).min(u16::MAX as u64) as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_costs_respect_affinity_quota_target_and_probe_failures() {
        let mut c = Calibration {
            allowed_cores: Some(4),
            parallelism: 4,
            ..Default::default()
        };
        assert_eq!(c.idle_turns(2, 700, true), 0);
        c.wait = Some(WaitCost {
            poll_ns: 200,
            channel_ns: 20,
            wake_ns: 8000,
        });
        assert_eq!(c.idle_turns(2, 700, true), 80);
        assert_eq!(c.idle_turns(2, 1, true), 5);
        assert_eq!(c.idle_turns(2, 700, false), 800);
        assert_eq!(c.idle_turns(3, 700, false), 640);
        c.parallelism = 2;
        assert_eq!(c.idle_turns(1, 700, false), 533);
        c.parallelism = 1;
        assert_eq!(c.idle_turns(1, 700, false), 0);
        c.parallelism = 4;
        c.allowed_cores = None;
        assert_eq!(c.idle_turns(2, 700, true), 0);
    }

    #[test]
    fn late_probe_starts_no_helper() {
        assert!(WaitCost::measure(Instant::now()).is_err());
    }
}
