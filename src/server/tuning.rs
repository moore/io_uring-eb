//! Machine-local estimates used only at startup. A probe is a hint for the
//! first requests, not a measurement of the real client's round trip.
use std::{
    io::{self, Read, Write},
    net::{Ipv4Addr, TcpListener, TcpStream},
    time::{Duration, Instant},
};

use serde::Serialize;

// The normal CLI never registers these arguments. Tests and the separate
// experiment build can isolate one choice without forking the server.
#[derive(Debug, Default)]
#[cfg_attr(any(test, feature = "tuning-lab"), derive(clap::Args))]
pub(super) struct Fixed {
    #[cfg_attr(any(test, feature = "tuning-lab"), arg(long))]
    pub initial_limit: Option<usize>,
    #[cfg_attr(any(test, feature = "tuning-lab"), arg(long))]
    pub max_outstanding: Option<usize>,
}

#[derive(Debug, Default, Serialize)]
pub(super) struct Calibration {
    pub probe_us: u64,
    pub send_ns: Option<u64>,
}

impl Calibration {
    pub fn measure(frame_bytes: usize) -> Self {
        let start = Instant::now();
        let end = start + Duration::from_millis(250);
        let send_ns = socket_cost(frame_bytes, end).ok();
        Self {
            probe_us: start.elapsed().as_micros() as u64,
            send_ns,
        }
    }

    // The cost includes draining the peer and is an approximate pace.
    // Round the estimate up to the next power of two to keep small timing
    // differences from changing the seed. The caller allows at most one
    // response pool of work until we have actual retirement measurements.
    pub fn initial(&self, target_us: u64, writers: usize, depth: usize, ceiling: usize) -> usize {
        let Some(cost) = self.send_ns else {
            return depth.min(ceiling);
        };
        let slots = u128::from(target_us) * 1000 * writers as u128 / u128::from(cost);
        slots.next_power_of_two().min(ceiling as u128) as usize
    }
}

fn socket_cost(frame_bytes: usize, end: Instant) -> io::Result<u64> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    listener.set_nonblocking(true)?;
    let left = end.saturating_duration_since(Instant::now());
    let mut rx = TcpStream::connect_timeout(&listener.local_addr()?, left)?;
    let mut tx = listener.accept()?.0;
    tx.set_nodelay(true)?;
    tx.set_nonblocking(true)?;
    rx.set_nonblocking(true)?;

    // One local send and the peer's drain. A short or blocked exchange
    // invalidates the hint. Avoid large, unbounded preflight transfers.
    let data = vec![0; frame_bytes.min(8192)];
    let mut dst = vec![0; data.len()];
    median_cost(end, || {
        tx.write_all(&data)?;
        rx.read_exact(&mut dst)
    })
}

fn median_cost(end: Instant, mut operation: impl FnMut() -> io::Result<()>) -> io::Result<u64> {
    const GROUP: u128 = 32;
    let mut samples = [0; 5];
    for sample in &mut samples {
        let start = Instant::now();
        if start >= end {
            return Err(io::ErrorKind::TimedOut.into());
        }
        for _ in 0..GROUP {
            operation()?;
        }
        let now = Instant::now();
        if now >= end {
            return Err(io::ErrorKind::TimedOut.into());
        }
        *sample = ((now - start).as_nanos() / GROUP).max(1) as u64;
    }
    samples.sort_unstable();
    Ok(samples[samples.len() / 2])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn estimate_is_bounded_and_has_a_no_probe_path() {
        let mut probe = Calibration::default();
        assert_eq!(probe.initial(700, 2, 32, 8), 8);
        probe.send_ns = Some(10_000);
        assert_eq!(probe.initial(700, 2, 32, 4096), 256);
        assert_eq!(probe.initial(700, 2, 32, 128), 128);
        assert_eq!(probe.initial(1, 1, 32, 128), 1);
        assert!(median_cost(Instant::now(), || panic!("out of time")).is_err());
        assert!(
            median_cost(Instant::now() + Duration::from_secs(1), || Err(
                io::ErrorKind::WouldBlock.into()
            ))
            .is_err()
        );
    }
}
