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
    #[cfg_attr(any(test, feature = "tuning-lab"), arg(long))]
    pub per_connection: Option<usize>,
    #[cfg_attr(any(test, feature = "tuning-lab"), arg(long))]
    pub depth: Option<usize>,
    #[cfg_attr(any(test, feature = "tuning-lab"), arg(long))]
    pub buffers: Option<usize>,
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

// A fixed number of queue slots and a firm byte limit bound all live
// decisions. Keep the generated settings separate from the CLI.
#[derive(Debug, Serialize)]
pub(super) struct Plan {
    pub calibration: Calibration,
    pub frame_bytes: usize,
    pub buffers: usize,
    pub preallocate: usize,
    pub depth: usize,
    pub ring_depth: usize,
    pub per_connection: usize,
    pub writers: usize,
    pub write_batch: usize,
    pub channel_capacity: usize,
    pub initial_limit: usize,
}

impl Plan {
    pub fn resolve(
        cfg: &super::Config,
        frame_bytes: usize,
        calibration: Calibration,
    ) -> anyhow::Result<Self> {
        use super::{BATCH, MAX_CONNECTIONS};
        use anyhow::ensure;
        ensure!(matches!(cfg.writers, 1 | 2), "writers must be 1 or 2");
        ensure!(
            (1..=BATCH).contains(&cfg.write_batch),
            "write-batch must be 1..{BATCH}"
        );
        ensure!(
            (1..=MAX_CONNECTIONS).contains(&cfg.max_connections),
            "max-connections must be 1..{MAX_CONNECTIONS}"
        );
        let allowed = (cfg.outbound / frame_bytes).min(2048);
        ensure!(
            allowed >= 2,
            "two full response frames require --outbound of at least {} bytes",
            2 * frame_bytes
        );
        let buffers = cfg.fixed.buffers.unwrap_or(allowed);
        ensure!(
            (2..=allowed).contains(&buffers),
            "buffers must be 2..{allowed}"
        );
        let per_connection = cfg.fixed.per_connection.unwrap_or(buffers / 2);
        ensure!(
            (1..=buffers / 2).contains(&per_connection),
            "per-connection must be 1..buffers/2"
        );
        let channel_capacity = cfg
            .fixed
            .max_outstanding
            .unwrap_or_else(|| cfg.max_connections.saturating_mul(per_connection).min(4096));
        // Separate the ring allocation (fixed for its lifetime) from the
        // active read limit. Reserve only what the buffers and channels
        // can support. An empty-only snapshot needs no parallel reads.
        let ring_depth = cfg.fixed.depth.unwrap_or_else(|| {
            if frame_bytes == crate::wire::HEADER {
                1
            } else {
                buffers.min(channel_capacity)
            }
        });
        ensure!(
            (1..=buffers).contains(&ring_depth),
            "depth must fit the buffer pool"
        );
        // At startup allow one full dispatch turn. Admitted work also
        // includes replies, so read depth alone must not cap the window.
        let initial_limit = cfg.fixed.initial_limit.unwrap_or_else(|| {
            calibration.initial(
                cfg.admission.target_us,
                cfg.writers,
                ring_depth.isqrt(),
                channel_capacity.min(buffers).min(BATCH),
            )
        });
        // Start with room for reads and replies in equal proportions.
        // A burst of waiting reads can borrow more on the next turn.
        let depth = cfg
            .fixed
            .depth
            .unwrap_or(initial_limit.div_ceil(2).min(ring_depth));
        let preallocate = if cfg.fixed.buffers.is_some() {
            buffers
        } else if frame_bytes == crate::wire::HEADER {
            0
        } else {
            initial_limit.min(buffers)
        };
        Ok(Self {
            calibration,
            frame_bytes,
            buffers,
            preallocate,
            depth,
            ring_depth,
            per_connection,
            writers: cfg.writers,
            write_batch: cfg.write_batch,
            channel_capacity,
            initial_limit,
        })
    }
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
