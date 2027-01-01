//! Optional per-socket placement. No routing or affinity changes on the host.
use std::{collections::BTreeMap, fs, net::TcpStream, time::Duration};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use socket2::{Domain, Protocol, Socket, Type};

use super::Bench;

pub(super) fn validate(names: &[String], connections: usize) -> Result<()> {
    ensure!(names.len() <= connections, "more devices than connections");
    let mut seen = std::collections::HashSet::new();
    for name in names {
        ensure!(
            !name.is_empty()
                && name.len() < libc::IFNAMSIZ
                && !name.contains('/')
                && name != "."
                && name != "..",
            "invalid network device name {name:?}"
        );
        ensure!(seen.insert(name), "duplicate network device {name}");
    }
    Ok(())
}

// Number the streams in worker order before striping over devices. Using
// the global stream index directly would tie each worker to a single NIC
// whenever the worker count is a multiple of the device count.
pub(super) fn device_index(cfg: &Bench, stream: usize) -> usize {
    let worker = stream % cfg.generators;
    let preceding =
        worker * (cfg.connections / cfg.generators) + worker.min(cfg.connections % cfg.generators);
    (preceding + stream / cfg.generators) % cfg.bind_devices.len()
}

pub(super) fn connect(cfg: &Bench, stream: usize) -> Result<TcpStream> {
    if cfg.bind_devices.is_empty() {
        return Ok(TcpStream::connect(cfg.addr)?);
    }
    let name = &cfg.bind_devices[device_index(cfg, stream)];
    let socket = Socket::new(
        Domain::for_address(cfg.addr),
        Type::STREAM,
        Some(Protocol::TCP),
    )?;
    socket
        .bind_device(Some(name.as_bytes()))
        .with_context(|| format!("binding stream {stream} to {name}"))?;
    socket
        .connect_timeout(&cfg.addr.into(), Duration::from_secs(3))
        .with_context(|| format!("connecting to {} through {name}", cfg.addr))?;
    Ok(socket.into())
}

pub(super) struct Counters {
    rx: u64,
    tx: u64,
}

// Sample outside the timed loop, after setup and before socket teardown.
// The counters cover both phases, drain and any other traffic on the NIC.
pub(super) fn sample(names: &[String]) -> Result<Vec<Counters>> {
    names
        .iter()
        .map(|name| {
            let read = |key: &str| -> Result<u64> {
                let path = format!("/sys/class/net/{name}/statistics/{key}_bytes");
                Ok(fs::read_to_string(&path).context(path)?.trim().parse()?)
            };
            Ok(Counters {
                rx: read("rx")?,
                tx: read("tx")?,
            })
        })
        .collect()
}

pub(super) fn report(
    cfg: &Bench,
    before: Vec<Counters>,
    after: Vec<Counters>,
    sent: &[usize],
) -> Result<Value> {
    let mut counts = vec![(0usize, 0usize); cfg.bind_devices.len()];
    for (stream, n) in sent.iter().enumerate() {
        let (connections, gets) = &mut counts[device_index(cfg, stream)];
        *connections += 1;
        *gets += n;
    }
    let mut rows = Vec::new();
    for (i, (a, b)) in before.into_iter().zip(after).enumerate() {
        let name = &cfg.bind_devices[i];
        ensure!(b.rx >= a.rx && b.tx >= a.tx, "counters reset on {name}");
        rows.push(json!({
            "device": name, "connections": counts[i].0, "sent": counts[i].1,
            "rx_bytes": b.rx - a.rx, "tx_bytes": b.tx - a.tx
        }));
    }
    Ok(Value::Array(rows))
}

// Spending less time on one NIC's interrupts can move work onto a generator
// CPU. Read host ticks only at the boundaries of a device comparison.
type CpuTicks = BTreeMap<String, [u64; 8]>;

pub(super) fn cpu_ticks(names: &[String]) -> Result<CpuTicks> {
    let mut result = CpuTicks::new();
    if names.is_empty() {
        return Ok(result);
    }
    for line in fs::read_to_string("/proc/stat")?
        .lines()
        .skip(1)
        .take_while(|s| s.starts_with("cpu"))
    {
        let mut fields = line.split_whitespace();
        let cpu = fields.next().context("missing CPU name")?;
        // /proc/stat's guest counters are already included in user and nice.
        let mut ticks = [0; 8];
        for tick in &mut ticks {
            *tick = fields.next().context("short CPU statistics")?.parse()?;
        }
        result.insert(cpu.to_string(), ticks);
    }
    Ok(result)
}

pub(super) fn cpu_report(before: CpuTicks, after: CpuTicks) -> Value {
    let mut rows = json!({});
    for (cpu, mut ticks) in after {
        let Some(first) = before.get(&cpu) else {
            continue;
        };
        for (tick, base) in ticks.iter_mut().zip(first) {
            *tick = tick.saturating_sub(*base);
        }
        rows[&cpu] = json!({
            "total": ticks.iter().sum::<u64>(),
            "user": ticks[0] + ticks[1], "system": ticks[2], "softirq": ticks[6],
            "idle": ticks[3] + ticks[4]
        });
    }
    rows
}
