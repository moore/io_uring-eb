//! CPU affinity is set only during startup, never while servicing a GET.
use std::{io, mem, str::FromStr};

use anyhow::{Context, Result, ensure};
use serde::Serialize;

use super::tuning::MAX_WRITERS;

#[derive(Clone, Debug, Serialize)]
pub(super) struct CpuMap {
    pub receiver: usize,
    pub query: usize,
    pub writers: Vec<usize>,
    pub automatic_writers: bool,
}

impl FromStr for CpuMap {
    type Err = anyhow::Error;

    fn from_str(arg: &str) -> Result<Self> {
        let list = arg.strip_prefix("auto:");
        let mut cpus = list.unwrap_or(arg).split(',').map(|id| {
            ensure!(
                !id.is_empty() && id.bytes().all(|c| c.is_ascii_digit()),
                "expected a decimal Linux CPU ID, got {id:?}"
            );
            id.parse::<usize>().context("CPU ID is too large")
        });
        let receiver = cpus.next().unwrap()?;
        let query = cpus.next().context("missing query CPU")??;
        let writers = cpus.take(MAX_WRITERS + 1).collect::<Result<Vec<_>>>()?;
        ensure!(
            (1..=MAX_WRITERS).contains(&writers.len()),
            "list one receiver, one query CPU and 1..{MAX_WRITERS} writer CPUs"
        );
        Ok(Self {
            receiver,
            query,
            writers,
            automatic_writers: list.is_some(),
        })
    }
}

impl CpuMap {
    /// Calibrate inside the given set, before narrowing each service thread
    /// to a single CPU. Never widen a taskset or inherited job allocation.
    pub fn prepare(&self) -> Result<()> {
        let allowed = current().context("read inherited CPU affinity")?;
        let mut mask = vec![0; allowed.len()];
        for cpu in [self.receiver, self.query].iter().chain(&self.writers) {
            let (word, bit) = position(*cpu);
            ensure!(
                allowed.get(word).is_some_and(|v| v & bit != 0),
                "--cpu-map CPU {cpu} is outside the inherited CPU affinity"
            );
            mask[word] |= bit;
        }
        apply(&mask).context("apply --cpu-map before calibration")
    }

    pub fn resolve(
        &self,
        automatic: usize,
        fixed: Option<usize>,
        connections: usize,
    ) -> Result<Self> {
        let slots = self.writers.len();
        let writers = if self.automatic_writers {
            fixed.unwrap_or(automatic.min(slots))
        } else {
            ensure!(
                fixed.is_none_or(|n| n == slots),
                "--writers must match the {slots} writer CPUs in --cpu-map"
            );
            slots
        };
        ensure!(writers <= slots, "--cpu-map has too few writer CPUs");
        ensure!(
            writers <= connections,
            "--cpu-map requests more writers than --max-connections"
        );
        let mut actual = self.clone();
        actual.writers.truncate(writers);
        Ok(actual)
    }
}

// Linux masks are arrays of native unsigned longs. Grow to the kernel's
// actual mask width so a sparse CPU ID above 1023 works on large hosts.
type Word = libc::c_ulong;

fn position(cpu: usize) -> (usize, Word) {
    let bits = Word::BITS as usize;
    (cpu / bits, 1 << (cpu % bits))
}

fn current() -> io::Result<Vec<Word>> {
    let mut mask = vec![0; size_of::<libc::cpu_set_t>() / size_of::<Word>()];
    loop {
        let bytes = mem::size_of_val(mask.as_slice());
        // SAFETY: mask is writable, word-aligned and covers the byte
        // count passed here. A zero task ID selects the calling thread.
        if unsafe { libc::sched_getaffinity(0, bytes, mask.as_mut_ptr().cast()) } == 0 {
            return Ok(mask);
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() != Some(libc::EINVAL) || bytes >= 1 << 17 {
            return Err(err);
        }
        mask.resize(mask.len() * 2, 0);
    }
}

fn apply(mask: &[Word]) -> Result<()> {
    // SAFETY: the kernel reads this aligned mask for exactly the length
    // of the live slice. It retains no pointer after the call.
    if unsafe { libc::sched_setaffinity(0, mem::size_of_val(mask), mask.as_ptr().cast()) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    ensure!(current()? == mask, "kernel changed the requested CPU mask");
    Ok(())
}

pub(super) fn pin(cpu: usize) -> Result<()> {
    let mut mask = current()?;
    let (word, bit) = position(cpu);
    ensure!(
        mask.get(word).is_some_and(|v| v & bit != 0),
        "CPU {cpu} is no longer available"
    );
    mask.fill(0);
    mask[word] = bit;
    apply(&mask).with_context(|| format!("pin to CPU {cpu}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_map_orders_roles_and_allows_deliberate_sharing() -> Result<()> {
        let map: CpuMap = "5,2,4,1,4".parse()?;
        assert!(!map.automatic_writers);
        assert_eq!((map.receiver, map.query), (5, 2));
        assert_eq!(map.resolve(1, None, 3)?.writers, [4, 1, 4]);
        assert_eq!(map.resolve(8, Some(3), 4)?.writers, [4, 1, 4]);
        assert!(map.resolve(1, Some(2), 4).is_err());
        assert!(map.resolve(1, None, 2).is_err());
        Ok(())
    }

    #[test]
    fn automatic_map_takes_only_the_needed_writer_slots() -> Result<()> {
        let map: CpuMap = "auto:6,8,4,2,0".parse()?;
        assert!(map.automatic_writers);
        assert_eq!(map.resolve(1, None, 1)?.writers, [4]);
        assert_eq!(map.resolve(2, None, 8)?.writers, [4, 2]);
        assert_eq!(map.resolve(5, None, 8)?.writers, [4, 2, 0]);
        assert_eq!(map.resolve(1, Some(2), 8)?.writers, [4, 2]);
        assert!(map.resolve(1, Some(4), 8).is_err());
        Ok(())
    }

    #[test]
    fn sparse_ids_do_not_depend_on_the_fixed_libc_mask_width() {
        let cpu = 2048 + 9;
        let (word, bit) = position(cpu);
        assert_eq!(word * Word::BITS as usize, 2048);
        assert_eq!(bit, 1 << 9);
        assert_eq!(
            position(Word::BITS as usize - 1),
            (0, 1 << (Word::BITS - 1))
        );
    }
}
