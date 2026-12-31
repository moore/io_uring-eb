//! CPU affinity is set only during startup, never while servicing a GET.
use std::{io, mem, ops::RangeInclusive};

use anyhow::{Context, Result, ensure};
use serde::Serialize;

use super::tuning::{MAX_QUERIES, MAX_WRITERS};

#[derive(clap::Args, Debug)]
pub(super) struct CpuOptions {
    /// Pin the single receiver to this Linux CPU.
    #[arg(long, value_name = "ID", value_parser = cpu_id)]
    receiver_cpu: Option<usize>,
    /// One query worker per listed CPU (1-8 comma-separated IDs, e.g. 2,10).
    #[arg(long, value_name = "IDS", value_parser = query_list)]
    query_cpus: Option<CpuList>,
    /// One writer per listed CPU (1-8 IDs, e.g. 4,6,8). Prefix with auto: to let calibration choose how many to use.
    #[arg(long, value_name = "IDS", value_parser = writer_list)]
    writer_cpus: Option<CpuList>,
    /// Number of unpinned query workers (1-8).
    #[arg(long, default_value_t = 1, value_parser = parse_queries, conflicts_with = "query_cpus")]
    queries: usize,
    // Archived benchmarks use one positional list, split after the receiver
    // and the requested number of query workers.
    #[arg(long, hide = true, value_parser = legacy_list,
          conflicts_with_all = ["receiver_cpu", "query_cpus", "writer_cpus"])]
    cpu_map: Option<CpuList>,
}

#[derive(Clone, Debug)]
struct CpuList {
    ids: Vec<usize>,
    automatic: bool,
}

fn parse_queries(arg: &str) -> Result<usize> {
    let n: usize = arg.parse()?;
    ensure!(
        (1..=MAX_QUERIES).contains(&n),
        "queries must be 1..={}",
        MAX_QUERIES
    );
    Ok(n)
}

fn cpu_id(id: &str) -> Result<usize> {
    ensure!(
        !id.is_empty() && id.bytes().all(|c| c.is_ascii_digit()),
        "expected a decimal Linux CPU ID, got {id:?}"
    );
    id.parse().context("CPU ID is too large")
}

fn list(arg: &str, size: RangeInclusive<usize>, allow_auto: bool) -> Result<CpuList> {
    let candidates = arg.strip_prefix("auto:");
    ensure!(
        allow_auto || candidates.is_none(),
        "auto: applies only to writer CPUs"
    );
    let ids = candidates
        .unwrap_or(arg)
        .split(',')
        .take(size.end() + 1)
        .map(cpu_id)
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        size.contains(&ids.len()),
        "expected {} to {} comma-separated CPU IDs",
        size.start(),
        size.end()
    );
    Ok(CpuList {
        ids,
        automatic: candidates.is_some(),
    })
}

fn query_list(arg: &str) -> Result<CpuList> {
    list(arg, 1..=MAX_QUERIES, false)
}

fn writer_list(arg: &str) -> Result<CpuList> {
    list(arg, 1..=MAX_WRITERS, true)
}

fn legacy_list(arg: &str) -> Result<CpuList> {
    list(arg, 3..=1 + MAX_QUERIES + MAX_WRITERS, true)
}

fn one_query(ids: &[usize]) -> bool {
    ids.len() == 1
}

#[derive(Debug, Serialize)]
pub(super) struct Resolved {
    pub receiver: Option<usize>,
    // Keep the original JSON shape for complete single-query placements.
    pub query: Option<usize>,
    #[serde(skip_serializing_if = "one_query")]
    pub queries: Vec<usize>,
    pub writers: Vec<usize>,
    pub automatic_writers: bool,
}

impl CpuOptions {
    pub fn queries(&self) -> usize {
        self.query_cpus
            .as_ref()
            .map_or(self.queries, |list| list.ids.len())
    }

    fn requested(&self) -> Result<Option<Resolved>> {
        let (receiver, queries, writers, automatic_writers) = if let Some(map) = &self.cpu_map {
            let n = self.queries;
            ensure!(
                (n + 2..=n + 1 + MAX_WRITERS).contains(&map.ids.len()),
                "--cpu-map requires one receiver, {n} query CPUs and 1..{MAX_WRITERS} writer CPUs"
            );
            let (queries, writers) = map.ids[1..].split_at(n);
            (Some(map.ids[0]), queries, writers, map.automatic)
        } else {
            fn ids(list: &CpuList) -> &[usize] {
                list.ids.as_slice()
            }
            let queries = self.query_cpus.as_ref().map_or(&[][..], ids);
            let writers = self.writer_cpus.as_ref().map_or(&[][..], ids);
            if self.receiver_cpu.is_none() && queries.is_empty() && writers.is_empty() {
                return Ok(None);
            }
            (
                self.receiver_cpu,
                queries,
                writers,
                self.writer_cpus.as_ref().is_none_or(|v| v.automatic),
            )
        };
        Ok(Some(Resolved {
            receiver,
            query: queries.first().copied(),
            queries: queries.to_vec(),
            writers: writers.to_vec(),
            automatic_writers,
        }))
    }

    /// Check every explicit ID before startup. Only a complete assignment
    /// can narrow the inherited mask without constraining an unpinned role.
    pub fn prepare(&self) -> Result<()> {
        let Some(map) = self.requested()? else {
            return Ok(());
        };
        let allowed = current().context("read inherited CPU affinity")?;
        let mut mask = vec![0; allowed.len()];
        for cpu in map.receiver.iter().chain(&map.queries).chain(&map.writers) {
            let (word, bit) = position(*cpu);
            ensure!(
                allowed.get(word).is_some_and(|v| v & bit != 0),
                "CPU {cpu} is outside the inherited CPU affinity"
            );
            mask[word] |= bit;
        }
        if map.receiver.is_some() && !map.queries.is_empty() && !map.writers.is_empty() {
            apply(&mask).context("apply service CPU affinity before calibration")?;
        }
        Ok(())
    }

    pub fn resolve(
        &self,
        automatic: usize,
        fixed: Option<usize>,
        connections: usize,
    ) -> Result<(usize, Option<Resolved>)> {
        let mut map = self.requested()?;
        let mut count = fixed.unwrap_or(automatic);
        if let Some(m) = &mut map
            && !m.writers.is_empty()
        {
            let slots = m.writers.len();
            count = if m.automatic_writers {
                fixed.unwrap_or(automatic.min(slots))
            } else {
                ensure!(
                    fixed.is_none_or(|n| n == slots),
                    "--writers must match the {slots} writer CPUs"
                );
                slots
            };
            ensure!((1..=slots).contains(&count), "expected 1..{slots} writers");
            ensure!(
                count <= connections,
                "more writer CPUs requested than --max-connections"
            );
            m.writers.truncate(count);
        }
        Ok((count, map))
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

    use crate::server::live::config;

    #[test]
    fn role_lists_set_counts_and_preserve_order_and_duplicates() -> Result<()> {
        let p = config(&[
            "--writer-cpus",
            "4,1,4",
            "--receiver-cpu",
            "5",
            "--query-cpus",
            "2,7",
        ])
        .placement;
        assert_eq!(p.queries(), 2);
        let (n, m) = p.resolve(1, None, 3)?;
        assert_eq!(n, 3);
        assert_eq!(
            serde_json::to_value(&m)?,
            serde_json::json!({
                "receiver":5,"query":2,"queries":[2,7],"writers":[4,1,4],"automatic_writers":false
            })
        );
        assert_eq!(p.resolve(8, Some(3), 4)?.0, 3);
        assert!(p.resolve(1, Some(2), 4).is_err());
        assert!(p.resolve(1, None, 2).is_err());
        Ok(())
    }

    #[test]
    fn auto_selects_a_prefix_of_only_the_writer_list() -> Result<()> {
        let p = config(&["--query-cpus", "8,4", "--writer-cpus", "auto:2,0,6"]).placement;
        assert_eq!(p.queries(), 2);
        for (automatic, fixed, expected) in
            [(1, None, 1), (2, None, 2), (5, None, 3), (1, Some(2), 2)]
        {
            let (n, map) = p.resolve(automatic, fixed, 8)?;
            let m = map.unwrap();
            assert_eq!(n, expected);
            assert!(m.automatic_writers);
            assert_eq!(m.queries, [8, 4]);
            assert_eq!(m.writers, [2, 0, 6][..expected]);
        }
        assert!(p.resolve(1, Some(4), 8).is_err());
        Ok(())
    }

    #[test]
    fn omitted_roles_keep_their_defaults() -> Result<()> {
        let p = config(&[]).placement;
        assert_eq!(p.queries(), 1);
        assert!(p.resolve(3, None, 8)?.1.is_none());
        let p = config(&["--query-cpus", "5,6"]).placement;
        let (n, m) = p.resolve(3, None, 8)?;
        assert_eq!(n, 3);
        let m = m.unwrap();
        assert!(m.receiver.is_none() && m.writers.is_empty());
        let p = config(&["--writer-cpus", "5,6", "--queries", "3"]).placement;
        assert_eq!(p.queries(), 3);
        let (n, m) = p.resolve(1, None, 8)?;
        assert_eq!(n, 2);
        assert!(m.unwrap().queries.is_empty());
        Ok(())
    }

    #[test]
    fn archived_commands_resolve_to_the_same_placement() -> Result<()> {
        for (legacy, explicit) in [("0,2,4,6,8", "6,8"), ("auto:0,2,4,6,8", "auto:6,8")] {
            let old = config(&["--queries", "2", "--cpu-map", legacy]).placement;
            let new = config(&[
                "--receiver-cpu",
                "0",
                "--query-cpus",
                "2,4",
                "--writer-cpus",
                explicit,
            ])
            .placement;
            assert_eq!(
                serde_json::to_value(old.resolve(1, None, 8)?)?,
                serde_json::to_value(new.resolve(1, None, 8)?)?
            );
        }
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
