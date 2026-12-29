//! Size the writer set once. Connections never move between live rings.
use std::{collections::HashSet, fs, time::Instant};

/// Linux lists CPUs as a mixture of single IDs and closed ranges.
fn parse_list(input: &str) -> Option<Vec<u32>> {
    let mut cpus = Vec::new();
    for item in input.trim().split(',') {
        let (first, last) = item.split_once('-').unwrap_or((item, item));
        let (first, last) = (first.parse::<u32>().ok()?, last.parse::<u32>().ok()?);
        if last < first || last > 1_048_575 || cpus.last().is_some_and(|&p| first <= p) {
            return None;
        }
        cpus.extend(first..=last);
    }
    Some(cpus)
}

pub(super) fn physical(end: Instant, allowed: usize) -> Option<usize> {
    if Instant::now() >= end {
        return None;
    }
    let status = fs::read_to_string("/proc/thread-self/status").ok()?;
    let line = status
        .lines()
        .find_map(|s| s.strip_prefix("Cpus_allowed_list:"))?;
    let mut cores = HashSet::new();
    for cpu in parse_list(line)? {
        if Instant::now() >= end {
            return None;
        }
        let base = format!("/sys/devices/system/cpu/cpu{cpu}/topology");
        let group = fs::read_to_string(format!("{base}/core_cpus_list"))
            .or_else(|_| fs::read_to_string(format!("{base}/thread_siblings_list")))
            .ok()?;
        let group = group.trim();
        if group.is_empty() {
            return None;
        }
        cores.insert(group.to_owned());
        if cores.len() >= allowed {
            break;
        }
    }
    Some(cores.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn handles_split_affinity_masks() {
        assert_eq!(physical(Instant::now(), 8), None);
        assert_eq!(
            parse_list(" 0,2-4,8,10-11\n").unwrap(),
            [0, 2, 3, 4, 8, 10, 11]
        );
        for bad in ["", "3-2", "2,1", "3,3", "1-5,5", "2-", "0-4294967295"] {
            assert!(parse_list(bad).is_none());
        }
    }
}
