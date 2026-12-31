//! Check affinity from a separate process before the first connection.
use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader},
    path::Path,
    process::{Child, Command, Stdio},
};

use anyhow::{Context, Result};
use serde_json::Value;

const BINARY: &str = env!("CARGO_BIN_EXE_uring-kv");

struct Service(Child);

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn allowed(status: &str) -> &str {
    status
        .lines()
        .find_map(|s| s.strip_prefix("Cpus_allowed_list:"))
        .unwrap()
        .trim()
}

#[test]
#[ignore = "requires local TCP, io_uring and Linux CPU affinity"]
fn role_masks_are_live_when_the_server_announces_readiness() -> Result<()> {
    let status = fs::read_to_string("/proc/thread-self/status")?;
    let inherited = allowed(&status);
    let cpus: Vec<_> = inherited
        .split(',')
        .flat_map(|group| {
            let (a, b) = group.split_once('-').unwrap_or((group, group));
            a.parse::<usize>().unwrap()..=b.parse::<usize>().unwrap()
        })
        .cycle()
        .take(4)
        .collect();
    let [a, b, c, d] = cpus[..] else {
        unreachable!()
    };
    let tmp = tempfile::tempdir()?;
    let fixture = tmp.path().join("fixture");
    assert!(
        Command::new(BINARY)
            .arg("build")
            .arg(&fixture)
            .args(["--records", "1"])
            .status()?
            .success()
    );

    let check = |args: &[&str], receiver, queries: &[usize], writers: &[usize]| {
        check_placement(&fixture, inherited, args, receiver, queries, writers)
    };
    // Infer both counts from the ordered lists, including deliberate sharing.
    check(
        &[
            "--receiver-cpu",
            &c.to_string(),
            "--query-cpus",
            &format!("{a},{b}"),
            "--writer-cpus",
            &format!("{d},{b},{d}"),
        ],
        Some(c),
        &[a, b],
        &[d, b, d],
    )?;
    // Constrain only one logical CPU in each partial map. On a multicore
    // host, accidentally narrowing any omitted role becomes visible in /proc.
    check(&["--query-cpus", &a.to_string()], None, &[a], &[])?;
    check(
        &[
            "--receiver-cpu",
            &c.to_string(),
            "--writer-cpus",
            &c.to_string(),
        ],
        Some(c),
        &[],
        &[c],
    )?;
    // Older launches still use the positional map and single-query JSON.
    check(
        &["--cpu-map", &format!("{c},{a},{d},{b},{d}")],
        Some(c),
        &[a],
        &[d, b, d],
    )
}

fn check_placement(
    fixture: &Path,
    inherited: &str,
    args: &[&str],
    receiver: Option<usize>,
    queries: &[usize],
    writers: &[usize],
) -> Result<()> {
    let mut server = Service(
        Command::new(BINARY)
            .arg("serve")
            .arg(fixture)
            .args(args)
            .args(["--clients", "1", "--addr", "127.0.0.1:0"])
            .stdout(Stdio::piped())
            .spawn()?,
    );
    let mut lines = BufReader::new(server.0.stdout.take().unwrap()).lines();
    let hello: Value = serde_json::from_str(&lines.next().context("no listen message")??)?;
    let tuning = &hello["tuning"];
    let query_count = queries.len().max(1);
    assert_eq!(tuning["queries"], query_count, "{args:?}");
    let writer_count = tuning["writers"].as_u64().context("no writer count")? as usize;
    if writers.is_empty() {
        assert!((1..=8).contains(&writer_count));
    } else {
        assert_eq!(writer_count, writers.len(), "{args:?}");
    }
    let mut expected = serde_json::json!({
        "receiver": receiver, "query": queries.first(), "writers": writers,
        "automatic_writers": writers.is_empty()
    });
    if queries.len() != 1 {
        expected["queries"] = serde_json::json!(queries);
    }
    assert_eq!(tuning["cpu_map"], expected, "{args:?}");
    let pid = server.0.id();
    let mut seen = BTreeMap::new();
    for task in fs::read_dir(format!("/proc/{pid}/task"))? {
        let path = task?.path();
        let Ok(status) = fs::read_to_string(path.join("status")) else {
            continue;
        };
        let name = status
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap();
        if path.ends_with(pid.to_string()) || name.starts_with("kv-") {
            seen.insert(name.to_owned(), allowed(&status).to_owned());
        }
    }
    let mask = |cpu: Option<usize>| cpu.map_or_else(|| inherited.to_owned(), |id| id.to_string());
    let mut expected = BTreeMap::from([("uring-kv".to_owned(), mask(receiver))]);
    for (role, count, pins) in [
        ("kv-query", query_count, queries),
        ("kv-write", writer_count, writers),
    ] {
        for i in 0..count {
            let name = if i == 0 {
                role.to_owned()
            } else {
                format!("{role}{}", i + 1)
            };
            expected.insert(name, mask(pins.get(i).copied()));
        }
    }
    assert_eq!(seen, expected, "{args:?}");
    let get = Command::new(BINARY)
        .args(["get", "0", "--addr", hello["listen"].as_str().unwrap()])
        .output()?;
    assert!(get.status.success() && get.stdout.starts_with(b"Hit key=0 bytes=4096"));
    let done: Value = serde_json::from_str(&lines.next().context("no final counters")??)?;
    assert!(server.0.wait()?.success());
    assert_eq!(done["admission"]["retired"], 1);
    Ok(())
}
