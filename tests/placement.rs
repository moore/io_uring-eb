//! Check affinity from a separate process before the first connection.
use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader},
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
    let cpus: Vec<_> = allowed(&status)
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

    // Exercise both a permutation and two writers sharing one logical CPU.
    let map = format!("{c},{a},{d},{b},{d}");
    let mut server = Service(
        Command::new(BINARY)
            .arg("serve")
            .arg(&fixture)
            .args(["--cpu-map", &map, "--clients", "1", "--addr", "127.0.0.1:0"])
            .stdout(Stdio::piped())
            .spawn()?,
    );
    let mut lines = BufReader::new(server.0.stdout.take().unwrap()).lines();
    let hello: Value = serde_json::from_str(&lines.next().context("no listen message")??)?;
    assert_eq!(hello["tuning"]["writers"], 3);
    assert_eq!(
        hello["tuning"]["cpu_map"],
        serde_json::json!({
            "receiver":c, "query":a, "writers":[d,b,d], "automatic_writers":false
        })
    );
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
    for (name, cpu) in [
        ("uring-kv", c),
        ("kv-query", a),
        ("kv-write", d),
        ("kv-write2", b),
        ("kv-write3", d),
    ] {
        assert_eq!(seen.get(name), Some(&cpu.to_string()), "{name}");
    }
    let get = Command::new(BINARY)
        .args(["get", "0", "--addr", hello["listen"].as_str().unwrap()])
        .output()?;
    assert!(get.status.success() && get.stdout.starts_with(b"Hit key=0 bytes=4096"));
    let done: Value = serde_json::from_str(&lines.next().context("no final counters")??)?;
    assert!(server.0.wait()?.success());
    assert_eq!(done["admission"]["retired"], 1);
    Ok(())
}
