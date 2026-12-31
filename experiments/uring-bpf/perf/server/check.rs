//! Diskless guest only. Keep diagnostic controls out of the actual servers.
use super::*;
use std::{
    io::Read,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
};

fn check(path: &str, args: &[&str]) -> Result<()> {
    let status = program(path, SERVER)
        .args(args)
        .stdout(Stdio::inherit())
        .status()?;
    ensure!(status.success(), "KVM integration tests failed for {path}");
    println!("UKV_TEST PASS {path}");
    Ok(())
}

pub(super) fn verify() -> Result<()> {
    if fs::exists("/cold-lsm-test")? {
        // Only the eBPF policy needs a privileged guest. The Rust readers
        // and hash control run on the host.
        check("/cold-access", &[])?;
        check(
            "/cold-lsm-test",
            &[
                "--ignored",
                "--test-threads=1",
                "cold_serves_",
                "short_index_read_",
            ],
        )?;
        return check(
            "/cold-unit-test",
            &[
                "--ignored",
                "--test-threads=1",
                "server::live::lsm_lookup::",
                "--skip",
                "hash_control",
            ],
        );
    }
    for path in ["/uring-kv-test", "/uring-ebpf-test"] {
        check(path, &["--include-ignored", "--test-threads=1"])?;
    }
    Ok(())
}

pub(super) fn warm(path: &str) -> Result<()> {
    let mut file = fs::File::open(path)?;
    file.sync_all()?;
    let mut bytes = vec![0; 64 * 1024];
    while file.read(&mut bytes)? > 0 {}
    Ok(())
}

pub(super) fn server(c: &Case) -> Result<Command> {
    let mut cmd = match c.mode.as_str() {
        "ebpf" if matches!(c.variant.as_str(), "park" | "lab" | "wide") => {
            program("/ebpf-lab", SERVER)
        }
        "ebpf" => program("/uring-ebpf", SERVER),
        "old-ebpf" | "old-rust" => program("/old-server", SERVER),
        "rust" | "hash" => kv(SERVER),
        _ => anyhow::bail!("unrecognized server"),
    };
    if c.mode == "old-ebpf" {
        cmd.env("UKV_LOOKUP", "group");
    }
    Ok(cmd)
}

pub(super) fn options(c: &Case, cmd: &mut Command, records: &str) -> Result<()> {
    // Index and placement controls keep the original split record reads.
    if c.mode == "rust" {
        cmd.args(["--lsm-records", records]);
    }
    let map = match c.variant.as_str() {
        "one" => "0,2,4",
        "two" | "spare" | "rx" | "query" | "tx" => "0,2,4,6",
        "park" => {
            cmd.args([
                "--query-spins",
                "0",
                "--receive-polls",
                "0",
                "--writer-spins",
                "0",
            ]);
            "0,2,4,6,8"
        }
        "wide" => {
            cmd.args(["--fixed-limit", "256"]);
            "0,2,4,6,8"
        }
        "auto" | "lab" => "0,2,4,6,8",
        _ => anyhow::bail!("unknown placement"),
    };
    cmd.args(["--cpu-map", map]);
    Ok(())
}

// A fixed compute loop on the *other* logical CPU of one physical core.
// No guest timers in the hot loop and no changes to the server. Compare
// the same two-writer layout with the loop parked on the spare core.
pub(super) struct Pressure {
    stop: Arc<AtomicBool>,
    handle: thread::JoinHandle<u64>,
    cpu: usize,
}

impl Pressure {
    pub(super) fn start(c: &Case) -> Result<Option<Self>> {
        let cpu = match c.variant.as_str() {
            "rx" => 1,
            "query" => 3,
            "tx" => 5,
            "spare" => 9,
            _ => return Ok(None),
        };
        let stop = Arc::new(AtomicBool::new(false));
        let done = stop.clone();
        let (send, ready) = mpsc::sync_channel(1);
        let handle = thread::spawn(move || {
            let pinned = pin(0, &[cpu]);
            let ok = pinned.is_ok();
            send.send(pinned).unwrap();
            let mut iters = 0;
            let mut x = [1u64, 2, 3, 4];
            while ok && !done.load(Ordering::Relaxed) {
                for _ in 0..128 {
                    for word in &mut x {
                        *word = word.rotate_left(17).wrapping_mul(0x9e3779b97f4a7c15);
                    }
                }
                std::hint::black_box(&mut x);
                iters += 1;
            }
            iters
        });
        ready.recv()??;
        Ok(Some(Self { stop, handle, cpu }))
    }

    pub(super) fn finish(self) -> Value {
        self.stop.store(true, Ordering::Relaxed);
        json!({"cpu":self.cpu, "iterations":self.handle.join().unwrap()})
    }
}
