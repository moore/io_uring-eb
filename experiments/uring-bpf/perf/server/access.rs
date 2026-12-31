//! Standalone preflight inside the diskless KVM guest. Run both shipped
//! servers as an ordinary uid without granting any BPF capabilities.
use std::{
    fs,
    io::{BufRead, BufReader},
    os::unix::{fs::chown, process::CommandExt},
    process::{Command, Stdio},
};

const UID: u32 = 65534;
const DIR: &str = "/tmp/ordinary";

fn user(binary: &str) -> Command {
    let mut cmd = Command::new(binary);
    cmd.current_dir(DIR).gid(UID).uid(UID);
    cmd
}

fn serve(binary: &str, file: &str, policy: Option<&str>) -> Command {
    let mut command = user(binary);
    command.args(["serve", file, "--clients", "1", "--addr", "127.0.0.1:0"]);
    if let Some(policy) = policy {
        command.args(["--table-policy", policy]);
    }
    command
}

fn check_get(binary: &str, file: &str, expected: &str, policy: Option<&str>) {
    let mut server = serve(binary, file, policy)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(server.stdout.take().unwrap());
    let mut hello = String::new();
    stdout.read_line(&mut hello).unwrap();
    assert!(
        hello.contains(&format!(r#""lookup":"{expected}""#)),
        "{hello}"
    );
    let addr = hello
        .split_once(r#""listen":""#)
        .unwrap()
        .1
        .split('"')
        .next()
        .unwrap();
    let reply = user(binary)
        .args(["get", "0", "--addr", addr, "--deadline-us", "1000000"])
        .output()
        .unwrap();
    let line = String::from_utf8(reply.stdout).unwrap();
    assert!(
        reply.status.success() && line.starts_with("Hit key=0 bytes=32 "),
        "{line}"
    );
    std::io::copy(&mut stdout, &mut std::io::sink()).unwrap();
    assert!(server.wait().unwrap().success());
    println!("UKV_ACCESS uid={UID} {binary} lookup={expected} verified hit");
}

fn fixture(binary: &str, hash: bool) {
    fs::create_dir(DIR).unwrap();
    chown(DIR, Some(UID), Some(UID)).unwrap();
    for (verb, file) in [("lsm-build", "db.lsm"), ("build", "hash")] {
        if !hash && verb == "build" {
            continue;
        }
        let status = user(binary)
            .args([verb, file, "--records", "32", "--bytes", "32"])
            .status()
            .unwrap();
        assert!(status.success());
    }
}

fn denied(policy: Option<&str>) {
    let denied = serve("/uring-ebpf", "db.lsm", policy).output().unwrap();
    let err = String::from_utf8_lossy(&denied.stderr);
    assert!(
        !denied.status.success() && denied.stdout.is_empty(),
        "{denied:?}"
    );
    assert!(
        err.contains("attach eBPF LSM reader") && err.contains("Operation not permitted"),
        "{err}"
    );
    println!("UKV_ACCESS uid={UID} /uring-ebpf lookup=ebpf EPERM before readiness");
}

// The original benchmark executables predate the table policy selector.
fn supports_policy(binary: &str) -> bool {
    let help = user(binary).args(["serve", "--help"]).output().unwrap();
    assert!(help.status.success());
    String::from_utf8_lossy(&help.stdout).contains("--table-policy")
}

fn main() {
    assert_eq!(fs::read_to_string("/ukv-plan.json").unwrap(), "[]");
    match std::env::args().next().as_deref() {
        Some("/cold-access") => {
            fixture("/uring-ebpf", false);
            denied(Some("cold"));
        }
        Some("/uring-kv-test") => {
            fixture("/uring-kv", true);
            let policy = supports_policy("/uring-kv").then_some("warm");
            check_get("/uring-kv", "db.lsm", "rust", policy);
        }
        Some("/uring-ebpf-test") => {
            check_get("/uring-ebpf", "hash", "hash", None);
            denied(supports_policy("/uring-ebpf").then_some("cold"));
        }
        _ => panic!("guest only"),
    }
}
