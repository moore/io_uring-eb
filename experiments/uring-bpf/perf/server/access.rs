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

fn check_get(binary: &str, file: &str, expected: &str) {
    let mut server = user(binary)
        .args(["serve", file, "--clients", "1", "--addr", "127.0.0.1:0"])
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

fn main() {
    assert_eq!(fs::read_to_string("/ukv-plan.json").unwrap(), "[]");
    // The guest init runs the Rust preflight first, then the eBPF one.
    match std::env::args().next().as_deref() {
        Some("/uring-kv-test") => {
            fs::create_dir(DIR).unwrap();
            chown(DIR, Some(UID), Some(UID)).unwrap();
            for (verb, file) in [("lsm-build", "db.lsm"), ("build", "hash")] {
                let status = user("/uring-kv")
                    .args([verb, file, "--records", "32", "--bytes", "32"])
                    .status()
                    .unwrap();
                assert!(status.success());
            }
            check_get("/uring-kv", "db.lsm", "rust");
        }
        Some("/uring-ebpf-test") => {
            check_get("/uring-ebpf", "hash", "hash");
            let denied = user("/uring-ebpf")
                .args(["serve", "db.lsm", "--addr", "127.0.0.1:0", "--clients", "1"])
                .output()
                .unwrap();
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
        _ => panic!("guest only"),
    }
}
