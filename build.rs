use std::{env, process::Command};

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    if env::var_os("CARGO_FEATURE_EBPF").is_none() {
        return;
    }
    let lab = "experiments/uring-bpf";
    for path in [
        "server.sh",
        "program.sh",
        "Cargo.toml",
        "Cargo.lock",
        "shared.h",
        "attach.h",
        "loop.bpf.c",
        "search.rs",
    ] {
        println!("cargo:rerun-if-changed={lab}/{path}");
    }
    for path in [
        "lsm-reader/src",
        "lsm-reader/Cargo.toml",
        "src/server/worker/ebpf.c",
        "target/bpf-lab/out/libbpf/libbpf.a",
        "target/bpf-lab/out/include/bpf",
        "target/bpf-lab/out/guest/usr/include/linux/io_uring.h",
    ] {
        println!("cargo:rerun-if-changed={path}");
    }
    let status = Command::new("bash")
        .arg(format!("{lab}/server.sh"))
        .status()
        .expect("start eBPF build");
    assert!(status.success(), "eBPF build failed. See docs/lsm.md");
}
