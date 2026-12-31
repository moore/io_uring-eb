//! Exercise the production CLI without the unit tests' fixed settings.
#![cfg(not(feature = "tuning-lab"))]

use std::process::Command;

#[cfg(not(feature = "ebpf"))]
#[test]
fn invalid_index_options_fail_before_listening() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("unused");
    std::fs::write(&file, []).unwrap();
    for (path, opts, message) in [
        (&*file, vec!["--lsm-index", "advisory"], "--index-pages"),
        (
            &*file,
            vec!["--lsm-index", "locked", "--index-pages", "2"],
            "--index-pages",
        ),
        (&*file, vec!["--index-pages", "0"], "--index-pages"),
        (tmp.path(), vec!["--lsm-fences"], "require an LSM file"),
        (
            tmp.path(),
            vec!["--lsm-records", "populate"],
            "require an LSM file",
        ),
        (
            tmp.path(),
            vec!["--lsm-records", "reuse"],
            "require an LSM file",
        ),
        (
            tmp.path(),
            vec!["--lsm-index", "first"],
            "require an LSM file",
        ),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_uring-kv"))
            .arg("serve")
            .arg(path)
            .args(opts)
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
        assert!(String::from_utf8_lossy(&out.stderr).contains(message));
    }
}

#[test]
fn serve_exposes_contracts_and_explains_obsolete_flags() {
    let serve = || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_uring-kv"));
        cmd.arg("serve");
        cmd
    };
    let result = serve().arg("--help").output().unwrap();
    assert!(result.status.success());
    let help = String::from_utf8(result.stdout).unwrap();
    let mut flags: Vec<_> = help
        .split_whitespace()
        .filter(|s| s.starts_with("--"))
        .collect();
    flags.sort_unstable();
    assert_eq!(
        flags,
        [
            "--addr",
            "--clients",
            "--cpu-map",
            "--help",
            #[cfg(not(feature = "ebpf"))]
            "--index-pages",
            #[cfg(not(feature = "ebpf"))]
            "--lsm-fences",
            #[cfg(not(feature = "ebpf"))]
            "--lsm-index",
            #[cfg(not(feature = "ebpf"))]
            "--lsm-records",
            "--max-connections",
            "--outbound",
            "--retire-every",
            "--target-us"
        ]
    );
    for key in [
        "--initial-limit",
        "--write-batch",
        "--writers",
        "--per-connection",
        "--depth",
        "--buffers",
        "--max-outstanding",
    ] {
        assert!(!help.contains(key));
        let result = serve().args(["data", key, "1"]).output().unwrap();
        assert_eq!(result.status.code(), Some(2));
        let message = String::from_utf8(result.stderr).unwrap();
        assert!(
            message.contains("automatically") && message.contains(key),
            "{message}"
        );
    }
}

#[test]
fn cpu_map_is_checked_before_the_listener_is_advertised() {
    for map in [
        "1,2",
        "0,,1",
        "0,1,-2",
        "auto:2,4,",
        "1,2,3,4,5,6,7,8,9,10,11",
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_uring-kv"))
            .args(["serve", "unused", "--cpu-map", map])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2), "{map}");
        assert!(out.stdout.is_empty());
        assert!(String::from_utf8_lossy(&out.stderr).contains("--cpu-map"));
    }
    let out = Command::new(env!("CARGO_BIN_EXE_uring-kv"))
        .args([
            "serve",
            "unused",
            "--cpu-map",
            &format!("0,0,{}", usize::MAX),
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert!(String::from_utf8_lossy(&out.stderr).contains("inherited CPU affinity"));
}
