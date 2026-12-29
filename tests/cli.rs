//! Exercise the production CLI without the unit tests' fixed settings.
#![cfg(not(feature = "tuning-lab"))]

use std::process::Command;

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
            "--help",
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
