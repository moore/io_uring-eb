//! Only the separate sensitivity-test build should accept these options.
#![cfg(feature = "tuning-lab")]

use std::process::Command;

#[test]
fn experimental_overrides_are_discoverable_and_unambiguous() {
    let serve = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_uring-kv"));
        command.arg("serve");
        command
    };
    let out = serve().arg("--help").output().unwrap();
    assert!(out.status.success());
    let help = String::from_utf8(out.stdout).unwrap();
    for flag in [
        "--initial-limit",
        "--fixed-limit",
        "--max-outstanding",
        "--per-connection",
        "--buffers",
        "--depth",
        "--writers",
        "--write-batch",
        "--frames-per-write",
        "--receive-polls",
        "--query-spins",
        "--writer-spins",
        "--event-burst",
        "--read-bytes",
        "--accept-burst",
        "--receipt-burst",
        "--query-burst",
        "--collect-burst",
        "--output-burst",
    ] {
        assert!(help.split_whitespace().any(|word| word == flag), "{flag}");
    }
    let bad = serve()
        .args(["data", "--fixed-limit=2", "--initial-limit=4"])
        .output()
        .unwrap();
    assert_eq!(bad.status.code(), Some(2));
    let error = String::from_utf8(bad.stderr).unwrap();
    assert!(
        error.contains("--initial-limit") && error.contains("--fixed-limit"),
        "{error}"
    );
}
