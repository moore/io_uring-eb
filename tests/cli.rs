//! Exercise the production CLI without the unit tests' fixed settings.
#![cfg(not(feature = "tuning-lab"))]

use std::process::Command;

#[test]
fn table_policy_and_index_options_are_checked_before_listening() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("unused");
    std::fs::write(&file, []).unwrap();
    let mut cases = vec![
        (&*file, vec![], "--table-policy"),
        (&*file, vec!["--table-policy", "auto"], "--table-policy"),
        (
            &*file,
            vec!["--table-policy", "warm", "--table-policy", "mlock"],
            "--table-policy",
        ),
        (
            &*file,
            vec!["--table-policy", "warm", "--lsm-index", "advisory"],
            "--index-pages",
        ),
        (
            &*file,
            vec![
                "--table-policy",
                "warm",
                "--lsm-index",
                "locked",
                "--index-pages",
                "2",
            ],
            "--index-pages",
        ),
        (
            &*file,
            vec!["--table-policy", "warm", "--index-pages", "0"],
            "--index-pages",
        ),
        (
            &*file,
            vec!["--table-policy", "warm", "--index-pages", "2"],
            "--index-pages",
        ),
        (
            &*file,
            vec!["--table-policy", "warm", "--lsm-fences", "--no-lsm-fences"],
            "--no-lsm-fences",
        ),
        (tmp.path(), vec!["--lsm-fences"], "require an LSM file"),
        (tmp.path(), vec!["--no-lsm-fences"], "require an LSM file"),
        (
            tmp.path(),
            vec!["--lsm-index", "first"],
            "require an LSM file",
        ),
        (
            tmp.path(),
            vec!["--table-policy", "warm"],
            "require an LSM file",
        ),
    ];
    for policy in ["mlock", "cold"] {
        for flags in [
            vec!["--lsm-index", "buffered"],
            vec!["--index-pages", "2"],
            vec!["--lsm-fences"],
            vec!["--no-lsm-fences"],
        ] {
            let mut opts = vec!["--table-policy", policy];
            opts.extend(flags);
            cases.push((&file, opts, "require --table-policy warm"));
        }
    }
    for mode in ["reuse", "read", "populate", "direct-random", "hybrid"] {
        cases.push((&file, vec!["--lsm-records", mode], "--table-policy"));
    }
    #[cfg(not(feature = "ebpf"))]
    cases.push((&file, vec!["--table-policy", "cold"], "--features ebpf"));
    for (path, opts, message) in cases {
        let out = Command::new(env!("CARGO_BIN_EXE_uring-kv"))
            .arg("serve")
            .arg(path)
            .args(&opts)
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains(message), "{opts:?} {err}");
    }
}

fn serve() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_uring-kv"));
    cmd.arg("serve");
    cmd
}

#[test]
fn serve_exposes_contracts_and_explains_obsolete_flags() {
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
            "--index-pages",
            "--lsm-fences",
            "--lsm-index",
            "--max-connections",
            "--no-lsm-fences",
            "--outbound",
            "--queries",
            "--query-cpus",
            "--receiver-cpu",
            "--retire-every",
            "--table-policy",
            "--target-us",
            "--writer-cpus"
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
fn role_cpu_options_reject_invalid_lists_and_ambiguous_counts() {
    for (flag, value) in [
        ("--receiver-cpu", "2,3"),
        ("--query-cpus", ""),
        ("--query-cpus", "2,,4"),
        ("--query-cpus", "auto:2"),
        ("--query-cpus", "0,1,2,3,4,5,6,7,8"),
        ("--writer-cpus", "auto:"),
        ("--writer-cpus", "1,"),
        ("--writer-cpus", "2,-3"),
        ("--writer-cpus", "auto:0,1,2,3,4,5,6,7,8"),
    ] {
        let out = serve().args(["unused", flag, value]).output().unwrap();
        assert_eq!(out.status.code(), Some(2), "{flag} {value}");
        assert!(out.stdout.is_empty());
        assert!(String::from_utf8_lossy(&out.stderr).contains(flag));
    }
    for args in [
        ["--queries", "2", "--query-cpus", "3,4"],
        ["--cpu-map", "0,1,2", "--receiver-cpu", "0"],
        ["--cpu-map", "0,1,2", "--query-cpus", "1"],
        ["--cpu-map", "0,1,2", "--writer-cpus", "2"],
    ] {
        let out = serve().arg("unused").args(args).output().unwrap();
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(out.stdout.is_empty());
    }
    for flag in ["--query-cpus", "--writer-cpus", "--receiver-cpu"] {
        let out = serve()
            .args(["unused", flag, &usize::MAX.to_string()])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1));
        assert!(out.stdout.is_empty());
        assert!(String::from_utf8_lossy(&out.stderr).contains("inherited CPU affinity"));
    }
}

#[test]
fn query_count_and_cpu_map_must_leave_room_for_a_writer() {
    for count in ["0", "9"] {
        let out = serve()
            .args(["unused", "--queries", count])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&out.stderr).contains("--queries"));
    }
    let out = serve()
        .args(["unused", "--queries", "2", "--cpu-map", "0,1,2"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert!(String::from_utf8_lossy(&out.stderr).contains("2 query CPUs"));
}

#[test]
fn cpu_map_is_checked_before_the_listener_is_advertised() {
    for map in [
        "1,2",
        "0,,1",
        "0,1,-2",
        "auto:2,4,",
        "1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18",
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
