//! Black-box check of the disk builder and GET protocol, including non-u64 keys.
use std::{
    collections::BTreeMap,
    fmt::Write as _,
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    process::{Child, Command, Stdio},
    time::Duration,
};

use anyhow::{Context, Result};
use serde_json::Value;

// The diskless KVM guest packages the two release binaries at fixed paths.
const KV: &str = match option_env!("UKV_TEST_BINARY") {
    Some(path) => path,
    None => env!("CARGO_BIN_EXE_uring-kv"),
};

struct Service(Child);
impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn reject_invalid_cli_inputs_before_publish_or_connect() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = tmp.path().join("fixture");
    for args in [
        &["--records", "0"][..],
        &["--tables", "9"],
        &["--tables", "0"],
        &["--records", "1048576"],
        &["--bytes", "16777217"],
        &["--run", "/dev/null", "--records", "12"],
        &["--run", "/dev/null", "--tables", "1"],
    ] {
        let output = Command::new(KV)
            .arg("lsm-build")
            .arg(&file)
            .args(args)
            .output()?;
        assert!(!output.status.success());
        assert!(!file.exists());
    }
    for key in ["", "a", "z0", &"ff".repeat(257)] {
        let output = Command::new(KV).args(["get", "--key-hex", key]).output()?;
        assert!(!output.status.success());
        let message = String::from_utf8(output.stderr)?;
        assert!(
            message.contains("hex digits") || message.contains("key must have"),
            "{message}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring, loopback TCP and up to 20 KiB of lockable memory"]
fn warm_handles_overlapping_runs_and_prefix_collisions_with_each_index() -> Result<()> {
    check_binary("warm", &[])?;
    check_binary("warm", &["--no-lsm-fences"])?;
    for mode in ["buffered", "first", "locked", "advisory"] {
        let mut opts = vec!["--lsm-index", mode];
        if mode == "advisory" {
            opts.extend(["--index-pages", "1"]);
        }
        check_binary("warm", &opts)?;
        opts.push("--no-lsm-fences");
        check_binary("warm", &opts)?;
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring, loopback TCP and up to 20 KiB of lockable memory"]
fn concurrent_searches_share_one_logical_table_and_its_page_budget() -> Result<()> {
    for mode in ["buffered", "first", "locked"] {
        check_binary("warm", &["--queries", "3", "--lsm-index", mode])?;
    }
    for budget in ["1", "4"] {
        check_binary(
            "warm",
            &[
                "--queries",
                "3",
                "--lsm-index",
                "advisory",
                "--index-pages",
                budget,
            ],
        )?;
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring, loopback TCP and 64 KiB of lockable memory"]
fn mlock_serves_overlapping_runs_directly() -> Result<()> {
    check_binary("mlock", &[])?;
    check_binary("mlock", &["--queries", "2"])
}

#[cfg(feature = "ebpf")]
#[test]
#[ignore = "requires io_uring struct_ops and loopback TCP"]
fn cold_serves_overlapping_runs_with_ebpf() -> Result<()> {
    check_binary("cold", &[])?;
    check_binary("cold", &["--queries", "2"])
}

#[test]
fn failed_lock_prevents_service_before_listening() -> Result<()> {
    use std::os::unix::process::CommandExt;
    // Privileged guests can bypass RLIMIT_MEMLOCK.
    if unsafe { libc::geteuid() } == 0 {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let file = tmp.path().join("immutable");
    assert!(
        Command::new(KV)
            .arg("lsm-build")
            .arg(&file)
            .args(["--records", "16", "--bytes", "0", "--tables", "2"])
            .status()?
            .success()
    );
    // Two 4 KiB indexes fit the first limit, the entire file does not.
    // The second limit cannot cover both indexes even on a warm table.
    for (opts, bytes) in [
        (&["--table-policy", "mlock"][..], 8192),
        (&["--table-policy", "warm"], 4096),
        (&["--table-policy", "warm", "--lsm-index", "locked"], 4096),
    ] {
        let mut server = Command::new(KV);
        server
            .arg("serve")
            .arg(&file)
            .args(opts)
            // Bound execution if this user can bypass the quota.
            .args(["--addr", "127.0.0.1:0", "--outbound", "1"]);
        // SAFETY: change only the test child's limit before exec.
        unsafe {
            server.pre_exec(move || {
                let limit = libc::rlimit {
                    rlim_cur: bytes,
                    rlim_max: bytes,
                };
                if libc::setrlimit(libc::RLIMIT_MEMLOCK, &limit) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let output = server.output()?;
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        let error = String::from_utf8(output.stderr)?;
        assert!(error.contains("RLIMIT_MEMLOCK"), "{error}");
        assert_eq!(error.contains("--lsm-index buffered"), opts[1] == "warm");
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring, loopback TCP and 96 KiB of lockable memory"]
fn reopening_a_logical_table_changes_only_its_policy() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = tmp.path().join("snapshot");
    let new = tmp.path().join("empty");
    let old = tmp.path().join("one");
    // Exercise a maximum-length binary key and a record too long for u16.
    let key: Vec<_> = (0..=255u8).collect();
    let value = vec![0xab; 70_003];
    let hex = |s: &[u8]| s.iter().map(|b| format!("{b:02x}")).collect::<String>();
    fs::write(&new, "")?;
    fs::write(
        &old,
        serde_json::json!({"key":hex(&key), "value":hex(&value)}).to_string(),
    )?;
    assert!(
        Command::new(KV)
            .arg("lsm-build")
            .arg(&file)
            .arg("--run")
            .arg(&new)
            .arg("--run")
            .arg(&old)
            .status()?
            .success()
    );
    let original = fs::read(&file)?;
    let mut warm_index = None;
    for (policy, options) in [
        ("warm", &[][..]),
        ("mlock", &[]),
        ("warm", &["--lsm-index", "locked", "--lsm-fences"]),
    ] {
        let mut cmd = Command::new(KV);
        cmd.arg("serve").arg(&file).args([
            "--table-policy",
            policy,
            "--clients",
            "1",
            "--addr",
            "127.0.0.1:0",
        ]);
        let hybrid = policy == "warm";
        cmd.args(options);
        let mut server = Service(cmd.stdout(Stdio::piped()).spawn()?);
        let mut lines = BufReader::new(server.0.stdout.take().unwrap()).lines();
        let hello: Value = serde_json::from_str(&lines.next().context("listen")??)?;
        assert_eq!(hello["table_policy"], policy);
        assert_eq!(hello["tuning"]["lsm_tables"], 2);
        if hybrid {
            // The warm default must reproduce the measured locked + directory setup.
            let index = &hello["index"];
            assert_eq!(index["locked_bytes"], 2 * 4096);
            assert!(index["fence_bytes"].as_u64().unwrap() > 0);
            assert_eq!(warm_index.get_or_insert_with(|| index.clone()), index);
        }
        let mut stream = TcpStream::connect(hello["listen"].as_str().context("address")?)?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        for id in [1u64, 2] {
            let mut get = Vec::new();
            get.extend(id.to_be_bytes());
            get.extend(1_000_000u64.to_be_bytes());
            get.extend((key.len() as u16).to_be_bytes());
            get.extend(&key);
            stream.write_all(&get)?;
            let mut header = [0; 13];
            stream.read_exact(&mut header)?;
            assert_eq!(&header[..8], &id.to_be_bytes());
            assert_eq!(header[8], 0);
            assert_eq!(
                u32::from_be_bytes(header[9..].try_into()?) as usize,
                value.len()
            );
            let mut body = vec![0; value.len()];
            stream.read_exact(&mut body)?;
            assert!(body == value);
        }
        drop(stream);
        let done: Value = serde_json::from_str(&lines.next().context("final")??)?;
        assert!(server.0.wait()?.success());
        let stats = &done["stats"];
        assert_eq!(stats["range_skips"], 2);
        assert_eq!(stats["whole_values"], u64::from(hybrid));
        assert_eq!(stats["mapped_values"], if hybrid { 1 } else { 2 });
        assert_eq!(stats["record_reuses"], u64::from(hybrid));
        assert_eq!(stats["direct_candidates"], if hybrid { 0 } else { 2 });
        assert_eq!(stats["file_sqes"], u64::from(hybrid));
        assert_eq!(
            stats["file_bytes"],
            if hybrid {
                8 + key.len() + value.len()
            } else {
                0
            }
        );
        assert_eq!(stats["advice_sqes"], 0);
        assert!(fs::read(&file)? == original);
    }
    Ok(())
}

fn check_binary(policy: &str, options: &[&str]) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = tmp.path().join("snapshot");
    let mut build = Command::new(KV);
    build.arg("lsm-build").arg(&file);
    let mut old = String::new();
    for i in (0..600u16).rev() {
        writeln!(
            old,
            r#"{{"key":"aabbccddeeff0011{i:04x}","value":"{i:04x}"}}"#
        )?;
    }
    for (i, lines) in [
        r#"{"key":"00","value":null}
{"key":"0000","value":""}
{"key":"0000000000000000","value":"00ff"}
{"key":"aabbccddeeff001100fe","value":"55"}"#
            .into(),
        format!(
            r#"{{"key":"00","value":"0a"}}
{{"key":"0000000000000000","value":null}}
{{"key":"aabbccddeeff001101fe","value":null}}
{{"key":"{}","value":"ab"}}"#,
            "ff".repeat(256)
        ),
        old,
    ]
    .iter()
    .enumerate()
    {
        let run = tmp.path().join(format!("{i}.jsonl"));
        fs::write(&run, lines)?;
        build.arg("--run").arg(run);
    }
    assert!(build.status()?.success());
    let mut server = Service(
        Command::new(KV)
            .arg("serve")
            .arg(&file)
            .args(["--table-policy", policy])
            .args(options)
            .args([
                "--addr",
                "127.0.0.1:0",
                "--clients",
                "2",
                "--target-us",
                "50000",
            ])
            .stdout(Stdio::piped())
            .spawn()?,
    );
    let mut lines = BufReader::new(server.0.stdout.take().unwrap()).lines();
    let hello: Value = serde_json::from_str(&lines.next().context("listen")??)?;
    assert_eq!(hello["tuning"]["lsm_tables"], 3);
    assert_eq!(hello["fixed_file"], true);
    assert_eq!(hello["table_policy"], policy);
    let cold = policy == "cold";
    let lock_all = policy == "mlock";
    assert_eq!(hello["lookup"], if cold { "ebpf" } else { "rust" });
    let option = |flag| {
        options
            .windows(2)
            .find(|pair| pair[0] == flag)
            .map(|pair| pair[1])
    };
    let queries = option("--queries").unwrap_or("1").parse::<usize>()?;
    assert_eq!(hello["tuning"]["queries"], queries);
    let mode = option("--lsm-index").unwrap_or(if cold { "buffered" } else { "locked" });
    assert_eq!(hello["index"]["mode"], mode);
    let size = fs::metadata(&file)?.len();
    let lock_bytes = match mode {
        "first" => 3 * 4096,
        "locked" if lock_all => size.next_multiple_of(4096),
        "locked" => 5 * 4096,
        _ => 0,
    };
    assert_eq!(hello["index"]["locked_bytes"], lock_bytes);
    if !cold {
        // Check the actual locked mappings before any record access.
        let smaps = fs::read_to_string(format!("/proc/{}/smaps", server.0.id()))?;
        let mut selected = false;
        let mut mappings = 0;
        let mut pinned = 0;
        for line in smaps.lines() {
            if line
                .split_whitespace()
                .next()
                .is_some_and(|field| field.contains('-'))
            {
                selected = line.ends_with(file.to_str().unwrap());
                mappings += usize::from(selected);
            } else if selected && line.starts_with("Locked:") {
                pinned += line.split_whitespace().nth(1).unwrap().parse::<u64>()? * 1024;
            }
        }
        let index_sets = match mode {
            "buffered" => 0,
            "advisory" => queries.min(option("--index-pages").unwrap().parse()?),
            _ => usize::from(!lock_all),
        };
        assert_eq!(mappings, 1 + 3 * index_sets);
        assert_eq!(pinned, lock_bytes);
    }
    let addr = hello["listen"].as_str().unwrap();
    let mut stream = TcpStream::connect(addr)?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    let suffix = |i: u16| {
        [
            &[0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0, 0x11][..],
            &i.to_be_bytes(),
        ]
        .concat()
    };
    let cases = [
        (vec![0xff; 256], Some(vec![0xab])),
        (vec![0], None),
        (vec![0, 0], Some(vec![])),
        (vec![0; 8], Some(vec![0, 255])),
        (vec![0; 9], None),
        (suffix(253), Some(vec![0, 253])),
        (suffix(254), Some(vec![0x55])),
        (suffix(509), Some(vec![1, 253])),
        (suffix(510), None),
        (suffix(599), Some(vec![2, 87])),
        (suffix(600), None),
    ];
    let mut wire = Vec::new();
    let mut expected = BTreeMap::new();
    for (i, (key, value)) in cases.into_iter().enumerate() {
        let id = i as u64 + 10;
        wire.extend(id.to_be_bytes());
        wire.extend(1_000_000u64.to_be_bytes());
        wire.extend((key.len() as u16).to_be_bytes());
        wire.extend(key);
        expected.insert(id, value);
    }
    // Split both the header and the 256-byte key. Coalesce the remaining GETs.
    stream.write_all(&wire[..13])?;
    stream.write_all(&wire[13..55])?;
    stream.write_all(&wire[55..])?;
    while !expected.is_empty() {
        let mut header = [0; 13];
        stream.read_exact(&mut header)?;
        let id = u64::from_be_bytes(header[..8].try_into()?);
        let len = u32::from_be_bytes(header[9..].try_into()?) as usize;
        let value = expected.remove(&id).context("stray reply")?;
        assert_eq!(header[8], u8::from(value.is_none()), "id {id}");
        let value = value.unwrap_or_default();
        assert_eq!(len, value.len(), "id {id}");
        let mut body = vec![0; len];
        stream.read_exact(&mut body)?;
        assert_eq!(value, body, "id {id}");
    }
    drop(stream);
    let get = Command::new(KV)
        .args(["get", "--key-hex", "0000000000000000", "--addr", addr])
        .output()?;
    assert!(get.status.success());
    assert!(String::from_utf8(get.stdout)?.ends_with(" value_hex=00ff\n"));
    let done: Value = serde_json::from_str(&lines.next().context("final")??)?;
    assert!(server.0.wait()?.success());
    let stats = &done["stats"];
    let workers = done["queries"].as_array().unwrap();
    assert_eq!(workers.len(), queries);
    for w in workers {
        assert_eq!(w["admitted"], w["query"]["published"]);
        assert_eq!(w["admitted"], w["query"]["searches"]);
    }
    for counter in ["searches", "file_reads", "file_sqes", "tombstones"] {
        let sum = workers
            .iter()
            .map(|w| w["query"][counter].as_u64().unwrap())
            .sum::<u64>();
        assert_eq!(stats[counter], sum, "{counter}");
    }
    let fences = !cold && !options.contains(&"--no-lsm-fences");
    if fences {
        assert!(hello["index"]["fence_bytes"].as_u64().unwrap() > 0);
        assert!(stats["range_skips"].as_u64().unwrap() > 0);
        assert_eq!(
            stats["index_pages"].as_u64().unwrap() + stats["range_skips"].as_u64().unwrap(),
            stats["tables_visited"]
        );
    } else if !cold {
        assert_eq!(hello["index"]["fence_bytes"], 0);
        assert_eq!(stats["range_skips"], 0);
    }
    assert_eq!(stats["searches"], 12);
    assert_eq!(stats["completed"], 12);
    assert_eq!(stats["tombstones"], 2);
    assert!(stats["key_reads"].as_u64().unwrap() > 12);
    assert_eq!(stats["io_errors"], 0);
    assert_eq!(stats["file_sqes"], stats["file_cqes"]);
    if cold {
        assert!(stats["bpf_jit_bytes"].as_u64().unwrap() > 0);
        assert!(stats["bpf_enters"].as_u64().unwrap() > 0);
        assert_eq!(stats["file_reads"], 7);
        assert_eq!(stats["file_sqes"], stats["file_reads"]);
    } else {
        assert_eq!(stats["bpf_enters"].as_u64().unwrap_or(0), 0);
        assert_eq!(
            hello["index"]["records"],
            if lock_all { "direct" } else { "hybrid" }
        );
        assert_eq!(
            hello["index"]["record_bitmap_bytes"].as_u64().unwrap() > 0,
            !lock_all
        );
        assert_eq!(hello["index"]["record_end_bytes"], 5 * 8);
        assert_eq!(hello["index"]["record_mapping_bytes"], size);
        assert_eq!(
            stats["mapped_values"].as_u64().unwrap() + stats["whole_values"].as_u64().unwrap(),
            7
        );
        assert_eq!(stats["file_reads"], stats["whole_values"]);
        let reads = stats["record_reads"].as_u64().unwrap();
        if lock_all {
            assert_eq!(stats["direct_candidates"], stats["key_reads"]);
            assert_eq!(stats["record_reuses"], 0);
            assert_eq!(reads, 0);
            assert_eq!(stats["mapped_values"], 7);
            assert_eq!(stats["file_enters"], 0);
            assert_eq!(stats["file_bytes"], 0);
        } else {
            assert_eq!(stats["direct_candidates"], 0);
            assert!(reads > 0 && stats["record_reuses"].as_u64().unwrap() > 0);
            assert_eq!(
                reads + stats["record_reuses"].as_u64().unwrap(),
                stats["key_reads"]
            );
            // The last, separate client repeated a key after the first client drained.
            assert!(stats["mapped_values"].as_u64().unwrap() >= 1);
        }
        if mode != "advisory" {
            assert_eq!(stats["advice_sqes"], 0);
        }
        let mapped = match mode {
            "first" if fences => {
                assert!(stats["mapped_pages"].as_u64().unwrap() > 0);
                assert!(
                    stats["mapped_pages"].as_u64().unwrap()
                        < stats["index_pages"].as_u64().unwrap()
                );
                stats["mapped_pages"].as_u64().unwrap()
            }
            "first" => stats["tables_visited"].as_u64().unwrap(),
            "locked" => stats["index_pages"].as_u64().unwrap(),
            "advisory" => {
                assert_eq!(stats["advice_sqes"], stats["advice_cqes"]);
                assert_eq!(stats["discard_errors"], 0);
                assert_eq!(stats["population_errors"], 0);
                assert!(stats["promotions"].as_u64().unwrap() > 0);
                assert!(
                    stats["peak_eligible"].as_u64().unwrap()
                        <= option("--index-pages").unwrap().parse()?
                );
                stats["mapped_pages"].as_u64().unwrap()
            }
            _ => 0,
        };
        assert_eq!(stats["mapped_pages"], mapped);
        assert_eq!(
            stats["file_sqes"].as_u64().unwrap(),
            stats["index_pages"].as_u64().unwrap() - mapped + reads
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn short_index_read_closes_peer_without_a_false_miss() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = tmp.path().join("snapshot");
    assert!(
        Command::new(KV)
            .arg("lsm-build")
            .arg(&file)
            .args(["--tables", "1", "--records", "32", "--bytes", "4"])
            .status()?
            .success()
    );
    let mut cmd = Command::new(KV);
    cmd.arg("serve").arg(&file);
    // Fault injection requires an index read, never a truncated mapped access.
    if cfg!(feature = "ebpf") {
        cmd.args(["--table-policy", "cold"]);
    } else {
        cmd.args(["--table-policy", "warm", "--lsm-index", "buffered"]);
    }
    let mut server = Service(
        cmd.args(["--addr", "127.0.0.1:0", "--clients", "1"])
            .stdout(Stdio::piped())
            .spawn()?,
    );
    let mut lines = BufReader::new(server.0.stdout.take().unwrap()).lines();
    let hello: Value = serde_json::from_str(&lines.next().context("listen")??)?;
    let mut stream = TcpStream::connect(hello["listen"].as_str().unwrap())?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    fs::OpenOptions::new()
        .write(true)
        .open(file)?
        .set_len(4100)?;
    stream.write_all(&1u64.to_be_bytes())?;
    stream.write_all(&1_000_000u64.to_be_bytes())?;
    stream.write_all(&8u16.to_be_bytes())?;
    stream.write_all(&0u64.to_be_bytes())?;
    assert_eq!(stream.read(&mut [0; 13])?, 0);
    let done: Value = serde_json::from_str(&lines.next().context("final")??)?;
    assert!(server.0.wait()?.success());
    let stats = &done["stats"];
    assert_eq!(stats["io_errors"], 1);
    assert_eq!(stats["canceled"], 1);
    assert_eq!(stats["completed"], 0);
    Ok(())
}
