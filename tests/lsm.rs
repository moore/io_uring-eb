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
#[ignore = "requires io_uring and loopback TCP"]
fn binary_lookups_match_across_runs_and_page_boundaries() -> Result<()> {
    check_binary(&[])
}

#[cfg(not(feature = "ebpf"))]
#[test]
#[ignore = "requires io_uring, loopback TCP and 20 KiB of lockable memory"]
fn locked_indexes_preserve_binary_search_across_key_reads() -> Result<()> {
    for mode in ["first", "locked"] {
        check_binary(&["--lsm-index", mode])?;
    }
    Ok(())
}

#[cfg(not(feature = "ebpf"))]
#[test]
#[ignore = "requires io_uring memory advice and loopback TCP"]
fn advisory_cache_preserves_binary_lookup_with_one_or_many_pages() -> Result<()> {
    for pages in ["1", "5"] {
        check_binary(&["--lsm-index", "advisory", "--index-pages", pages])?;
    }
    Ok(())
}

#[cfg(not(feature = "ebpf"))]
#[test]
#[ignore = "requires io_uring, loopback TCP and 20 KiB of lockable memory"]
fn exact_fences_route_shared_prefixes_across_tables() -> Result<()> {
    for mode in ["buffered", "first", "locked"] {
        check_binary(&["--lsm-index", mode, "--lsm-fences"])?;
    }
    check_binary(&[
        "--lsm-index",
        "advisory",
        "--index-pages",
        "2",
        "--lsm-fences",
    ])
}

#[cfg(not(feature = "ebpf"))]
#[test]
#[ignore = "requires io_uring memory advice, loopback TCP and 20 KiB of lockable memory"]
fn populated_records_preserve_binary_keys_tombstones_and_page_edges() -> Result<()> {
    for mode in ["buffered", "first", "locked", "advisory"] {
        let mut opts = vec!["--lsm-index", mode];
        if mode == "advisory" {
            opts.extend(["--index-pages", "1"]);
        }
        for records in ["read", "populate", "reuse"] {
            let mut args = opts.clone();
            args.extend(["--lsm-records", records]);
            check_binary(&args)?;
            args.push("--lsm-fences");
            check_binary(&args)?;
        }
    }
    Ok(())
}

#[cfg(not(feature = "ebpf"))]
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
    let mut server = Command::new(KV);
    server
        .arg("serve")
        .arg(file)
        // Also bound execution if this user can bypass the quota. The
        // unusable response budget is checked after index setup.
        .args([
            "--lsm-index",
            "locked",
            "--addr",
            "127.0.0.1:0",
            "--outbound",
            "1",
        ]);
    // SAFETY: change only the test child's limit using an async-signal-safe syscall.
    unsafe {
        server.pre_exec(|| {
            let limit = libc::rlimit {
                rlim_cur: 4096,
                rlim_max: 4096,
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
    assert!(String::from_utf8(output.stderr)?.contains("mlock"));
    Ok(())
}

fn check_binary(options: &[&str]) -> Result<()> {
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
    let engine = if cfg!(feature = "ebpf") {
        "ebpf"
    } else {
        "rust"
    };
    assert_eq!(hello["lookup"], engine);
    let option = |flag| {
        options
            .windows(2)
            .find(|pair| pair[0] == flag)
            .map(|pair| pair[1])
    };
    let mode = option("--lsm-index").unwrap_or("buffered");
    assert_eq!(hello["index"]["mode"], mode);
    let locked = match mode {
        "first" => 3 * 4096,
        "locked" => 5 * 4096,
        _ => 0,
    };
    assert_eq!(hello["index"]["locked_bytes"], locked);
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
    let fences = options.contains(&"--lsm-fences");
    if fences {
        assert!(hello["index"]["fence_bytes"].as_u64().unwrap() > 0);
        assert!(stats["range_skips"].as_u64().unwrap() > 0);
        assert_eq!(
            stats["index_pages"].as_u64().unwrap() + stats["range_skips"].as_u64().unwrap(),
            stats["tables_visited"]
        );
    }
    assert_eq!(stats["searches"], 12);
    assert_eq!(stats["completed"], 12);
    assert_eq!(stats["tombstones"], 2);
    let records = option("--lsm-records").unwrap_or(if cfg!(feature = "ebpf") {
        "read"
    } else {
        "reuse"
    });
    let populated = records != "read";
    assert_eq!(stats["file_reads"], if populated { 0 } else { 7 });
    assert!(stats["key_reads"].as_u64().unwrap() > 12);
    assert_eq!(stats["io_errors"], 0);
    assert_eq!(stats["file_sqes"], stats["file_cqes"]);
    if cfg!(feature = "ebpf") {
        assert!(stats["bpf_jit_bytes"].as_u64().unwrap() > 0);
        assert!(stats["bpf_enters"].as_u64().unwrap() > 0);
        assert_eq!(stats["file_sqes"], stats["file_reads"]);
    } else {
        assert!(stats.get("bpf_enters").is_none());
        if populated {
            let reuse = records == "reuse";
            assert_eq!(hello["index"]["records"], records);
            assert_eq!(
                hello["index"]["record_bitmap_bytes"].as_u64().unwrap() > 0,
                reuse
            );
            assert_eq!(hello["index"]["record_end_bytes"], 5 * 8);
            assert_eq!(
                hello["index"]["record_mapping_bytes"],
                fs::metadata(&file)?.len()
            );
            assert_eq!(stats["mapped_values"], 7);
            assert_eq!(
                stats["record_populates"].as_u64().unwrap()
                    + stats["record_reuses"].as_u64().unwrap(),
                stats["key_reads"]
            );
            assert_eq!(stats["record_reuses"].as_u64().unwrap() > 0, reuse);
            assert_eq!(stats["record_population_errors"], 0);
            assert_eq!(stats["advice_sqes"], stats["advice_cqes"]);
            if mode != "advisory" {
                assert_eq!(stats["advice_sqes"], stats["record_populates"]);
            }
        } else {
            assert_eq!(hello["index"]["records"], "read");
            assert_eq!(hello["index"]["record_mapping_bytes"], 0);
            assert_eq!(hello["index"]["record_end_bytes"], 0);
            assert_eq!(stats["record_populates"], 0);
            assert!(stats["file_sqes"].as_u64().unwrap() > 12);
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
            stats["index_pages"].as_u64().unwrap() - mapped
                + if populated {
                    0
                } else {
                    stats["key_reads"].as_u64().unwrap() + 7
                }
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
    // Truncation is only valid as fault injection with an unmapped file.
    #[cfg(not(feature = "ebpf"))]
    cmd.args(["--lsm-records", "read"]);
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
