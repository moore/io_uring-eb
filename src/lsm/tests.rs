use super::*;
use lsm_reader::{Action, Search};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    fs,
};

fn hex(b: &[u8]) -> String {
    b.iter().map(|c| format!("{c:02x}")).collect()
}

// A synchronous test driver, independent of both the ring and the network.
fn lookup(f: &File, h: Header, key: &[u8]) -> Result<Action> {
    let mut search = Search::new(h);
    let mut page = [0; PAGE];
    let mut buf = [0; KEY_READ];
    let mut visited = BTreeSet::new();
    let mut calls = 0;
    let mut action = search.action();
    loop {
        let mut len = 0;
        match action {
            Action::ReadPage { offset, .. } => {
                assert!(visited.insert(offset), "reread {offset} for {key:?}");
                assert!(visited.len() <= 14 * h.tables as usize);
                f.read_exact_at(&mut page, offset)?;
            }
            Action::ReadKey { offset, len: n } => {
                len = n as usize;
                f.read_exact_at(&mut buf[..len], offset)?;
            }
            a => return Ok(a),
        }
        calls += 1;
        assert!(calls <= 50 * h.tables);
        action = search.resume(key, &page, &buf[..len]);
    }
}

#[test]
fn generated_page_edges_and_empty_tail() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    for (count, tables) in [(1, 8), (254, 1), (255, 1), (510, 1), (511, 1), (4096, 4)] {
        let file = tmp.path().join(count.to_string());
        build(Build {
            file: file.clone(),
            records: count,
            tables,
            bytes: 27,
            runs: vec![],
        })?;
        let (f, h) = open(&file)?;
        for i in 0..count {
            let Action::Found(r) = lookup(&f, h, &i.to_be_bytes())? else {
                panic!("missing {i}")
            };
            let mut bytes = [0; 27];
            let mut expected = [0; 27];
            pattern(i, &mut expected);
            f.read_exact_at(&mut bytes, r.offset)?;
            assert_eq!(bytes, expected);
        }
        assert_eq!(lookup(&f, h, &count.to_be_bytes())?, Action::Miss);
    }
    Ok(())
}

#[test]
fn reference_map_with_overlapping_runs_and_page_spanning_prefixes() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = tmp.path().join("db");
    let mut runs = vec![];
    let mut reference = BTreeMap::new();
    // Exercise every length, a second page of zero-padded prefixes and
    // bytewise comparisons above 0x7f. Include absent keys inside each range.
    let mut keys: Vec<_> = (1..=KEY_LIMIT).map(|n| vec![0; n]).collect();
    for n in 1..=KEY_LIMIT {
        keys.push(vec![255; n]);
        let mut binary = vec![0; n];
        pattern((n * 97) as u64, &mut binary);
        binary[0] = 0x80;
        keys.push(binary);
    }
    for i in 0..1700u32 {
        let mut k = b"collide!".to_vec();
        k.extend_from_slice(&i.to_be_bytes());
        keys.push(k);
    }
    for n in 0..8u8 {
        let path = tmp.path().join(n.to_string());
        let mut lines = String::new();
        for (i, k) in keys.iter().enumerate().rev() {
            if i % 7 == 6 || (i + usize::from(n) * 3) % 5 > 1 && n != 7 {
                continue;
            }
            let value = match (i + usize::from(n)) % 9 {
                0 => None,
                1 => Some(vec![]),
                _ => Some(vec![n, (i % 253) as u8]),
            };
            let v = value.as_ref().map(|v| hex(v));
            writeln!(lines, "{}", serde_json::json!({"key":hex(k),"value":v}))?;
            reference.entry(k.clone()).or_insert(value);
        }
        fs::write(&path, lines)?;
        runs.push(path);
    }
    build(Build {
        file: file.clone(),
        records: 0,
        tables: 0,
        bytes: 0,
        runs,
    })?;
    let (f, h) = open(&file)?;
    for key in &keys {
        let got = lookup(&f, h, key)?;
        match reference.get(key) {
            None => assert_eq!(got, Action::Miss),
            Some(None) => assert_eq!(got, Action::Tombstone),
            Some(Some(bytes)) => {
                let Action::Found(r) = got else {
                    panic!("unexpected {got:?} for {key:?}")
                };
                let mut out = vec![0; r.len as usize];
                f.read_exact_at(&mut out, r.offset)?;
                assert_eq!(&out, bytes);
            }
        }
    }
    Ok(())
}

#[test]
fn reject_corrupt_files_and_duplicate_keys() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = tmp.path().join("db");
    let build_numeric = || {
        build(Build {
            file: file.clone(),
            records: 6,
            tables: 2,
            bytes: 2,
            runs: vec![],
        })
    };
    build_numeric()?;
    assert!(build_numeric().is_err());
    let good = fs::read(&file)?;
    for (offset, bad) in [
        (0, vec![0]),
        (11, vec![9]),
        (PAGE, (PAGE as u64).to_be_bytes().to_vec()),
        (PAGE + HEADER, vec![255]),
        (PAGE + HEADER + 8, vec![255; 8]),
        (PAGE * 2, vec![0, 0]),
        (PAGE * 2 + 2, vec![1]),
        (PAGE * 2 + 4, vec![255; 4]),
        (PAGE * 2 + META, vec![77]),
    ] {
        let mut buf = good.clone();
        buf[offset..offset + bad.len()].copy_from_slice(&bad);
        fs::write(&file, buf)?;
        assert!(open(&file).is_err(), "{offset}");
    }
    fs::write(&file, &good[..good.len() - 1])?;
    assert!(open(&file).is_err());
    let run = tmp.path().join("bad");
    for s in [
        r#"{"key":"10"}"#,
        r#"{"key":"00","value":false}"#,
        r#"{"key":"01","value":null}
{"key":"01","value":""}"#,
        r#"{"key":"","value":null}"#,
        r#"{"key":"aa","value":"0"}"#,
    ] {
        fs::write(&run, s)?;
        let dst = tmp.path().join("out");
        assert!(
            build(Build {
                file: dst.clone(),
                records: 0,
                tables: 0,
                bytes: 0,
                runs: vec![run.clone()]
            })
            .is_err()
        );
        assert!(!dst.exists());
    }
    Ok(())
}

// Keep a byte-level example independent of Header/Table::encode. Both the
// current reader and a future kernel reader must see these same bytes.
#[test]
fn v1_layout_matches_the_published_offsets() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = tmp.path().join("db");
    let new = tmp.path().join("new");
    let old = tmp.path().join("old");
    fs::write(
        &new,
        "{\"key\":\"0100\",\"value\":\"\"}\n{\"key\":\"01\",\"value\":null}\n",
    )?;
    fs::write(&old, r#"{"key":"01","value":"ff00"}"#)?;
    build(Build {
        file: file.clone(),
        runs: vec![new, old],
        records: 0,
        tables: 0,
        bytes: 0,
    })?;
    let mut bytes = vec![0u8; 16_395];
    bytes[..8].copy_from_slice(b"UKVLSM1\n");
    bytes[8..16].copy_from_slice(&[0, 0, 0, 2, 0, 0, 0, 2]);
    bytes[16..24].copy_from_slice(&4096u64.to_be_bytes());
    bytes[24..32].copy_from_slice(&16_395u64.to_be_bytes());
    bytes[4096..4104].copy_from_slice(&12_288u64.to_be_bytes());
    bytes[4107] = 2;
    bytes[4119] = 19;
    // Both keys have the same padded prefix. Second record starts at byte 9.
    bytes[4128] = 1;
    bytes[4144] = 1;
    bytes[4159] = 9;
    bytes[8192..8201].copy_from_slice(&[0, 1, 1, 0, 0, 0, 0, 0, 1]);
    bytes[8201..8211].copy_from_slice(&[0, 2, 0, 0, 0, 0, 0, 0, 1, 0]);
    bytes[12299] = 1;
    bytes[12311] = 11;
    bytes[12320] = 1;
    bytes[16384..].copy_from_slice(&[0, 1, 0, 0, 0, 0, 0, 2, 1, 255, 0]);
    let actual = fs::read(&file)?;
    assert_eq!(actual.len(), bytes.len());
    for (offset, (a, b)) in actual.iter().zip(bytes).enumerate() {
        assert_eq!(*a, b, "at file offset {offset}");
    }
    let (f, h) = open(&file)?;
    assert_eq!(lookup(&f, h, &[1])?, Action::Tombstone);
    assert_eq!(
        lookup(&f, h, &[1, 0])?,
        Action::Found(lsm_reader::Record {
            offset: 8211,
            len: 0
        })
    );
    assert_eq!(lookup(&f, h, &[1, 0, 0])?, Action::Miss);
    Ok(())
}
