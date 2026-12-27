//! Fixed-width index. The server only opens the data file; it never maps record bytes.
use std::{
    collections::HashMap,
    fs::{self, File},
    io::{BufReader, BufWriter, Read, Write},
    path::Path,
};

use anyhow::{Context, Result, ensure};

use crate::wire::MAX_BODY;

const MAGIC: &[u8; 8] = b"UKV1IDX\n";
const ENTRY: u64 = 20; // u64 key, u64 offset, u32 length (big endian)

#[derive(Clone, Copy, Debug)]
pub struct Record {
    pub offset: u64,
    pub len: u32,
}

pub struct Snapshot {
    pub data: File,
    pub index: HashMap<u64, Record>,
}

impl Snapshot {
    pub fn open(dir: &Path) -> Result<Self> {
        let data = File::open(dir.join("records.bin"))?;
        let size = data.metadata()?.len();
        let mut input = BufReader::new(File::open(dir.join("index.bin"))?);
        let mut magic = [0; 8];
        input.read_exact(&mut magic)?;
        ensure!(&magic == MAGIC, "bad fixture version");
        let bytes = input.get_ref().metadata()?.len() - 8;
        ensure!(bytes.is_multiple_of(ENTRY), "truncated index");
        let mut index = HashMap::new();
        for _ in 0..bytes / ENTRY {
            let mut row = [0; ENTRY as usize];
            input.read_exact(&mut row)?;
            let key = u64::from_be_bytes(row[..8].try_into()?);
            let offset = u64::from_be_bytes(row[8..16].try_into()?);
            let len = u32::from_be_bytes(row[16..].try_into()?);
            let end = offset.checked_add(len as u64).context("range overflow")?;
            ensure!(
                len <= MAX_BODY && end <= size,
                "invalid range for key {key}"
            );
            ensure!(
                index.insert(key, Record { offset, len }).is_none(),
                "duplicate key {key}"
            );
        }
        Ok(Self { data, index })
    }
}

// Independent of the index and of file offsets. The client regenerates these
// bytes from the requested key, without warming the server's file cache.
pub fn pattern(key: u64, bytes: &mut [u8]) {
    let mut state = key.wrapping_add(1);
    for chunk in bytes.chunks_mut(8) {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
    }
}

pub fn build(dir: &Path, records: u64, bytes: u32) -> Result<()> {
    ensure!(
        records > 0 && bytes <= MAX_BODY,
        "invalid fixture dimensions"
    );
    records
        .checked_mul(bytes as u64)
        .context("fixture too large")?;
    fs::create_dir(dir).context("choose a new fixture directory")?;
    let mut data = BufWriter::new(File::create_new(dir.join("records.bin"))?);
    let mut index = BufWriter::new(File::create_new(dir.join("index.bin"))?);
    index.write_all(MAGIC)?;
    let mut buf = vec![0; bytes as usize];
    for key in 0..records {
        pattern(key, &mut buf);
        data.write_all(&buf)?;
        index.write_all(&key.to_be_bytes())?;
        index.write_all(&(key * bytes as u64).to_be_bytes())?;
        index.write_all(&bytes.to_be_bytes())?;
    }
    data.flush()?;
    index.flush()?;
    data.get_ref().sync_all()?;
    index.get_ref().sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixture_is_immutable_and_rejects_bad_ranges_and_duplicates() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path().join("fixture");
        build(&dir, 2, 17)?;
        assert!(build(&dir, 3, 11).is_err());
        assert_eq!(Snapshot::open(&dir)?.index[&1].offset, 17);
        let file = dir.join("index.bin");
        let bytes = fs::read(&file)?;
        for (pos, n) in [(28, 0), (16, u64::MAX), (16, 35)] {
            let mut bad = bytes.clone();
            bad[pos..pos + 8].copy_from_slice(&n.to_be_bytes());
            fs::write(&file, bad)?;
            assert!(Snapshot::open(&dir).is_err());
        }
        fs::write(&file, &bytes[..bytes.len() - 1])?;
        assert!(Snapshot::open(&dir).is_err());
        Ok(())
    }
}
