//! Optional upper level of the immutable LSM index. Table headers and full
//! boundary keys are collected as startup validation passes over the records.
use lsm_reader::{Table, pages};

pub(super) struct Fences {
    pub table: Table,
    minimum: Box<[u8]>,
    upper: Vec<Box<[u8]>>,
}

impl Fences {
    pub fn new(table: Table, minimum: &[u8]) -> Self {
        Self {
            table,
            minimum: minimum.into(),
            upper: Vec::with_capacity(pages(table.rows) as usize),
        }
    }

    pub fn push(&mut self, key: &[u8]) {
        // An empty run still has a header page but has no boundary key.
        if self.table.rows != 0 {
            self.upper.push(key.into());
        }
    }

    pub fn candidate(&self, key: &[u8]) -> Option<u32> {
        if key < &*self.minimum || key > self.upper.last()?.as_ref() {
            return None;
        }
        Some(self.upper.partition_point(|end| end.as_ref() < key) as u32)
    }

    /// Requested heap bytes, excluding allocator metadata.
    pub fn storage(&self) -> usize {
        self.minimum.len()
            + self.upper.capacity() * size_of::<Box<[u8]>>()
            + self.upper.iter().map(|k| k.len()).sum::<usize>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_gap_and_hit_across_full_and_partial_pages() -> anyhow::Result<()> {
        use crate::lsm::{self, Build};
        use lsm_reader::{Action, PAGE, Search};
        use std::{fmt::Write, fs};

        let dir = tempfile::tempdir()?;
        let run = dir.path().join("keys");
        let file = dir.path().join("db");
        let mut rows = String::new();
        // All prefixes collide. A miss between pages must not escape
        // the chosen page when resuming after a full-key comparison.
        for i in (1..=1533).step_by(2) {
            writeln!(rows, r#"{{"key":"0000000000000000{i:04x}","value":"ab"}}"#)?;
        }
        fs::write(&run, rows)?;
        lsm::build(Build {
            file: file.clone(),
            records: 0,
            tables: 0,
            bytes: 0,
            runs: vec![run],
        })?;
        let mut index = None;
        let (_, header) = lsm::inspect(&file, |_, table, _, first, last, _| {
            index
                .get_or_insert_with(|| Fences::new(table, first))
                .push(last);
        })?;
        let f = index.unwrap();
        let db = fs::read(file)?;
        let mut bad = Search::new(header);
        assert_eq!(bad.select_page(f.table, Some(4)), Action::Corrupt);
        for i in 0..=1534u16 {
            let mut key = [0; 10];
            key[8..].copy_from_slice(&i.to_be_bytes());
            let mut search = Search::new(header);
            let mut action = search.select_page(f.table, f.candidate(&key));
            let mut page = None;
            loop {
                match action {
                    Action::ReadPage {
                        offset,
                        first: false,
                    } => {
                        let bytes = &db[offset as usize..][..PAGE];
                        assert!(page.replace(bytes).is_none());
                        action = search.resume(&key, bytes, &[]);
                    }
                    Action::ReadKey { offset, len } => {
                        let record = &db[offset as usize..][..len as usize];
                        action = search.resume(&key, page.unwrap(), record);
                    }
                    Action::Found(record) if i % 2 == 1 => {
                        assert_eq!(record.offset, f.table.data + u64::from(i / 2) * 19 + 18);
                        break;
                    }
                    Action::Miss if i % 2 == 0 => break,
                    other => panic!("unexpected response for {i}: {other:?}"),
                }
            }
        }
        Ok(())
    }

    #[test]
    fn full_boundaries_disambiguate_shared_prefixes_and_zeroes() {
        let t = Table {
            next: 0,
            rows: 511,
            data: 4 * 4096,
            end: 30000,
        };
        let mut f = Fences::new(t, b"aaaaaaaa");
        for k in [b"aaaaaaaa\0".as_slice(), b"aaaaaaaa\0\x01", b"zzzzzzzz"] {
            f.push(k);
        }
        assert_eq!(f.candidate(b"aaaaaaa"), None);
        assert_eq!(f.candidate(b"aaaaaaaa"), Some(0));
        assert_eq!(f.candidate(b"aaaaaaaa\0"), Some(0));
        assert_eq!(f.candidate(b"aaaaaaaa\0\0"), Some(1));
        assert_eq!(f.candidate(b"aaaaaaaa\0\x01"), Some(1));
        assert_eq!(f.candidate(b"aaaaaaaa\0\x02"), Some(2));
        assert_eq!(f.candidate(b"zzzzzzzz"), Some(2));
        assert_eq!(f.candidate(b"zzzzzzzz\0"), None);
        let empty = Fences::new(Table { rows: 0, ..t }, &[]);
        assert_eq!(empty.candidate(b"abc"), None);
    }
}
