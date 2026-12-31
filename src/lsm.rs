//! Offline construction and one streaming validation pass over immutable tables.
use std::{
    fs::File,
    io::{BufRead, BufReader, BufWriter, Seek, SeekFrom, Write},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use lsm_reader::{
    HEADER, Header, KEY_LIMIT, KEY_READ, META, PAGE, ROW_LIMIT, TABLE_LIMIT, Table, VALUE_LIMIT,
    align, pages, prefix,
};
use serde::Deserialize;
use tempfile::NamedTempFile;

use crate::fixture::pattern;

#[derive(Args)]
pub struct Build {
    pub file: PathBuf,
    /// Generate numeric keys 0..records, partitioned by key modulo tables.
    #[arg(long, default_value_t = 4096)]
    pub records: u64,
    #[arg(long, default_value_t = 4096)]
    pub bytes: u32,
    #[arg(long, default_value_t = 1)]
    pub tables: u32,
    /// One JSON Lines file per table, newest first. Use hex key/value strings or a null value for a tombstone.
    #[arg(long = "run", conflicts_with_all = ["records", "bytes", "tables"])]
    pub runs: Vec<PathBuf>,
}

pub fn decode_hex(s: &str) -> Result<Vec<u8>> {
    ensure!(
        s.len().is_multiple_of(2) && s.bytes().all(|b| b.is_ascii_hexdigit()),
        "expected pairs of hex digits"
    );
    (0..s.len())
        .step_by(2)
        .map(|i| Ok(u8::from_str_radix(&s[i..i + 2], 16)?))
        .collect()
}

enum Value {
    Generated(u64, u32),
    Bytes(Vec<u8>),
    Delete,
}

impl Value {
    fn len(&self) -> u32 {
        match self {
            Self::Generated(_, n) => *n,
            Self::Bytes(bytes) => bytes.len() as u32,
            Self::Delete => 0,
        }
    }
}

struct Row {
    key: Vec<u8>,
    value: Value,
}

impl Row {
    fn len(&self) -> u64 {
        (META + self.key.len()) as u64 + u64::from(self.value.len())
    }
}

fn import(path: &Path) -> Result<Vec<Row>> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Input {
        key: String,
        // Missing "value" must not silently become a delete.
        value: serde_json::Value,
    }
    fn decode(line: &str) -> Result<Row> {
        let item: Input = serde_json::from_str(line)?;
        ensure!(
            (2..=KEY_LIMIT * 2).contains(&item.key.len()),
            "key length must be 1..={KEY_LIMIT}"
        );
        let value = match item.value {
            serde_json::Value::Null => Value::Delete,
            serde_json::Value::String(s) => {
                ensure!(s.len() <= 2 * VALUE_LIMIT as usize, "value too large");
                Value::Bytes(decode_hex(&s)?)
            }
            _ => bail!("expected a hex string or null for value"),
        };
        Ok(Row {
            key: decode_hex(&item.key)?,
            value,
        })
    }
    let mut rows = Vec::new();
    for (i, line) in BufReader::new(File::open(path)?).lines().enumerate() {
        ensure!(i < ROW_LIMIT as usize, "too many records per table");
        rows.push(decode(&line?).with_context(|| format!("{} line {}", path.display(), i + 1))?);
    }
    rows.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    ensure!(
        rows.windows(2).all(|p| p[0].key != p[1].key),
        "duplicate key in {}",
        path.display()
    );
    Ok(rows)
}

pub fn build(cfg: Build) -> Result<()> {
    let tables = if cfg.runs.is_empty() {
        ensure!(
            cfg.records != 0 && cfg.bytes <= VALUE_LIMIT,
            "invalid fixture dimensions"
        );
        cfg.tables
    } else {
        u32::try_from(cfg.runs.len())?
    };
    ensure!(
        (1..=TABLE_LIMIT).contains(&tables),
        "expected 1..={TABLE_LIMIT} tables"
    );
    ensure!(
        !cfg.runs.is_empty() || cfg.records <= u64::from(ROW_LIMIT) * u64::from(tables),
        "too many records per table"
    );
    let dir = cfg
        .file
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut temp = NamedTempFile::new_in(dir)?;
    let mut out = BufWriter::new(temp.as_file_mut());
    let mut header = Header {
        tables,
        max_value: 0,
        size: PAGE as u64,
    };
    let mut scratch = Vec::new();
    for ordinal in 0..tables {
        let rows = if cfg.runs.is_empty() {
            (u64::from(ordinal)..cfg.records)
                .step_by(tables as usize)
                .map(|k| Row {
                    key: k.to_be_bytes().to_vec(),
                    value: Value::Generated(k, cfg.bytes),
                })
                .collect()
        } else {
            import(&cfg.runs[ordinal as usize])?
        };
        let count = rows.len() as u32;
        let length = rows.iter().map(Row::len).sum::<u64>();
        let base = align(header.size).context("table offset overflow")?;
        let data = base + u64::from(pages(count)) * PAGE as u64;
        header.size = data + length;
        let next = if ordinal + 1 == tables {
            0
        } else {
            align(header.size).context("file too large")?
        };
        out.seek(SeekFrom::Start(base))?;
        out.write_all(&Table::encode(count, length, next))?;
        let mut offset = 0u64;
        for row in &rows {
            out.write_all(&prefix(&row.key))?;
            out.write_all(&offset.to_be_bytes())?;
            offset += row.len();
        }
        out.seek(SeekFrom::Start(data))?;
        for Row { key, value } in rows {
            let len = value.len();
            header.max_value = header.max_value.max(len);
            out.write_all(&(key.len() as u16).to_be_bytes())?;
            out.write_all(&[u8::from(matches!(value, Value::Delete)), 0])?;
            out.write_all(&len.to_be_bytes())?;
            out.write_all(&key)?;
            match value {
                Value::Generated(k, size) => {
                    scratch.resize(size as usize, 0);
                    pattern(k, &mut scratch);
                    out.write_all(&scratch)?;
                }
                Value::Bytes(bytes) => out.write_all(&bytes)?,
                Value::Delete => (),
            }
        }
    }
    out.rewind()?;
    out.write_all(&header.encode())?;
    out.flush()?;
    drop(out);
    // An empty final table still has a full first index page.
    temp.as_file().set_len(header.size)?;
    temp.as_file().sync_all()?;
    temp.persist_noclobber(&cfg.file)
        .context("choose a new LSM file")?;
    Ok(())
}

/// Reject corrupt ordering, pointers or record framing before accepting a GET.
/// The cold reader needs only the file header.
#[cfg(any(test, feature = "ebpf"))]
pub fn open(path: &Path) -> Result<(File, Header)> {
    inspect(path, |_, _, _, _, _, _| {})
}

/// Optional index metadata comes from the same descriptor and checked chain.
pub fn inspect(
    path: &Path,
    mut index_page: impl FnMut(u64, Table, u32, &[u8], &[u8], u64),
) -> Result<(File, Header)> {
    let file = File::open(path)?;
    let mut page = [0; PAGE];
    file.read_exact_at(&mut page[..HEADER], 0)?;
    let header =
        Header::parse(&page, file.metadata()?.len()).context("invalid LSM file header or size")?;
    let mut base = PAGE as u64;
    let mut max_value = 0;
    let mut scratch = [0; KEY_READ];
    for ordinal in 0..header.tables {
        file.read_exact_at(&mut page, base)?;
        let table =
            Table::parse(header, base, ordinal, &page).context("invalid table header or chain")?;
        let mut next = table.data;
        let mut previous = Vec::with_capacity(KEY_LIMIT);
        let mut first = Vec::new();
        for p in 0..pages(table.rows) {
            if p != 0 {
                file.read_exact_at(&mut page, base + u64::from(p) * PAGE as u64)?;
            }
            for i in 0..table.page_rows(p).context("invalid page")? {
                let entry = table.entry(p, i, &page).context("invalid record offset")?;
                ensure!(entry.offset == next, "noncontiguous records");
                file.read_exact_at(&mut scratch[..entry.read_len as usize], entry.offset)?;
                let (key, value) = entry
                    .parse(&scratch, table, header.max_value)
                    .context("invalid record")?;
                ensure!(previous.as_slice() < key, "duplicate or unsorted key");
                if p == 0 && i == 0 {
                    first.extend_from_slice(key);
                }
                previous.clear();
                previous.extend_from_slice(key);
                let len = value.map_or(0, |r| r.len);
                max_value = max_value.max(len);
                next += (META + key.len()) as u64 + u64::from(len);
            }
            index_page(base, table, p, &first, &previous, next);
        }
        ensure!(next == table.end, "table length mismatch");
        base = table.next;
    }
    ensure!(max_value == header.max_value, "incorrect largest value");
    Ok((file, header))
}

#[cfg(test)]
mod tests;
