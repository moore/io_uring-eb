//! UKVLSM1. All offsets are absolute except the data-relative offset in an entry.
use core::convert::TryInto;

pub const MAGIC: &[u8; 8] = b"UKVLSM1\n";
pub const PAGE: usize = 4096;
pub const HEADER: usize = 32;
pub const ENTRY: usize = 16;
pub const META: usize = 8;
pub const KEY_LIMIT: usize = 256;
pub const KEY_READ: usize = META + KEY_LIMIT;
pub const VALUE_LIMIT: u32 = 16 << 20;
pub const TABLE_LIMIT: u32 = 8;
pub const ROW_LIMIT: u32 = (1 << 20) - 1;
pub const PAGE_ENTRIES: u32 = (PAGE / ENTRY) as u32;
pub const FIRST_ENTRIES: u32 = ((PAGE - HEADER) / ENTRY) as u32;

// The guest supplies an aligned page. Giving the BPF compiler the word
// alignment here avoids assembling each prefix and offset from eight loads.
// Native callers can still supply an unaligned slice of the on-disk bytes.
#[cfg(target_arch = "bpf")]
pub type IndexPage = [u64; PAGE / 8];
#[cfg(not(target_arch = "bpf"))]
pub type IndexPage = [u8];

#[inline(always)]
fn word(page: &IndexPage, n: usize) -> Option<u64> {
    #[cfg(target_arch = "bpf")]
    {
        Some(u64::from_be(*page.get(n)?))
    }
    #[cfg(not(target_arch = "bpf"))]
    Some(u64::from_be_bytes(
        page.get(n * 8..n * 8 + 8)?.try_into().ok()?,
    ))
}

// BPF has no libc for a variable-length memcpy.
#[cfg(target_arch = "bpf")]
#[inline(always)]
pub fn prefix(key: &[u8]) -> [u8; 8] {
    if let Some(p) = key.first_chunk::<8>() {
        *p
    } else {
        core::array::from_fn(|i| key.get(i).copied().unwrap_or_default())
    }
}

#[cfg(not(target_arch = "bpf"))]
pub fn prefix(key: &[u8]) -> [u8; 8] {
    let mut p = [0; 8];
    let n = key.len().min(8);
    p[..n].copy_from_slice(&key[..n]);
    p
}

pub fn pages(rows: u32) -> u32 {
    1 + rows.saturating_sub(FIRST_ENTRIES).div_ceil(PAGE_ENTRIES)
}

pub fn align(offset: u64) -> Option<u64> {
    offset.checked_next_multiple_of(PAGE as u64)
}

#[derive(Clone, Copy, Debug)]
pub struct Header {
    pub tables: u32,
    pub max_value: u32,
    pub size: u64,
}

impl Header {
    pub fn encode(self) -> [u8; HEADER] {
        let mut out = [0; HEADER];
        out[..8].copy_from_slice(MAGIC);
        out[8..12].copy_from_slice(&self.tables.to_be_bytes());
        out[12..16].copy_from_slice(&self.max_value.to_be_bytes());
        out[16..24].copy_from_slice(&(PAGE as u64).to_be_bytes());
        out[24..].copy_from_slice(&self.size.to_be_bytes());
        out
    }

    pub fn parse(bytes: &[u8], file_size: u64) -> Option<Self> {
        let b: &[u8; HEADER] = bytes.get(..HEADER)?.try_into().ok()?;
        let tables = u32::from_be_bytes(b[8..12].try_into().ok()?);
        let max_value = u32::from_be_bytes(b[12..16].try_into().ok()?);
        let header = Self {
            tables,
            max_value,
            size: file_size,
        };
        ((1..=TABLE_LIMIT).contains(&tables)
            && max_value <= VALUE_LIMIT
            && (2 * PAGE as u64..=i64::MAX as u64).contains(&file_size)
            && header.encode() == *b)
            .then_some(header)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Table {
    pub next: u64,
    pub rows: u32,
    pub data: u64,
    pub end: u64,
}

impl Table {
    pub fn encode(rows: u32, length: u64, next: u64) -> [u8; HEADER] {
        let mut out = [0; HEADER];
        out[..8].copy_from_slice(&next.to_be_bytes());
        out[8..12].copy_from_slice(&rows.to_be_bytes());
        out[16..24].copy_from_slice(&length.to_be_bytes());
        out
    }

    /// The contiguous, increasing chain also rules out cycles and aliases.
    pub fn parse(file: Header, table: u64, ordinal: u32, bytes: &IndexPage) -> Option<Self> {
        let next = word(bytes, 0)?;
        let counts = word(bytes, 1)?;
        let rows = (counts >> 32) as u32;
        let length = word(bytes, 2)?;
        if ordinal >= file.tables
            || rows > ROW_LIMIT
            || !table.is_multiple_of(PAGE as u64)
            || length < u64::from(rows) * (META + 1) as u64
            || length > u64::from(rows) * (KEY_READ as u64 + u64::from(file.max_value))
            // Both reserved fields must be zero.
            || counts as u32 != 0
            || word(bytes, 3)? != 0
        {
            return None;
        }
        let data = table.checked_add(u64::from(pages(rows)) * PAGE as u64)?;
        let end = data.checked_add(length)?;
        if ordinal + 1 == file.tables {
            if next != 0 || end != file.size {
                return None;
            }
        } else if next != align(end)? || next.checked_add(PAGE as u64)? > file.size {
            return None;
        }
        Some(Self {
            next,
            rows,
            data,
            end,
        })
    }

    pub fn page_rows(self, page: u32) -> Option<u32> {
        if page == 0 {
            return Some(self.rows.min(FIRST_ENTRIES));
        }
        if page >= pages(self.rows) {
            return None;
        }
        Some((self.rows - FIRST_ENTRIES - (page - 1) * PAGE_ENTRIES).min(PAGE_ENTRIES))
    }

    pub fn entry(self, page: u32, slot: u32, bytes: &IndexPage) -> Option<Entry> {
        if slot >= self.page_rows(page)? {
            return None;
        }
        let start = (if page == 0 { HEADER / 8 } else { 0 }) + slot as usize * (ENTRY / 8);
        let offset = self.data.checked_add(word(bytes, start + 1)?)?;
        let remaining = self.end.checked_sub(offset)?;
        if remaining <= META as u64 {
            return None;
        }
        Some(Entry {
            prefix: word(bytes, start)?.to_be_bytes(),
            offset,
            read_len: remaining.min(KEY_READ as u64) as u16,
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Entry {
    pub prefix: [u8; 8],
    pub offset: u64,
    /// A single bounded probe, clipped at the end of the record area.
    pub read_len: u16,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Record {
    pub offset: u64,
    pub len: u32,
}

impl Entry {
    #[cfg_attr(target_arch = "bpf", inline(always))]
    pub fn parse(
        self,
        buf: &[u8],
        table: Table,
        max_value: u32,
    ) -> Option<(&[u8], Option<Record>)> {
        let b = buf.get(..usize::from(self.read_len))?;
        self.decode(b, table, max_value)
    }

    pub(super) fn parse_record(
        self,
        bytes: &[u8],
        table: Table,
        max_value: u32,
    ) -> Option<(&[u8], Option<Record>)> {
        let (key, value) = self.decode(bytes, table, max_value)?;
        let size = META + key.len() + value.map_or(0, |r| r.len as usize);
        (size == bytes.len()).then_some((key, value))
    }

    #[cfg_attr(target_arch = "bpf", inline(always))]
    fn decode(self, b: &[u8], table: Table, max_value: u32) -> Option<(&[u8], Option<Record>)> {
        let meta = b.get(..META)?;
        let key_len = u16::from_be_bytes(meta[..2].try_into().ok()?) as usize;
        if !(1..=KEY_LIMIT).contains(&key_len) || b[3] != 0 {
            return None;
        }
        let key = b.get(META..META + key_len)?;
        let len = u32::from_be_bytes(b[4..8].try_into().ok()?);
        let offset = self.offset.checked_add((META + key_len) as u64)?;
        if prefix(key) != self.prefix
            || len > max_value
            || offset.checked_add(u64::from(len))? > table.end
        {
            return None;
        }
        let record = match b[2] {
            0 => Some(Record { offset, len }),
            1 if len == 0 => None,
            _ => return None,
        };
        Some((key, record))
    }
}
