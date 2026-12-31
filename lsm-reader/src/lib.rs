#![no_std]
#![forbid(unsafe_code)]
//! Pure, resumable lookup for a bounded chain of sorted runs. The caller owns
//! both scratch buffers and all I/O. A single lookup has one dependent read
//! at a time and never needs to bring an excluded page back into memory.

mod format;
use core::cmp::Ordering;
pub use format::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Action {
    ReadPage { offset: u64, first: bool },
    ReadKey { offset: u64, len: u16 },
    Found(Record),
    Miss,
    Tombstone,
    Corrupt,
}

#[derive(Clone, Copy, Debug)]
enum Probe {
    First,
    Last,
    Interior,
}

/// Page ranges and the interior binary search both use half-open bounds.
/// The first page doubles as the table header. For the largest table
/// there are at most 4096 other pages, hence at most 13 more probes.
#[derive(Debug)]
pub struct Search {
    file: Header,
    ordinal: u32,
    base: u64,
    table: Option<Table>,
    page: u32,
    page_lo: u32,
    page_hi: u32,
    probe: Probe,
    slot: u32,
    lo: u32,
    hi: u32,
    action: Action,
}

impl Search {
    pub fn new(file: Header) -> Self {
        Self {
            file,
            ordinal: 0,
            base: PAGE as u64,
            table: None,
            page: 0,
            page_lo: 0,
            page_hi: 0,
            probe: Probe::First,
            slot: 0,
            lo: 0,
            hi: 0,
            action: Action::ReadPage {
                offset: PAGE as u64,
                first: true,
            },
        }
    }

    pub fn action(&self) -> Action {
        self.action
    }

    /// The current table, including during a suspended candidate read.
    #[cfg(not(target_arch = "bpf"))]
    pub fn ordinal(&self) -> usize {
        self.ordinal as usize
    }

    /// Row within this table and extent of its packed record, including the header.
    /// Validation supplies the end of each index page's last record so that
    /// even a page-edge probe never has to fetch a second index page.
    #[cfg(not(target_arch = "bpf"))]
    pub fn candidate_record(&self, page: &IndexPage, ends: &[u64]) -> Option<(usize, Record)> {
        let Action::ReadKey { offset, .. } = self.action else {
            return None;
        };
        let t = self.table?;
        if page.len() != PAGE || self.slot >= t.page_rows(self.page)? {
            return None;
        }
        let first = match self.page {
            0 => 0,
            n => FIRST_ENTRIES + (n - 1) * PAGE_ENTRIES,
        };
        let end = if self.slot + 1 < t.page_rows(self.page)? {
            t.entry(self.page, self.slot + 1, page)?.offset
        } else {
            *ends.get(self.page as usize)?
        };
        let len = u32::try_from(end.checked_sub(offset)?).ok()?;
        (offset >= t.data
            && end <= t.end
            && len > META as u32
            && len <= (KEY_READ as u32).checked_add(self.file.max_value)?)
        .then_some(((first + self.slot) as usize, Record { offset, len }))
    }

    /// Supply the validated header and the only candidate page in the
    /// current table. None skips a table whose key range excludes this
    /// lookup. Restrict both page bounds, including after a prefix tie.
    #[cfg(not(target_arch = "bpf"))]
    pub fn select_page(&mut self, table: Table, candidate: Option<u32>) -> Action {
        self.action = self.route(table, candidate).unwrap_or(Action::Corrupt);
        self.action
    }

    #[cfg(not(target_arch = "bpf"))]
    fn route(&mut self, table: Table, candidate: Option<u32>) -> Option<Action> {
        if !matches!(self.action, Action::ReadPage { first: true, .. })
            || self
                .base
                .checked_add(u64::from(pages(table.rows)) * PAGE as u64)?
                != table.data
            || table.end > self.file.size
        {
            return None;
        }
        let Some(page) = candidate else {
            return self.next_table(table);
        };
        if table.page_rows(page)? == 0 {
            return None;
        }
        self.table = Some(table);
        self.page_lo = page;
        self.page_hi = page + 1;
        self.next_page(table)
    }

    /// Resume exactly the requested read. Retain the page while reading key
    /// bytes. The same immutable query must be passed on every resumption.
    pub fn resume(&mut self, key: &[u8], page: &IndexPage, record: &[u8]) -> Action {
        self.action = self
            .advance::<false>(key, page, record)
            .unwrap_or(Action::Corrupt);
        self.action
    }

    /// Supply exactly one packed candidate instead of a bounded key read.
    /// Even a prefix collision must agree with the next record's offset.
    #[cfg(not(target_arch = "bpf"))]
    pub fn resume_record(&mut self, key: &[u8], page: &IndexPage, record: &[u8]) -> Action {
        self.action = self
            .advance::<true>(key, page, record)
            .unwrap_or(Action::Corrupt);
        self.action
    }

    fn advance<const WHOLE: bool>(
        &mut self,
        key: &[u8],
        page: &IndexPage,
        record: &[u8],
    ) -> Option<Action> {
        if !(1..=KEY_LIMIT).contains(&key.len()) || core::mem::size_of_val(page) != PAGE {
            return None;
        }
        let from_record = match self.action {
            Action::ReadPage { first, .. } if !WHOLE => {
                if first {
                    let t = Table::parse(self.file, self.base, self.ordinal, page)?;
                    self.table = Some(t);
                    self.page_lo = 0;
                    self.page_hi = pages(t.rows);
                    if t.rows == 0 {
                        return self.next_table(t);
                    }
                }
                self.probe = Probe::First;
                self.slot = 0;
                false
            }
            Action::ReadKey { len, .. } if WHOLE || record.len() == usize::from(len) => true,
            _ => return None,
        };
        let t = self.table?;
        let n = t.page_rows(self.page)?;
        let target = prefix(key);
        // A read may have supplied a candidate for the first probe only.
        // Any subsequent probes here use prefixes from the retained page.
        macro_rules! probe {
            ($from_record:expr) => {
                'pass: {
                    let entry = t.entry(self.page, self.slot, page)?;
                    let cmp = if $from_record {
                        let (stored, value) = if WHOLE {
                            entry.parse_record(record, t, self.file.max_value)?
                        } else {
                            entry.parse(record, t, self.file.max_value)?
                        };
                        #[cfg(target_arch = "bpf")]
                        let order = if key.len() <= 8 || stored.len() <= 8 {
                            // parse validated prefix(stored). Zero padding preserves
                            // order, with length breaking ties for short keys.
                            u64::from_be_bytes(target)
                                .cmp(&u64::from_be_bytes(entry.prefix))
                                .then(key.len().cmp(&stored.len()))
                        } else {
                            compare_keys(key, stored)
                        };
                        #[cfg(not(target_arch = "bpf"))]
                        let order = key.cmp(stored);
                        if order == Ordering::Equal {
                            return Some(value.map_or(Action::Tombstone, Action::Found));
                        }
                        order
                    } else {
                        let order =
                            u64::from_be_bytes(target).cmp(&u64::from_be_bytes(entry.prefix));
                        if order == Ordering::Equal {
                            return Some(Action::ReadKey {
                                offset: entry.offset,
                                len: entry.read_len,
                            });
                        }
                        order
                    };
                    match self.probe {
                        Probe::First if cmp == Ordering::Less => {
                            self.page_hi = self.page;
                            return self.next_page(t);
                        }
                        Probe::First if n > 1 => {
                            self.probe = Probe::Last;
                            self.slot = n - 1;
                            break 'pass;
                        }
                        Probe::First | Probe::Last if cmp == Ordering::Greater => {
                            self.page_lo = self.page + 1;
                            return self.next_page(t);
                        }
                        Probe::Last => {
                            self.probe = Probe::Interior;
                            self.lo = 1;
                            self.hi = n - 1;
                        }
                        Probe::Interior => {
                            if cmp == Ordering::Less {
                                self.hi = self.slot;
                            } else {
                                self.lo = self.slot + 1;
                            }
                        }
                        Probe::First => return None,
                    }
                    if self.lo >= self.hi {
                        return self.next_table(t);
                    }
                    self.slot = (self.lo + self.hi) / 2;
                }
            };
        }
        // Two edges leave at most 254 entries, covered by eight bisections.
        // Keep the bound in sync with the on-disk format.
        const _: () = assert!(PAGE_ENTRIES <= 256 && FIRST_ENTRIES <= PAGE_ENTRIES);
        #[cfg(target_arch = "bpf")]
        {
            // The verifier can analyze these straight-line probes within its
            // budget. Only an actual read needs to suspend the search.
            probe!(from_record);
            probe!(false);
            probe!(false);
            probe!(false);
            probe!(false);
            probe!(false);
            probe!(false);
            probe!(false);
            probe!(false);
            probe!(false);
        }
        #[cfg(not(target_arch = "bpf"))]
        {
            let mut candidate = from_record;
            for _ in 0..10 {
                probe!(core::mem::take(&mut candidate));
            }
        }
        None
    }

    fn next_page(&mut self, t: Table) -> Option<Action> {
        if self.page_lo >= self.page_hi {
            return self.next_table(t);
        }
        self.page = (self.page_lo + self.page_hi) / 2;
        let offset = self.base.checked_add(u64::from(self.page) * PAGE as u64)?;
        Some(Action::ReadPage {
            offset,
            first: false,
        })
    }

    fn next_table(&mut self, t: Table) -> Option<Action> {
        if t.next == 0 {
            return Some(Action::Miss);
        }
        self.ordinal += 1;
        if self.ordinal >= TABLE_LIMIT {
            return None;
        }
        self.base = t.next;
        self.page = 0;
        Some(Action::ReadPage {
            offset: t.next,
            first: true,
        })
    }
}

// BPF's freestanding target has no memcmp for variable-length slices.
#[cfg(target_arch = "bpf")]
fn compare_keys(a: &[u8], b: &[u8]) -> Ordering {
    for i in 0..KEY_LIMIT {
        let (Some(x), Some(y)) = (a.get(i), b.get(i)) else {
            break;
        };
        if x != y {
            return x.cmp(y);
        }
    }
    a.len().cmp(&b.len())
}

#[cfg(test)]
mod tests;

// Only the guest fixture persists searches across BPF callback boundaries.
#[cfg(any(test, target_arch = "bpf"))]
mod checkpoint;
#[cfg(target_arch = "bpf")]
pub use checkpoint::Cursor;
