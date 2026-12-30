//! Integer-only continuation for the io_uring BPF fixture. The Rust enum,
//! buffers and pointers never cross a callback boundary. Each slot has a
//! single owner until io_uring_enter returns.
use super::*;

#[derive(Clone, Copy, Debug, Default)]
#[repr(C)]
pub struct Cursor {
    base: u64,
    next: u64,
    data: u64,
    end: u64,
    ordinal: u32,
    rows: u32,
    page: u32,
    page_lo: u32,
    page_hi: u32,
    probe: u32,
    slot: u32,
    lo: u32,
    hi: u32,
}

impl Search {
    /// Save only live fields. A first page supplies a new table header.
    /// Every page read restarts at its first slot, so only ReadKey needs
    /// a position within the retained page.
    pub fn save_cursor(&self, c: &mut Cursor) {
        c.base = self.base;
        c.ordinal = self.ordinal;
        c.page = self.page;
        if let Action::ReadPage { first: true, .. } = self.action {
            return;
        }
        c.page_lo = self.page_lo;
        c.page_hi = self.page_hi;
        if let Some(t) = self.table {
            c.next = t.next;
            c.rows = t.rows;
            c.data = t.data;
            c.end = t.end;
        }
        if let Action::ReadKey { .. } = self.action {
            c.probe = match self.probe {
                Probe::First => 0,
                Probe::Last => 1,
                Probe::Interior => 2,
            };
            c.slot = self.slot;
            c.lo = self.lo;
            c.hi = self.hi;
        }
    }

    pub fn restore_cursor(file: Header, c: &Cursor, action: Action) -> Option<Self> {
        if c.ordinal >= file.tables
            || c.base < PAGE as u64
            || c.base.checked_add(PAGE as u64)? > file.size
            || !c.base.is_multiple_of(PAGE as u64)
        {
            return None;
        }
        let mut s = Self::new(file);
        s.base = c.base;
        s.ordinal = c.ordinal;
        s.action = action;
        match action {
            Action::ReadPage { offset, first } => {
                if first {
                    return (c.page == 0 && c.base == offset).then_some(s);
                }
                if c.page == 0 || c.base.checked_add(u64::from(c.page) * PAGE as u64)? != offset {
                    return None;
                }
            }
            Action::ReadKey { offset, len }
                if offset >= c.data
                    && (META + 1..=KEY_READ).contains(&usize::from(len))
                    && offset.checked_add(u64::from(len))? <= c.end => {}
            _ => return None,
        }
        if c.rows > ROW_LIMIT
            || c.end > file.size
            || c.data > c.end
            || c.page >= pages(c.rows)
            || c.page_lo > c.page_hi
            || c.page_hi > pages(c.rows)
        {
            return None;
        }
        s.table = Some(Table {
            next: c.next,
            rows: c.rows,
            data: c.data,
            end: c.end,
        });
        s.page = c.page;
        s.page_lo = c.page_lo;
        s.page_hi = c.page_hi;
        if matches!(action, Action::ReadPage { .. }) {
            return Some(s);
        }
        if c.slot >= PAGE_ENTRIES || c.lo > PAGE_ENTRIES || c.hi > PAGE_ENTRIES {
            return None;
        }
        s.probe = match c.probe {
            0 => Probe::First,
            1 => Probe::Last,
            2 => Probe::Interior,
            _ => return None,
        };
        s.slot = c.slot;
        s.lo = c.lo;
        s.hi = c.hi;
        Some(s)
    }
}

#[cfg(test)]
#[test]
fn invalid_cursors_do_not_resume() {
    let file = Header {
        size: PAGE as u64 * 2 + 9,
        tables: 1,
        max_value: 0,
    };
    let mut search = Search::new(file);
    let mut page = [0; PAGE];
    page[..HEADER].copy_from_slice(&Table::encode(1, 9, 0));
    let action = search.resume(&[0], &page, &[]);
    assert!(matches!(action, Action::ReadKey { .. }));
    let mut c = Cursor::default();
    search.save_cursor(&mut c);
    assert!(Search::restore_cursor(file, &c, action).is_some());
    for bad in [
        Cursor { probe: 3, ..c },
        Cursor {
            base: u64::MAX,
            ..c
        },
        Cursor { ordinal: 1, ..c },
        Cursor {
            end: file.size - 1,
            ..c
        },
        Cursor {
            rows: ROW_LIMIT + 1,
            ..c
        },
        Cursor {
            slot: PAGE_ENTRIES,
            ..c
        },
        Cursor { page_hi: 2, ..c },
    ] {
        assert!(Search::restore_cursor(file, &bad, action).is_none());
    }
    assert!(Search::restore_cursor(file, &c, Action::Miss).is_none());
}

#[cfg(test)]
#[test]
fn page_resume_ignores_stale_probe_fields() {
    let file = Header {
        size: PAGE as u64 * 4,
        tables: 1,
        max_value: 0,
    };
    let search = Search::new(file);
    let mut page = [0; PAGE];
    page[..HEADER].copy_from_slice(&Table::encode(255, PAGE as u64, 0));
    let mut c = Cursor {
        probe: 3,
        slot: u32::MAX,
        lo: u32::MAX,
        hi: u32::MAX,
        ..Cursor::default()
    };
    search.save_cursor(&mut c);
    let mut resumed = Search::restore_cursor(file, &c, search.action()).unwrap();
    let action = resumed.resume(&[1], &page, &[]);
    assert!(matches!(action, Action::ReadPage { first: false, .. }));
    resumed.save_cursor(&mut c);
    let mut second = Search::restore_cursor(file, &c, action).unwrap();
    assert_eq!(second.resume(&[1], &[0; PAGE], &[]), Action::Miss);
}
