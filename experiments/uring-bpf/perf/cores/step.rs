// Appended to the native build of search.rs. Expose the ordinary resume API to
// the server, but cross exactly the same one-comparison ABI as the eBPF object.
use lsm_reader::{Action as NativeAction, Header as NativeHeader, Record as NativeRecord};

pub(crate) struct Step(Request);

impl Step {
    pub(crate) fn new(h: NativeHeader) -> Self {
        let f = Header {
            tables: h.tables,
            max_value: h.max_value,
            size: h.size,
        };
        Self(Request {
            size: h.size,
            offset: PAGE as u64,
            tables: h.tables,
            max_value: h.max_value,
            key_len: 0,
            len: PAGE as u32,
            op: READ_PAGE,
            first: 1,
            key: [0; KEY_LIMIT],
            cursor: Search::new(f).cursor(),
        })
    }

    pub(crate) fn action(&self) -> NativeAction {
        let r = &self.0;
        match r.op {
            READ_PAGE => NativeAction::ReadPage {
                offset: r.offset,
                first: r.first != 0,
            },
            READ_KEY => NativeAction::ReadKey {
                offset: r.offset,
                len: r.len as u16,
            },
            HIT => NativeAction::Found(NativeRecord {
                offset: r.offset,
                len: r.len,
            }),
            MISS => NativeAction::Miss,
            DELETED => NativeAction::Tombstone,
            _ => NativeAction::Corrupt,
        }
    }

    pub(crate) fn resume(&mut self, key: &[u8], page: &[u8], record: &[u8]) -> NativeAction {
        let r = &mut self.0;
        if r.key_len == 0 {
            r.key_len = key.len() as u32;
            r.key[..key.len()].copy_from_slice(key);
        }
        let p = page.try_into().unwrap();
        // All generated values are 4 KiB, so a candidate always has a full probe.
        let k = if record.is_empty() {
            &[0u8; KEY_READ]
        } else {
            record.try_into().unwrap()
        };
        for _ in 0..10 {
            if rust_next(r, p, k) != COMPARE {
                return self.action();
            }
        }
        NativeAction::Corrupt
    }
}
