//! One transition of the existing Rust search, compiled to BPF. No syscalls,
//! allocation or kernel pointers. The ring adapter owns both scratch buffers.
#![no_std]
#![deny(unsafe_op_in_unsafe_fn)]
#![cfg(target_arch = "bpf")]

use lsm_reader::{
    Action, Cursor, Header, IndexPage, KEY_LIMIT, KEY_READ, PAGE, Search, TABLE_LIMIT,
};

const BEGIN: u32 = 0;
const READ_PAGE: u32 = 1;
const READ_KEY: u32 = 2;
const HIT: u32 = 3;
const MISS: u32 = 4;
const DELETED: u32 = 5;
const CORRUPT: u32 = 6;

#[repr(C)]
pub struct Request {
    size: u64,
    offset: u64,
    tables: u32,
    max_value: u32,
    key_len: u32,
    len: u32,
    op: u32,
    first: u32,
    key: [u8; KEY_LIMIT],
    cursor: Cursor,
}
const _: () = {
    assert!(core::mem::size_of::<Request>() == 368);
    assert!(core::mem::offset_of!(Request, cursor) == 296);
};

#[inline(always)]
fn transition(r: &mut Request, page: &IndexPage, probe: &[u8; KEY_READ]) -> Option<Action> {
    let file = Header {
        size: r.size,
        tables: r.tables,
        max_value: r.max_value,
    };
    let key = r.key.get(..r.key_len as usize)?;
    if key.is_empty() || !(1..=TABLE_LIMIT).contains(&file.tables) {
        return None;
    }
    let (s, next) = if r.op == BEGIN {
        let s = Search::new(file);
        let action = s.action();
        (s, action)
    } else {
        let (action, bytes) = match r.op {
            READ_PAGE => (
                Action::ReadPage {
                    offset: r.offset,
                    first: r.first == 1,
                },
                &probe[..0],
            ),
            READ_KEY => (
                Action::ReadKey {
                    offset: r.offset,
                    len: r.len as u16,
                },
                probe.get(..r.len as usize)?,
            ),
            _ => return None,
        };
        let mut s = Search::restore_cursor(file, &r.cursor, action)?;
        let action = s.resume(key, page, bytes);
        (s, action)
    };
    if matches!(next, Action::ReadPage { .. } | Action::ReadKey { .. }) {
        s.save_cursor(&mut r.cursor);
    }
    Some(next)
}

#[unsafe(no_mangle)]
pub extern "C" fn rust_next(r: &mut Request, page: &IndexPage, probe: &[u8; KEY_READ]) -> u32 {
    let (op, offset, len) = match transition(r, page, probe).unwrap_or(Action::Corrupt) {
        Action::ReadPage { offset, first } => {
            r.first = first.into();
            (READ_PAGE, offset, PAGE as u32)
        }
        Action::ReadKey { offset, len } => (READ_KEY, offset, u32::from(len)),
        Action::Found(v) => (HIT, v.offset, v.len),
        Action::Miss => (MISS, 0, 0),
        Action::Tombstone => (DELETED, 0, 0),
        Action::Corrupt => (CORRUPT, 0, 0),
    };
    r.offset = offset;
    r.len = len;
    r.op = op;
    op
}
