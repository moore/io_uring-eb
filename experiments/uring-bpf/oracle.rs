//! Produce the reference trace on the host with the normal, unmodified API.
//! The guest never calls this binary or gets to supply a read from the trace.
use lsm_reader::{Action, HEADER, Header, KEY_LIMIT, KEY_READ, PAGE, Search};
use std::fmt::Write;
use std::fs::File;
use std::io::{self, BufRead};
use std::os::unix::fs::FileExt;

fn decode(s: &str) -> Vec<u8> {
    assert!(s.is_ascii() && s.len().is_multiple_of(2));
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn main() -> io::Result<()> {
    for line in io::stdin().lock().lines() {
        let line = line?;
        let fields: Vec<_> = line.split_whitespace().collect();
        let &[db, hex, expected] = fields.as_slice() else {
            panic!("bad case: {line}")
        };
        let key = decode(hex);
        assert!((1..=KEY_LIMIT).contains(&key.len()));
        let file = File::open(db)?;
        let mut header = [0; HEADER];
        file.read_exact_at(&mut header, 0)?;
        let h = Header::parse(&header, file.metadata()?.len()).expect("file header");
        let mut search = Search::new(h);
        let mut page = [0; PAGE];
        let mut probe = [0; KEY_READ];
        let mut events = String::new();
        let mut count = 0;
        let (op, offset, size) = loop {
            let mut used = 0;
            match search.action() {
                Action::ReadPage { offset, .. } => {
                    file.read_exact_at(&mut page, offset)?;
                    write!(&mut events, " {offset} {PAGE} 1").unwrap();
                }
                Action::ReadKey { offset, len } => {
                    used = usize::from(len);
                    file.read_exact_at(&mut probe[..used], offset)?;
                    write!(&mut events, " {offset} {len} 2").unwrap();
                }
                Action::Found(v) => {
                    let mut bytes = vec![0; v.len as usize];
                    file.read_exact_at(&mut bytes, v.offset)?;
                    assert_eq!(
                        bytes,
                        decode(expected.strip_prefix('+').expect("unexpected hit")),
                        "{line}"
                    );
                    break (3, v.offset, v.len);
                }
                Action::Miss => {
                    assert_eq!(expected, "miss", "{line}");
                    break (4, 0, 0);
                }
                Action::Tombstone => {
                    assert_eq!(expected, "delete", "{line}");
                    break (5, 0, 0);
                }
                Action::Corrupt => {
                    assert_eq!(expected, "corrupt", "{line}");
                    break (6, 0, 0);
                }
            }
            count += 1;
            assert!(count <= 1280);
            search.resume(&key, &page, &probe[..used]);
        };
        println!(
            "{db} {hex} {} {} {} {op} {offset} {size} {count} {expected}{events}",
            h.size, h.tables, h.max_value
        );
    }
    Ok(())
}
