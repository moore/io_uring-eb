//! Exhaustive host check for the two on-page search bounds. The 12-byte
//! keys start with eight zeroes, so every prefix test produces exactly
//! one observable ReadKey. Generate the data on demand from each offset.
use lsm_reader::*;

// Exercise the same bytes under the guest's aligned index-page ABI.
#[cfg(ukv_word_page)]
fn words(page: &[u8; PAGE]) -> IndexPage {
    core::array::from_fn(|i| u64::from_ne_bytes(page[i * 8..i * 8 + 8].try_into().unwrap()))
}

fn check_zero_padded_keys() {
    // Prefix padding makes all these keys collide. Only length distinguishes
    // a one-byte zero, an eight-byte zero and their longer extensions.
    for len in 1..=KEY_LIMIT {
        let mut page = [0; PAGE];
        let mut record = [0; KEY_READ];
        let bytes = META + len;
        let file = Header {
            tables: 1,
            max_value: 0,
            size: (2 * PAGE + bytes) as u64,
        };
        page[..HEADER].copy_from_slice(&Table::encode(1, bytes as u64, 0));
        #[cfg(ukv_word_page)]
        let page = words(&page);
        record[..2].copy_from_slice(&(len as u16).to_be_bytes());
        for n in 1..=KEY_LIMIT {
            let mut s = Search::new(file);
            let key = &[0; KEY_LIMIT][..n];
            let a = s.resume(key, &page, &[]);
            assert!(matches!(a, Action::ReadKey { .. }));
            let answer = s.resume(key, &page, &record[..bytes]);
            if n == len {
                assert_eq!(
                    answer,
                    Action::Found(Record {
                        offset: file.size,
                        len: 0
                    })
                );
            } else {
                assert_eq!(answer, Action::Miss);
            }
        }
    }
    println!("65536 zero-padded key pairs checked");
}

fn main() {
    check_zero_padded_keys();
    let mut checks = 0;
    for (before, capacity) in [(0, FIRST_ENTRIES), (FIRST_ENTRIES, PAGE_ENTRIES)] {
        let mut high = 0;
        let mut example = Vec::<u32>::new();
        for n in 1..=capacity {
            let rows = before + n;
            let data = u64::from(1 + pages(rows)) * PAGE as u64;
            let h = Header {
                tables: 1,
                max_value: 0,
                size: data + 20 * u64::from(rows),
            };
            let mut first = [0u8; PAGE];
            let mut second = [0u8; PAGE];
            first[..HEADER].copy_from_slice(&Table::encode(rows, 20 * u64::from(rows), 0));
            for i in 0..rows {
                let dest = if i < FIRST_ENTRIES {
                    &mut first[HEADER + ENTRY * i as usize..]
                } else {
                    &mut second[ENTRY * (i - FIRST_ENTRIES) as usize..]
                };
                dest[8..16].copy_from_slice(&(u64::from(i) * 20).to_be_bytes());
            }
            #[cfg(ukv_word_page)]
            let (first, second) = (words(&first), words(&second));
            for rank in 0..=2 * n {
                // Keys in this page have odd suffixes. Even suffixes search the gaps.
                let mut key = [0u8; 12];
                key[8..].copy_from_slice(&(before * 2 + rank).to_be_bytes());
                let mut s = Search::new(h);
                let mut page = &first;
                let mut seen = Vec::<u32>::new();
                loop {
                    match s.action() {
                        Action::ReadPage { first: one, .. } => {
                            page = if one { &first } else { &second };
                            s.resume(&key, page, &[]);
                        }
                        Action::ReadKey { offset, len } => {
                            let i = ((offset - data) / 20) as u32;
                            if i >= before {
                                assert!(!seen.contains(&(i - before)));
                                seen.push(i - before);
                            }
                            let mut record = [0u8; KEY_READ];
                            record[..2].copy_from_slice(&12u16.to_be_bytes());
                            record[16..20].copy_from_slice(&(i * 2 + 1).to_be_bytes());
                            s.resume(&key, page, &record[..usize::from(len)]);
                        }
                        Action::Found(v) => {
                            assert_eq!(rank % 2, 1);
                            assert_eq!(v.offset, data + u64::from(before + rank / 2) * 20 + 20);
                            break;
                        }
                        Action::Miss => {
                            assert_eq!(rank % 2, 0);
                            break;
                        }
                        other => panic!("unexpected {other:?}"),
                    }
                }
                assert!((1..=10).contains(&seen.len()));
                high = high.max(seen.len());
                if n == capacity && rank == 3 {
                    example = seen;
                }
                checks += 1;
            }
        }
        assert_eq!(high, 10);
        assert_eq!(example.len(), high);
        println!("{capacity} slots, max {high}, full page slot 1 path {example:?}");
    }
    println!("{checks} checked, all with equal eight-byte prefixes");
}
