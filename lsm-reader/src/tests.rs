use super::*;

// Virtual maximum-size file. All keys share one prefix, forcing every
// comparison to request a full key. Only the oldest run has keys 4*i+1.
fn traverse(target: u32) -> Action {
    const ROW_BYTES: u64 = 20;
    let index_len = u64::from(pages(ROW_LIMIT)) * PAGE as u64;
    let data_len = u64::from(ROW_LIMIT) * ROW_BYTES;
    let stride = align(index_len + data_len).unwrap();
    let file = Header {
        tables: TABLE_LIMIT,
        max_value: 0,
        size: PAGE as u64 + stride * u64::from(TABLE_LIMIT - 1) + index_len + data_len,
    };
    let mut search = Search::new(file);
    let mut page = [0; PAGE];
    let mut record = [0; KEY_READ];
    let mut key = [0; 12];
    key[8..].copy_from_slice(&target.to_be_bytes());
    let mut saved = checkpoint::Cursor::default();
    let mut visits = [0u64; 14];
    let (mut n, mut comparisons, mut ordinal) = (0, 0, 0);
    loop {
        let mut length = 0;
        match search.action() {
            Action::ReadPage { offset, first } => {
                let base = PAGE as u64 + u64::from(ordinal) * stride;
                if first {
                    assert_eq!(offset, base);
                    ordinal += 1;
                    n = 0;
                    comparisons = 0;
                }
                assert!(!visits[..n].contains(&offset));
                visits[n] = offset;
                n += 1;
                let page_id = ((offset - PAGE as u64) % stride) / PAGE as u64;
                assert_eq!(first, page_id == 0);
                assert_eq!(offset % PAGE as u64, 0);
                assert!(page_id < u64::from(pages(ROW_LIMIT)));
                page.fill(0);
                let (start, row) = if first {
                    let next = if ordinal < TABLE_LIMIT {
                        base + stride
                    } else {
                        0
                    };
                    page[..HEADER].copy_from_slice(&Table::encode(ROW_LIMIT, data_len, next));
                    (HEADER, 0)
                } else {
                    (0, FIRST_ENTRIES + (page_id as u32 - 1) * PAGE_ENTRIES)
                };
                let (entries, _) = page[start..].as_chunks_mut::<ENTRY>();
                for (i, entry) in entries.iter_mut().enumerate() {
                    let relative = u64::from(row + i as u32) * ROW_BYTES;
                    entry[8..].copy_from_slice(&relative.to_be_bytes());
                }
            }
            Action::ReadKey { offset, len } => {
                comparisons += 1;
                assert!(comparisons <= 36);
                let start = PAGE as u64 + u64::from(ordinal - 1) * stride + index_len;
                let relative = offset - start;
                assert!(relative < data_len && relative.is_multiple_of(ROW_BYTES));
                let i = (relative / ROW_BYTES) as u32;
                let suffix = i * 4 + u32::from(ordinal == TABLE_LIMIT);
                record[..2].copy_from_slice(&12u16.to_be_bytes());
                record[16..20].copy_from_slice(&suffix.to_be_bytes());
                length = usize::from(len);
                assert_eq!(u64::from(len), (data_len - relative).min(KEY_READ as u64));
            }
            result => {
                assert_eq!(ordinal, TABLE_LIMIT);
                return result;
            }
        }
        search.save_cursor(&mut saved);
        let mut resumed = Search::restore_cursor(file, &saved, search.action()).unwrap();
        let expected = search.resume(&key, &page, &record[..length]);
        assert_eq!(resumed.resume(&key, &page, &record[..length]), expected);
    }
}

#[test]
fn bounded_search_even_when_every_prefix_collides_in_every_table() {
    assert_eq!(pages(ROW_LIMIT), 4097);
    for row in [
        0,
        1,
        127,
        253,
        254,
        255,
        380,
        509,
        510,
        90322,
        ROW_LIMIT - 2,
        ROW_LIMIT - 1,
    ] {
        assert!(matches!(
            traverse(row * 4 + 1),
            Action::Found(Record { len: 0, .. })
        ));
        assert_eq!(traverse(row * 4 + 2), Action::Miss);
    }
    assert_eq!(traverse(u32::MAX), Action::Miss);
}

#[test]
fn malformed_completions_never_look_like_absences() {
    let header = Header {
        tables: 1,
        max_value: 0,
        size: 2 * PAGE as u64 + 9,
    };
    let mut page = [0; PAGE];
    page[..HEADER].copy_from_slice(&Table::encode(1, 9, 0));
    for key in [&[][..], &[0; KEY_LIMIT + 1]] {
        assert_eq!(Search::new(header).resume(key, &page, &[]), Action::Corrupt);
    }
    assert_eq!(
        Search::new(header).resume(&[0], &page[..PAGE - 1], &[]),
        Action::Corrupt
    );
    for len in [0, 8, 10] {
        let mut s = Search::new(header);
        assert_eq!(
            s.resume(&[0], &page, &[]),
            Action::ReadKey {
                offset: 8192,
                len: 9
            }
        );
        assert_eq!(
            s.resume(&[0], &page, &[0, 1, 0, 0, 0, 0, 0, 0, 0, 0][..len]),
            Action::Corrupt
        );
    }
    page[HEADER + 8..HEADER + 16].copy_from_slice(&u64::MAX.to_be_bytes());
    assert_eq!(
        Search::new(header).resume(&[0], &page, &[]),
        Action::Corrupt
    );
}
