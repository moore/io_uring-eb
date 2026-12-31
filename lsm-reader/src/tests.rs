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

#[test]
fn whole_candidates_use_the_adjacent_offset_or_the_page_end() {
    // 254 entries on the header page, 256 on the next, one on the last.
    // Each record has an eight-byte key and one byte of value.
    let rows = FIRST_ENTRIES + PAGE_ENTRIES + 1;
    let data = 4 * PAGE as u64;
    let table = Table {
        next: 0,
        rows,
        data,
        end: data + 17 * u64::from(rows),
    };
    let file = Header {
        tables: 1,
        max_value: 1,
        size: table.end,
    };
    let ends = [data + 17 * 254, data + 17 * 510, table.end];
    for (page_no, first) in [0, 254, 510].into_iter().enumerate() {
        let mut page = [0; PAGE];
        let start = if page_no == 0 { HEADER } else { 0 };
        let n = table.page_rows(page_no as u32).unwrap() as usize;
        for i in 0..n {
            let row = (first + i) as u64;
            let pos = start + i * ENTRY;
            page[pos..pos + 8].copy_from_slice(&row.to_be_bytes());
            page[pos + 8..pos + 16].copy_from_slice(&(row * 17).to_be_bytes());
        }
        for row in first..first + n {
            let key = (row as u64).to_be_bytes();
            let mut search = Search::new(file);
            search.select_page(table, Some(page_no as u32));
            assert!(matches!(
                search.resume(&key, &page, &[]),
                Action::ReadKey { .. }
            ));
            let offset = data + row as u64 * 17;
            assert_eq!(
                search.candidate_record(&page, &ends),
                Some((row, Record { offset, len: 17 }))
            );
            if row == first + n - 1 {
                assert!(search.candidate_record(&page, &[]).is_none());
            }
            let mut packed = [0u8; 17];
            packed[1] = 8;
            packed[7] = 1;
            packed[8..16].copy_from_slice(&key);
            assert_eq!(
                search.resume_record(&key, &page, &packed),
                Action::Found(Record {
                    offset: offset + 16,
                    len: 1
                })
            );
        }
    }
}

#[test]
fn an_inconsistent_mapped_extent_is_corruption_even_on_a_prefix_tie() {
    let mut page = [0; PAGE];
    page[..HEADER].copy_from_slice(&Table::encode(1, 10, 0));
    let file = Header {
        tables: 1,
        max_value: 1,
        size: 2 * PAGE as u64 + 10,
    };
    for n in [0, 7, 8, 9, 11] {
        let mut s = Search::new(file);
        let key = [0, 0]; // Same padded prefix as the stored one-byte key.
        assert!(matches!(s.resume(&key, &page, &[]), Action::ReadKey { .. }));
        let packed = [0, 1, 0, 0, 0, 0, 0, 1, 0, 42, 99];
        assert!(s.candidate_record(&page, &[file.size + 1]).is_none());
        assert_eq!(s.resume_record(&key, &page, &packed[..n]), Action::Corrupt);
    }
}
