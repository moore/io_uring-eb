//! Immutable mappings are shared. Each advisory index has a private view
//! so its worker can discard pages without disturbing other workers.
//! The operator must keep the published snapshot immutable until shutdown.
use super::{
    Reads, Token,
    cache::{Access, Cache, History},
};
use std::{fs::File, io, num::NonZeroUsize, os::fd::AsRawFd, path::Path, ptr::NonNull, sync::Arc};

use super::fences::Fences;
use anyhow::{Context, Result, bail, ensure};
use lsm_reader::{Header, PAGE, Record, Search};

use crate::server::{TablePolicy, tuning::share};

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub(in crate::server) enum IndexMode {
    /// Read every page through io_uring.
    Buffered,
    /// Lock the first page of each table. Read the rest through io_uring.
    First,
    /// Lock every index page. This never locks the records.
    Locked,
    /// Try unlocked pages after a second access. A stale hint can block.
    Advisory,
    /// Like advisory but skip MADV_DONTNEED on replacement.
    #[cfg(feature = "tuning-lab")]
    Forget,
}

impl IndexMode {
    pub fn selective(self) -> bool {
        match self {
            Self::Advisory => true,
            #[cfg(feature = "tuning-lab")]
            Self::Forget => true,
            _ => false,
        }
    }
}

pub(super) struct Pages {
    pub policy: TablePolicy,
    mode: IndexMode,
    // Only warm tables need additional, per-run index views. Mlock
    // serves both the index and records through the same locked VMA.
    regions: Vec<Arc<Region>>,
    index_bytes: usize,
    pub records: Arc<Records>,
    pub cache: Option<Cache>,
    pub fences: Arc<[Fences]>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) struct Page {
    pub table: usize,
    pub offset: u64,
    pub id: usize,
}

pub(in crate::server) struct Advice {
    // Retain a separate owner in the ring, even on a fatal teardown.
    _region: Arc<Region>,
    pub(super) target: Page,
    pub(super) discard: Option<Page>,
}

pub(super) struct Records {
    region: Region,
    tables: Vec<RecordTable>,
}

struct RecordTable {
    ends: Vec<u64>,
    // Warm history only. Mlock never consults a bitmap.
    seen: Option<History>,
}

pub(super) enum RecordAccess<'a> {
    Mapped(&'a [u8]),
    Read { row: usize, record: Record },
}

impl Records {
    pub(super) fn access(&self, state: &Search, page: &[u8]) -> Result<RecordAccess<'_>> {
        let table = self
            .tables
            .get(state.ordinal())
            .context("missing record table")?;
        let (row, record) = state
            .candidate_record(page, &table.ends)
            .context("invalid candidate extent")?;
        if table.seen.as_ref().is_some_and(|bits| !bits.has(row)) {
            return Ok(RecordAccess::Read { row, record });
        }
        Ok(RecordAccess::Mapped(self.region.bytes(record)?))
    }

    // Mark only after a complete, validated read. This is history, not
    // a pin. Concurrent first probes may each have issued their own read.
    pub(super) fn remember(&self, table: usize, row: usize) {
        self.tables[table]
            .seen
            .as_ref()
            .expect("buffered read on a locked table")
            .set(row);
    }

    pub(super) fn value(&self, record: Record) -> Result<&[u8]> {
        self.region.bytes(record)
    }
}

struct Region {
    base: NonNull<u8>,
    offset: u64,
    len: usize,
    first_id: usize,
}

// SAFETY: read-only mappings move with their owner. No page
// reference can outlive a borrow of that owner.
unsafe impl Send for Region {}
// SAFETY: shared regions are immutable and never discarded. Each advisory
// region belongs to one worker, whose Cache excludes borrowers on discard.
// An Arc in the ring keeps that region alive until completion.
unsafe impl Sync for Region {}

impl Drop for Region {
    fn drop(&mut self) {
        // SAFETY: exactly the original mapping. Unmapping releases its lock.
        let rc = unsafe { libc::munmap(self.base.as_ptr().cast(), self.len) };
        debug_assert_eq!(rc, 0);
    }
}

impl Region {
    /// # Safety
    /// The complete file must remain immutable while this region exists.
    unsafe fn map(file: &File, offset: u64, len: usize, first_id: usize) -> Result<Self> {
        ensure!(
            len >= PAGE && len <= isize::MAX as usize && offset.is_multiple_of(PAGE as u64),
            "invalid mapping extent"
        );
        // SAFETY: aligned start and checked extent in the validated snapshot.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_PRIVATE,
                file.as_raw_fd(),
                offset.try_into()?,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error()).context("map snapshot");
        }
        let Some(base) = NonNull::new(ptr.cast::<u8>()) else {
            // SAFETY: mmap succeeded but a Rust reference cannot start at zero.
            unsafe { libc::munmap(ptr, len) };
            bail!("null snapshot mapping");
        };
        Ok(Self {
            base,
            offset,
            len,
            first_id,
        })
    }

    fn range(&self, record: Record) -> Result<std::ops::Range<usize>> {
        let start = usize::try_from(
            record
                .offset
                .checked_sub(self.offset)
                .context("before mapping")?,
        )?;
        let end = start
            .checked_add(record.len as usize)
            .context("record overflow")?;
        ensure!(start < end && end <= self.len, "record outside mapping");
        Ok(start..end)
    }

    fn bytes(&self, record: Record) -> Result<&[u8]> {
        let range = self.range(record)?;
        // SAFETY: the mapping outlives this borrow, is read-only and checked
        // to the byte, including when EOF ends inside the last mapped page.
        Ok(unsafe { std::slice::from_raw_parts(self.base.as_ptr().add(range.start), range.len()) })
    }

    fn lock(&self, what: &str) -> Result<()> {
        // SAFETY: we own the full live range. Do not silently benchmark
        // unlocked fallback reads under a locked label.
        if unsafe { libc::mlock(self.base.as_ptr().cast(), self.len) } != 0 {
            return Err(io::Error::last_os_error()).with_context(|| {
                format!(
                    "mlock {} {what} bytes at {} (check RLIMIT_MEMLOCK)",
                    self.len, self.offset
                )
            });
        }
        Ok(())
    }

    fn relative(&self, offset: u64) -> Result<usize> {
        let rel = usize::try_from(
            offset
                .checked_sub(self.offset)
                .context("page before table")?,
        )?;
        ensure!(
            rel.is_multiple_of(PAGE) && rel <= self.len - PAGE,
            "invalid mapped index offset"
        );
        Ok(rel)
    }
}

impl Pages {
    pub(super) fn open(
        path: &Path,
        policy: TablePolicy,
        mode: IndexMode,
        budget: Option<NonZeroUsize>,
        fences: bool,
    ) -> Result<(File, Header, Self)> {
        let lock_all = policy == TablePolicy::Mlock;
        ensure!(
            policy == TablePolicy::Warm || lock_all,
            "cold tables require eBPF"
        );
        let mode = if lock_all { IndexMode::Locked } else { mode };
        ensure!(
            mode.selective() == budget.is_some(),
            "set --index-pages only for a selective unlocked index, and always supply it there"
        );
        // SAFETY: reads a system configuration constant.
        ensure!(
            unsafe { libc::sysconf(libc::_SC_PAGESIZE) } == PAGE as libc::c_long,
            "snapshot mappings require 4096-byte system pages"
        );
        let mut tables = Vec::new();
        let mut record_tables = Vec::new();
        let mut directory = Vec::new();
        let (file, header) = crate::lsm::inspect(path, |offset, table, p, minimum, last, end| {
            if p == 0 {
                tables.push((offset, table.data - offset));
                if fences || lock_all {
                    directory.push(Fences::new(table, minimum));
                }
                record_tables.push(RecordTable {
                    ends: Vec::with_capacity(lsm_reader::pages(table.rows) as usize),
                    seen: (!lock_all).then(|| History::new(table.rows as usize)),
                });
            }
            record_tables.last_mut().unwrap().ends.push(end);
            if let Some(t) = directory.last_mut() {
                t.push(last);
            }
        })?;

        // SAFETY: same immutable descriptor and extent validated by inspect.
        let region = unsafe { Region::map(&file, 0, header.size.try_into()?, 0)? };
        let mut regions = Vec::new();
        let mut index_bytes = 0;
        if lock_all {
            region.lock("snapshot")?;
            index_bytes = tables.iter().map(|(_, size)| *size as usize).sum();
        } else if mode != IndexMode::Buffered {
            for (offset, bytes) in tables {
                let len = if mode == IndexMode::First {
                    PAGE
                } else {
                    bytes.try_into()?
                };
                // SAFETY: each range belongs to the validated snapshot.
                let view = unsafe { Region::map(&file, offset, len, index_bytes / PAGE)? };
                if !mode.selective() {
                    view.lock("index")
                        .context("cannot lock warm index pages (use --lsm-index buffered to leave them unlocked)")?;
                }
                regions.push(Arc::new(view));
                index_bytes += len;
            }
        }
        let cache = budget.map(|limit| {
            let count = index_bytes / PAGE;
            Cache::new(count, count.min(limit.get()), mode == IndexMode::Advisory)
        });
        Ok((
            file,
            header,
            Self {
                policy,
                mode,
                regions,
                index_bytes,
                records: Arc::new(Records {
                    region,
                    tables: record_tables,
                }),
                cache,
                fences: directory.into(),
            },
        ))
    }

    /// Called at startup with the same file used by open(). Keep the first
    /// mapping and divide the already capped eligibility budget exactly once.
    pub(super) fn split(mut self, file: &File, count: usize) -> Result<Vec<Self>> {
        ensure!(count > 0, "a snapshot needs at least one reader");
        if count == 1 {
            return Ok(vec![self]);
        }
        let budget = self.cache.take().map(|cache| cache.limit);
        (0..count)
            .map(|i| {
                let slots = budget.map(|n| share(n, count, i));
                let mode = if slots == Some(0) {
                    IndexMode::Buffered
                } else {
                    self.mode
                };
                let regions = if mode == IndexMode::Buffered {
                    Vec::new()
                } else if mode.selective() && i != 0 {
                    self.regions
                        .iter()
                        .map(|r| {
                            // SAFETY: identical immutable file and validated extent.
                            unsafe { Region::map(file, r.offset, r.len, r.first_id) }.map(Arc::new)
                        })
                        .collect::<Result<_>>()?
                } else {
                    self.regions.clone()
                };
                let cache = slots
                    .filter(|&n| n != 0)
                    .map(|n| Cache::new(self.index_bytes / PAGE, n, mode == IndexMode::Advisory));
                Ok(Self {
                    policy: self.policy,
                    mode,
                    regions,
                    index_bytes: if mode == IndexMode::Buffered {
                        0
                    } else {
                        self.index_bytes
                    },
                    records: Arc::clone(&self.records),
                    cache,
                    fences: Arc::clone(&self.fences),
                })
            })
            .collect()
    }

    pub(super) fn info(&self) -> serde_json::Value {
        let direct = self.policy == TablePolicy::Mlock;
        let index_locked = if self.cache.is_some() {
            0
        } else {
            self.index_bytes
        };
        let locked = if direct {
            self.records.region.len.next_multiple_of(PAGE)
        } else {
            index_locked
        };
        let directory =
            size_of_val(&*self.fences) + self.fences.iter().map(Fences::storage).sum::<usize>();
        let bits: usize = self
            .records
            .tables
            .iter()
            .filter_map(|t| t.seen.as_ref())
            .map(History::bytes)
            .sum();
        let end_bytes: usize = self
            .records
            .tables
            .iter()
            .map(|t| t.ends.len() * size_of::<u64>())
            .sum();
        serde_json::json!({"mode":self.mode,"locked_bytes":locked,"mapped_bytes":self.index_bytes,
            "index_locked_bytes":index_locked,
            "records": if direct {"direct"} else {"hybrid"},
            "record_end_bytes":end_bytes, "record_bitmap_bytes":bits,
            "record_mapping_bytes":self.records.region.len,
            "fence_bytes": directory,
            "eligible_limit":self.cache.as_ref().map(|cache| cache.limit)})
    }

    pub(super) fn access(&mut self, table: usize, offset: u64, slot: usize) -> Result<Access> {
        let mut page = Page {
            table,
            offset,
            id: 0,
        };
        if self.mode == IndexMode::Buffered
            || self.mode == IndexMode::First
                && self.regions.get(table).context("missing table")?.offset != offset
        {
            return Ok(Access::Read);
        }
        let action = if let Some(cache) = &mut self.cache {
            let r = self.regions.get(table).context("missing table")?;
            page.id = r.first_id + r.relative(offset)? / PAGE;
            cache.access(page, slot)
        } else {
            Access::Direct(page)
        };
        Ok(action)
    }

    pub(super) fn page(&self, page: Page) -> Result<&[u8]> {
        let r = if self.policy == TablePolicy::Mlock {
            &self.records.region
        } else {
            self.regions
                .get(page.table)
                .context("missing mapped table")?
                .as_ref()
        };
        let rel = r.relative(page.offset)?;
        // SAFETY: bounds checked against the live immutable index range.
        Ok(unsafe { std::slice::from_raw_parts(r.base.as_ptr().add(rel), PAGE) })
    }

    pub(super) fn submit(
        &self,
        io: &mut Reads<Token>,
        target: Page,
        discard: Option<Page>,
    ) -> Result<()> {
        let page = discard.unwrap_or(target);
        let r = self
            .regions
            .get(page.table)
            .context("missing advice region")?;
        let rel = r.relative(page.offset)?;
        let op = if discard.is_some() {
            libc::MADV_DONTNEED
        } else {
            libc::MADV_POPULATE_READ
        };
        let token = Token::Advice(Advice {
            _region: Arc::clone(r),
            target,
            discard,
        });
        // SAFETY: the token holds this checked 4 KiB range until completion.
        // Cache withdraws a victim first and excludes all existing borrowers.
        unsafe { io.advise(token, r.base.as_ptr().add(rel).cast(), PAGE as u32, op) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{lsm, server::worker::runs::Runs};

    fn snapshot(policy: TablePolicy, mode: IndexMode, budget: usize) -> Result<(File, Runs)> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("db");
        // Three one-page indexes. Each table needs two words of row history.
        lsm::build(lsm::Build {
            file: path.clone(),
            records: 300,
            tables: 3,
            bytes: 8,
            runs: vec![],
        })?;
        let (file, header, pages) =
            Pages::open(&path, policy, mode, NonZeroUsize::new(budget), true)?;
        Ok((file, Runs::new(header, pages)))
    }

    #[test]
    fn concurrent_completions_share_warm_history_by_row_and_table() -> Result<()> {
        let (file, reader) = snapshot(TablePolicy::Warm, IndexMode::Buffered, 0)?;
        let readers = reader.split(&file, 4)?;
        std::thread::scope(|scope| {
            for (i, reader) in readers.iter().enumerate() {
                let records = &reader.pages.records;
                scope.spawn(move || {
                    for row in (i..99).step_by(4) {
                        records.remember(0, row);
                    }
                });
            }
        });
        for reader in readers {
            let tables = &reader.pages.records.tables;
            let seen = tables[0].seen.as_ref().unwrap();
            assert!((0..99).all(|row| seen.has(row)));
            assert!(!seen.has(99));
            assert!(!tables[1].seen.as_ref().unwrap().has(0));
            assert_eq!(reader.pages.info()["record_bitmap_bytes"], 3 * 2 * 8);
        }
        Ok(())
    }

    #[test]
    #[ignore = "requires mlock"]
    fn share_locked_views_and_directory_until_the_last_reader_drops() -> Result<()> {
        for policy in [TablePolicy::Warm, TablePolicy::Mlock] {
            let (file, reader) = snapshot(policy, IndexMode::Locked, 0)?;
            let info = reader.pages.info();
            let mut readers = reader.split(&file, 2)?;
            let mut first = readers.pop().unwrap().pages;
            let mut last = readers.pop().unwrap().pages;
            assert!(Arc::ptr_eq(&first.fences, &last.fences));
            assert!(Arc::ptr_eq(&first.records, &last.records));
            let Access::Direct(page) = first.access(0, PAGE as u64, 0)? else {
                panic!("expected a locked page");
            };
            let address = first.page(page)?.as_ptr();
            drop(first);
            drop(file);
            assert_eq!(last.access(0, PAGE as u64, 0)?, Access::Direct(page));
            assert_eq!(last.page(page)?.as_ptr(), address);
            assert_eq!(last.info(), info);
            assert_eq!(
                last.records.tables[0].seen.is_none(),
                policy == TablePolicy::Mlock
            );
        }
        Ok(())
    }

    #[test]
    fn advisory_views_are_private_and_divide_one_capped_budget() -> Result<()> {
        for (budget, limits) in [(100, [2, 1]), (1, [1, 0])] {
            let (file, reader) = snapshot(TablePolicy::Warm, IndexMode::Advisory, budget)?;
            assert_eq!(
                reader.pages.info()["eligible_limit"],
                limits.iter().sum::<usize>()
            );
            let mut readers = reader.split(&file, 2)?;
            for (reader, limit) in readers.iter().zip(limits) {
                assert_eq!(reader.pages.cache.as_ref().map_or(0, |c| c.limit), limit);
            }
            let mut second = readers.pop().unwrap().pages;
            let mut first = readers.pop().unwrap().pages;
            assert!(Arc::ptr_eq(&first.records, &second.records));
            assert!(Arc::ptr_eq(&first.fences, &second.fences));
            let offset = PAGE as u64;
            assert_eq!(first.access(0, offset, 0)?, Access::Read);
            assert!(matches!(first.access(0, offset, 0)?, Access::Fill { .. }));
            // Filling in worker 0 does not join an unrelated worker's slot.
            assert_eq!(second.access(0, offset, 0)?, Access::Read);
            if limits[1] == 0 {
                assert_eq!(second.mode, IndexMode::Buffered);
                assert!(second.regions.is_empty() && second.cache.is_none());
                assert_eq!(second.access(0, offset, 0)?, Access::Read);
            } else {
                assert!(matches!(second.access(0, offset, 0)?, Access::Fill { .. }));
                for (a, b) in first.regions.iter().zip(&second.regions) {
                    assert_ne!(a.base, b.base);
                    assert_eq!((a.offset, a.len, a.first_id), (b.offset, b.len, b.first_id));
                }
            }
        }
        Ok(())
    }
}
