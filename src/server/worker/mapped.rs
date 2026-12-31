//! Optional, read-only index mappings. Only the query thread borrows them.
//! The operator must keep the published snapshot immutable until shutdown.
use super::{
    Reads, Token,
    cache::{Access, Cache},
};
use std::{fs::File, io, num::NonZeroUsize, os::fd::AsRawFd, path::Path, ptr::NonNull, sync::Arc};

use super::fences::Fences;
use anyhow::{Context, Result, bail, ensure};
use lsm_reader::{Header, PAGE};

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub(in crate::server) enum IndexMode {
    /// Read every page through io_uring.
    Buffered,
    /// Lock the first page of each table. Read the rest through io_uring.
    First,
    /// Lock every index page. Candidate keys and payloads still use io_uring.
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
    mode: IndexMode,
    regions: Vec<Arc<Region>>,
    pub cache: Option<Cache>,
    pub fences: Vec<Fences>,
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

struct Region {
    base: NonNull<u8>,
    offset: u64,
    len: usize,
    first_id: usize,
}

// SAFETY: private read-only mappings move with their owner. No page
// reference can outlive a borrow of that owner.
unsafe impl Send for Region {}
// SAFETY: all memory access is read-only. An Arc in the ring only keeps
// the mapping alive. Discard is serialized with borrowers by Cache.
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
            len >= PAGE && len <= isize::MAX as usize && len.is_multiple_of(PAGE),
            "invalid index length"
        );
        // SAFETY: aligned index bytes from the validated table extent.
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
            return Err(io::Error::last_os_error()).context("map index");
        }
        let Some(base) = NonNull::new(ptr.cast::<u8>()) else {
            // SAFETY: mmap succeeded but a Rust reference cannot start at zero.
            unsafe { libc::munmap(ptr, len) };
            bail!("null index mapping");
        };
        Ok(Self {
            base,
            offset,
            len,
            first_id,
        })
    }

    fn lock(&self) -> Result<()> {
        // SAFETY: we own the full live range. Do not silently benchmark
        // unlocked fallback reads under a locked label.
        if unsafe { libc::mlock(self.base.as_ptr().cast(), self.len) } != 0 {
            return Err(io::Error::last_os_error()).with_context(|| {
                format!(
                    "mlock {} index bytes at {} (check RLIMIT_MEMLOCK)",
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
        mode: IndexMode,
        budget: Option<NonZeroUsize>,
        fences: bool,
    ) -> Result<(File, Header, Self)> {
        ensure!(
            mode.selective() == budget.is_some(),
            "set --index-pages only for a selective unlocked index, and always supply it there"
        );
        let mut pages = Self {
            mode,
            regions: Vec::new(),
            cache: None,
            fences: Vec::new(),
        };
        if mode == IndexMode::Buffered && !fences {
            let (file, header) = crate::lsm::open(path)?;
            return Ok((file, header, pages));
        }
        let mut tables = Vec::new();
        let (file, header) = crate::lsm::inspect(path, |offset, table, p, minimum, last| {
            if p == 0 {
                tables.push((offset, table.data - offset));
                if fences {
                    pages.fences.push(Fences::new(table, minimum));
                }
            }
            if let Some(t) = pages.fences.last_mut() {
                t.push(last);
            }
        })?;
        if mode == IndexMode::Buffered {
            return Ok((file, header, pages));
        }
        // SAFETY: reads a system configuration constant.
        ensure!(
            unsafe { libc::sysconf(libc::_SC_PAGESIZE) } == PAGE as libc::c_long,
            "mapped indexes require 4096-byte system pages"
        );
        let mut count = 0;
        for (offset, bytes) in tables {
            let len = if mode == IndexMode::First {
                PAGE
            } else {
                bytes.try_into()?
            };
            // SAFETY: the explicit mapped modes require a trusted immutable
            // snapshot. Use the validated descriptor, never reopen by name.
            let region = unsafe { Region::map(&file, offset, len, count)? };
            if !mode.selective() {
                region.lock()?;
            }
            pages.regions.push(Arc::new(region));
            count += len / PAGE;
        }
        if let Some(limit) = budget {
            pages.cache = Some(Cache::new(
                count,
                count.min(limit.get()),
                mode == IndexMode::Advisory,
            ));
        }
        Ok((file, header, pages))
    }

    pub(super) fn info(&self) -> serde_json::Value {
        let bytes: usize = self.regions.iter().map(|r| r.len).sum();
        let locked = if self.cache.is_some() { 0 } else { bytes };
        let directory = self.fences.capacity() * size_of::<Fences>()
            + self.fences.iter().map(Fences::storage).sum::<usize>();
        serde_json::json!({"mode":self.mode,"locked_bytes":locked,"mapped_bytes":bytes,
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
        let r = self
            .regions
            .get(page.table)
            .context("missing mapped table")?;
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
