//! Reusable index pages and packed record buffers for active traversals. While a
//! read is outstanding its Vec lives in Reads, never in two places.
use super::{
    End, Job, Payload, Reads, Stats, Status, Token,
    cache::Access,
    mapped::{Advice, Page, Pages, RecordAccess},
};
use anyhow::{Context, Result, bail};
use lsm_reader::{Action, Header, PAGE, Search};
use slab::Slab;
use std::{collections::VecDeque, mem, sync::atomic::Ordering::Acquire};

struct Scratch {
    page: Vec<u8>,
}

struct Lookup {
    job: Job,
    state: Search,
    scratch: Scratch,
    // Retain a page identity, never a slice, across full-key reads.
    mapped: Option<Page>,
}

impl Scratch {
    fn index_page<'a>(&'a self, pages: &'a Pages, mapped: Option<Page>) -> Result<&'a [u8]> {
        match mapped {
            Some(page) => pages.page(page),
            None => Ok(&self.page),
        }
    }
}

impl Lookup {
    fn release_page(&mut self, pages: &mut Pages) {
        if let Some(page) = self.mapped.take()
            && let Some(cache) = &mut pages.cache
        {
            cache.release(page);
        }
    }
}

pub(in crate::server) struct Runs {
    file: Header,
    pub(super) pages: Pages,
    active: Slab<Lookup>,
    spare: Vec<Scratch>,
    // At most one candidate per reserved search slot. A nonempty hit
    // keeps its candidate until it can copy it into a response frame.
    records: Vec<Vec<u8>>,
    // Already resolved hits retain their read slot while waiting for a
    // response buffer. They never need to restart a binary search.
    pub(super) ready: VecDeque<(Job, Payload)>,
}

impl Runs {
    pub(super) fn new(file: Header, pages: Pages) -> Self {
        Self {
            file,
            pages,
            active: Slab::new(),
            spare: Vec::new(),
            records: Vec::new(),
            ready: VecDeque::new(),
        }
    }

    /// Split a newly validated reader before any traversals start. Lookup
    /// slots, scratch space and pending payloads belong to individual workers.
    pub(super) fn split(self, file: &std::fs::File, count: usize) -> Result<Vec<Self>> {
        if !self.drained() || !self.spare.is_empty() {
            bail!("only a fresh LSM reader can be split");
        }
        Ok(self
            .pages
            .split(file, count)?
            .into_iter()
            .map(|pages| Self::new(self.file, pages))
            .collect())
    }

    pub(super) fn start(
        &mut self,
        job: Job,
        io: &mut Reads<Token>,
        stats: &mut Stats,
    ) -> Result<Option<(Job, End)>> {
        let scratch = self.spare.pop().unwrap_or_else(|| Scratch {
            page: vec![0; PAGE],
        });
        let slot = self.active.insert(Lookup {
            job,
            state: Search::new(self.file),
            scratch,
            mapped: None,
        });
        stats.searches += 1;
        stats.max_searches = stats.max_searches.max(self.active.len());
        self.advance(slot, io, stats)
    }

    pub(super) fn recycle_record(&mut self, bytes: Vec<u8>) {
        self.records.push(bytes);
    }

    /// A validated read warms just this row, even if its prefix collided
    /// and the search continues in a different row or run.
    pub(super) fn resume_record(
        &mut self,
        slot: usize,
        row: usize,
        bytes: Vec<u8>,
        result: std::io::Result<()>,
        io: &mut Reads<Token>,
        stats: &mut Stats,
    ) -> Result<Option<(Job, End)>> {
        let q = self.active.get_mut(slot).context("unknown record slot")?;
        let Action::ReadKey { .. } = q.state.action() else {
            bail!("unexpected candidate completion")
        };
        if let Err(e) = result {
            eprintln!("record read failed on connection {}: {e}", q.job.peer.id);
            self.recycle_record(bytes);
            return Ok(Some((self.release(slot), End::Failed)));
        }
        if q.job.peer.closed.load(Acquire) {
            self.recycle_record(bytes);
            return Ok(Some((self.release(slot), End::Disconnected)));
        }
        let table = q.state.ordinal();
        let page = q.scratch.index_page(&self.pages, q.mapped)?;
        let action = q.state.resume_record(q.job.key.bytes(), page, &bytes);
        if action != Action::Corrupt {
            self.pages.records.remember(table, row);
        }
        if let Action::Found(record) = action
            && record.len != 0
        {
            // resume_record verified the complete packed extent, including
            // the variable-length key. Only the value belongs in the reply.
            let start = bytes.len() - record.len as usize;
            stats.file_reads += 1;
            let job = self.release(slot);
            self.ready
                .push_back((job, Payload::Buffered { bytes, start }));
            return Ok(None);
        }
        self.recycle_record(bytes);
        self.advance(slot, io, stats)
    }

    /// Submit the dependent read, queue a resolved payload, or return a
    /// terminal job for the normal receipt path (including cancellation).
    pub(super) fn resume(
        &mut self,
        slot: usize,
        bytes: Vec<u8>,
        result: std::io::Result<()>,
        io: &mut Reads<Token>,
        stats: &mut Stats,
    ) -> Result<Option<(Job, End)>> {
        let q = self.active.get_mut(slot).context("unknown search slot")?;
        match q.state.action() {
            Action::ReadPage { .. } => q.scratch.page = bytes,
            _ => bail!("duplicate search completion"),
        }
        if let Err(e) = result {
            eprintln!("index read failed on connection {}: {e}", q.job.peer.id);
            return Ok(Some((self.release(slot), End::Failed)));
        }
        if q.job.peer.closed.load(Acquire) {
            return Ok(Some((self.release(slot), End::Disconnected)));
        }
        let page = q.scratch.index_page(&self.pages, q.mapped)?;
        q.state.resume(q.job.key.bytes(), page, &[]);
        self.advance(slot, io, stats)
    }

    /// A replacement holds one read slot through discard and population.
    /// Every joined lookup reserves its own next read until the fill finishes.
    pub(super) fn advised(
        &mut self,
        op: Advice,
        result: std::io::Result<()>,
        io: &mut Reads<Token>,
        stats: &mut Stats,
    ) -> Result<Vec<(Job, End)>> {
        let cache = self.pages.cache.as_mut().context("advice without cache")?;
        let mut finished = Vec::new();
        if let Some(victim) = op.discard {
            cache.discarded(victim, result.is_ok());
            self.pages.submit(io, op.target, None)?;
            return Ok(finished);
        }
        let slots = cache
            .populated(op.target, result.is_ok())
            .context("unknown fill")?;
        for slot in slots {
            let q = &mut self.active[slot];
            if result.is_ok() {
                q.mapped = Some(op.target);
                stats.mapped_pages += 1;
            }
            if q.job.peer.closed.load(Acquire) {
                finished.push((self.release(slot), End::Disconnected));
            } else if result.is_err() {
                // Population is an optimization. Only a real read can
                // determine whether answering this GET is still possible.
                io.scratch(
                    Token::Lookup(slot),
                    op.target.offset,
                    mem::take(&mut q.scratch.page),
                )?;
            } else {
                q.state
                    .resume(q.job.key.bytes(), self.pages.page(op.target)?, &[]);
                if let Some(end) = self.advance(slot, io, stats)? {
                    finished.push(end);
                }
            }
        }
        Ok(finished)
    }

    /// Run consecutive direct accesses until a read is needed or the lookup ends.
    fn advance(
        &mut self,
        slot: usize,
        io: &mut Reads<Token>,
        stats: &mut Stats,
    ) -> Result<Option<(Job, End)>> {
        let q = &mut self.active[slot];
        let outcome = loop {
            match q.state.action() {
                Action::ReadPage { offset, first } => {
                    q.release_page(&mut self.pages);
                    stats.tables_visited += u64::from(first);
                    if first && !self.pages.fences.is_empty() {
                        let t = self
                            .pages
                            .fences
                            .get(q.state.ordinal())
                            .context("missing fence table")?;
                        let candidate = t.candidate(q.job.key.bytes());
                        stats.range_skips += u64::from(candidate.is_none());
                        q.state.select_page(t.table, candidate);
                        continue;
                    }
                    stats.index_pages += 1;
                    match self.pages.access(q.state.ordinal(), offset, slot)? {
                        Access::Read => {
                            io.scratch(
                                Token::Lookup(slot),
                                offset,
                                mem::take(&mut q.scratch.page),
                            )?;
                            return Ok(None);
                        }
                        Access::Joined => return Ok(None),
                        Access::Fill { target, discard } => {
                            self.pages.submit(io, target, discard)?;
                            return Ok(None);
                        }
                        Access::Direct(page) => {
                            stats.mapped_pages += 1;
                            q.mapped = Some(page);
                            q.state
                                .resume(q.job.key.bytes(), self.pages.page(page)?, &[]);
                        }
                    }
                }
                Action::ReadKey { .. } => {
                    stats.key_reads += 1;
                    let page = q.scratch.index_page(&self.pages, q.mapped)?;
                    match self.pages.records.access(&q.state, page)? {
                        RecordAccess::Read { row, record } => {
                            let len = record.len as usize;
                            let mut bytes = self.records.pop().unwrap_or_default();
                            if bytes.capacity() < len {
                                // Avoid geometric growth beyond the largest record.
                                bytes = vec![0; len];
                            } else {
                                bytes.resize(len, 0);
                            }
                            io.scratch(Token::Record { slot, row }, record.offset, bytes)?;
                            stats.record_reads += 1;
                            return Ok(None);
                        }
                        RecordAccess::Mapped(bytes) => {
                            if self.pages.policy == super::TablePolicy::Mlock {
                                stats.direct_candidates += 1;
                            } else {
                                stats.record_reuses += 1;
                            }
                            q.state.resume_record(q.job.key.bytes(), page, bytes);
                        }
                    }
                }
                Action::Found(record) if record.len != 0 => {
                    let job = self.release(slot);
                    self.ready.push_back((job, Payload::Mapped(record)));
                    return Ok(None);
                }
                Action::Found(_) => break End::Empty(Status::Hit),
                Action::Tombstone => {
                    stats.tombstones += 1;
                    break End::Empty(Status::Miss);
                }
                Action::Miss => break End::Empty(Status::Miss),
                Action::Corrupt => break End::Failed,
            }
        };
        Ok(Some((self.release(slot), outcome)))
    }

    fn release(&mut self, slot: usize) -> Job {
        self.active[slot].release_page(&mut self.pages);
        let Lookup { job, scratch, .. } = self.active.remove(slot);
        self.spare.push(scratch);
        job
    }

    pub(super) fn reserved(&self) -> usize {
        // One shared operation counts once toward Reads::pending().
        self.ready.len() + self.pages.cache.as_ref().map_or(0, |c| c.reserved())
    }

    pub(super) fn drained(&self) -> bool {
        self.active.is_empty()
            && self.ready.is_empty()
            && self.pages.cache.as_ref().is_none_or(|c| c.drained())
    }
}

#[cfg(test)]
#[test]
#[ignore = "requires io_uring and loopback TCP"]
fn failed_population_retries_every_waiter_against_the_file() -> Result<()> {
    use super::super::{Key, Peer, live::readable};
    use crate::lsm;
    use std::{
        net::{TcpListener, TcpStream},
        sync::Arc,
    };

    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("db");
    lsm::build(lsm::Build {
        file: path.clone(),
        records: 1,
        bytes: 0,
        tables: 1,
        runs: vec![],
    })?;
    let (file, header, pages) = Pages::open(
        &path,
        super::TablePolicy::Warm,
        super::IndexMode::Advisory,
        std::num::NonZeroUsize::new(1),
        false,
    )?;
    let mut io = Reads::new(file, io_uring::IoUring::new(2)?, 2, 2, 0, 13)?;
    let mut runs = Runs::new(header, pages);
    let mut stats = Stats::default();
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let peer = Arc::new(Peer {
        id: 1,
        writer: 0,
        stream: TcpStream::connect(listener.local_addr()?)?,
        closed: false.into(),
        blocked: false.into(),
    });

    // Mark the page seen, then put a hit and a miss behind the same fill.
    assert_eq!(runs.pages.access(0, PAGE as u64, 0)?, Access::Read);
    for id in 0..2u64 {
        let job = Job {
            peer: peer.clone(),
            key: Key::Eight(id.to_be_bytes()),
            id,
        };
        assert!(runs.start(job, &mut io, &mut stats)?.is_none());
    }
    assert_eq!((io.pending(), runs.reserved()), (1, 1));
    io.flush()?;
    readable(io.fd())?;
    let Token::Advice(op) = io.reap()?.unwrap().conn else {
        panic!("expected a fill")
    };
    // Supply the failure a kernel without POPULATE_READ would return.
    let err = std::io::Error::from_raw_os_error(libc::EINVAL);
    assert!(runs.advised(op, Err(err), &mut io, &mut stats)?.is_empty());
    assert_eq!((io.pending(), runs.reserved()), (2, 0));
    let mut answers = [None; 2];
    while io.pending() > 0 {
        io.flush()?;
        readable(io.fd())?;
        let done = io.reap()?.unwrap();
        let finished = match done.conn {
            Token::Lookup(slot) => {
                runs.resume(slot, done.frame, done.result, &mut io, &mut stats)?
            }
            Token::Record { slot, row } => {
                runs.resume_record(slot, row, done.frame, done.result, &mut io, &mut stats)?
            }
            _ => panic!("expected a buffered read"),
        };
        if let Some((job, end)) = finished {
            let End::Empty(status) = end else {
                panic!("unexpected answer")
            };
            answers[job.id as usize] = Some(status);
        }
    }
    assert_eq!(answers, [Some(Status::Hit), Some(Status::Miss)]);
    assert_eq!((stats.mapped_pages, io.counters.file_sqes), (0, 3));
    assert_eq!(
        runs.pages.cache.as_ref().unwrap().counts.population_errors,
        1
    );
    assert!(runs.drained());
    Ok(())
}
