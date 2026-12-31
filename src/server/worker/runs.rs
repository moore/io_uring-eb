//! One reusable pair of scratch buffers per active traversal. While a
//! read is outstanding its Vec lives in Reads, never in two places.
use super::{
    End, Job, Payload, Reads, Stats, Status, Token,
    cache::Access,
    mapped::{Advice, Page, Pages, RecordAccess, RecordAdvice},
};
use anyhow::{Context, Result, bail};
use lsm_reader::{Action, Header, KEY_READ, PAGE, Search};
use slab::Slab;
use std::{collections::VecDeque, mem, sync::atomic::Ordering::Acquire};

struct Scratch {
    page: Vec<u8>,
    key: Vec<u8>,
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
    fn read_key(
        &mut self,
        slot: usize,
        io: &mut Reads<Token>,
        offset: u64,
        len: u16,
    ) -> Result<()> {
        self.scratch.key.resize(usize::from(len), 0);
        io.scratch(
            Token::Lookup(slot),
            offset,
            mem::take(&mut self.scratch.key),
        )
    }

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
            ready: VecDeque::new(),
        }
    }

    pub(super) fn start(
        &mut self,
        job: Job,
        io: &mut Reads<Token>,
        stats: &mut Stats,
    ) -> Result<Option<(Job, End)>> {
        let scratch = self.spare.pop().unwrap_or_else(|| Scratch {
            page: vec![0; PAGE],
            key: Vec::with_capacity(KEY_READ),
        });
        let slot = self.active.insert(Lookup {
            job,
            state: Search::new(self.file),
            scratch,
            mapped: None,
        });
        stats.searches += 1;
        stats.max_searches = stats.max_searches.max(self.active.len());
        self.advance(slot, io, stats, None)
    }

    /// A successful CQE lets this lookup inspect the whole candidate. A
    /// partial or failed population must not expose any of its mapped bytes.
    pub(super) fn populated(
        &mut self,
        op: RecordAdvice,
        result: std::io::Result<()>,
        io: &mut Reads<Token>,
        stats: &mut Stats,
    ) -> Result<Option<(Job, End)>> {
        let slot = op.slot;
        let q = self
            .active
            .get_mut(slot)
            .context("unknown candidate slot")?;
        let Action::ReadKey { offset, len } = q.state.action() else {
            bail!("unexpected candidate completion")
        };
        stats.record_population_errors += u64::from(result.is_err());
        if q.job.peer.closed.load(Acquire) {
            return Ok(Some((self.release(slot), End::Disconnected)));
        }
        if result.is_err() {
            q.read_key(slot, io, offset, len)?;
            return Ok(None);
        }
        let records = self
            .pages
            .records
            .as_mut()
            .context("unexpected record advice")?;
        let bytes = op.complete(records, q.state.ordinal())?;
        self.advance(slot, io, stats, Some(bytes))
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
            Action::ReadKey { .. } => q.scratch.key = bytes,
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
        q.state.resume(q.job.key.bytes(), page, &q.scratch.key);
        self.advance(slot, io, stats, None)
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
                q.state.resume(
                    q.job.key.bytes(),
                    self.pages.page(op.target)?,
                    &q.scratch.key,
                );
                if let Some(end) = self.advance(slot, io, stats, None)? {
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
        mut populated: Option<&[u8]>,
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
                            q.state.resume(
                                q.job.key.bytes(),
                                self.pages.page(page)?,
                                &q.scratch.key,
                            );
                        }
                    }
                }
                Action::ReadKey { offset, len } => {
                    let Some(records) = &self.pages.records else {
                        stats.key_reads += 1;
                        q.read_key(slot, io, offset, len)?;
                        return Ok(None);
                    };
                    let page = q.scratch.index_page(&self.pages, q.mapped)?;
                    // Only the first probe can consume this completion. A
                    // prefix collision may need another candidate immediately.
                    let bytes = if let Some(bytes) = populated.take() {
                        bytes
                    } else {
                        stats.key_reads += 1;
                        match records.access(io, slot, &q.state, page)? {
                            RecordAccess::Pending(count) => {
                                stats.record_populates += 1;
                                stats.record_pages += count as u64;
                                return Ok(None);
                            }
                            RecordAccess::Ready(bytes) => {
                                stats.record_reuses += 1;
                                bytes
                            }
                        }
                    };
                    if let Action::Found(record) =
                        q.state.resume_record(q.job.key.bytes(), page, bytes)
                        && record.len != 0
                    {
                        let job = self.release(slot);
                        self.ready.push_back((job, Payload::Mapped(record)));
                        return Ok(None);
                    }
                }
                Action::Found(record) if record.len != 0 => {
                    let job = self.release(slot);
                    self.ready.push_back((job, Payload::Read(record)));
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
        super::IndexMode::Advisory,
        std::num::NonZeroUsize::new(1),
        false,
        super::RecordMode::Read,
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
        let Token::Lookup(slot) = done.conn else {
            panic!("expected a buffered read")
        };
        if let Some((job, end)) = runs.resume(slot, done.frame, done.result, &mut io, &mut stats)? {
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
