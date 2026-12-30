//! One reusable pair of scratch buffers per active traversal. While a
//! read is outstanding its Vec lives in Reads, never in two places.
use super::{End, Job, Reads, Record, Stats, Status, Token};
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
}

pub(in crate::server) struct Runs {
    file: Header,
    active: Slab<Lookup>,
    spare: Vec<Scratch>,
    // Already resolved hits retain their read slot while waiting for a
    // response buffer. They never need to restart a binary search.
    pub(super) ready: VecDeque<(Job, Record)>,
}

impl Runs {
    pub(super) fn new(file: Header) -> Self {
        Self {
            file,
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
    ) -> Result<()> {
        let scratch = self.spare.pop().unwrap_or_else(|| Scratch {
            page: vec![0; PAGE],
            key: Vec::with_capacity(KEY_READ),
        });
        let slot = self.active.insert(Lookup {
            job,
            state: Search::new(self.file),
            scratch,
        });
        stats.searches += 1;
        stats.max_searches = stats.max_searches.max(self.active.len());
        self.issue(slot, io, stats)
    }

    fn issue(&mut self, slot: usize, io: &mut Reads<Token>, stats: &mut Stats) -> Result<()> {
        let q = &mut self.active[slot];
        let (offset, buffer) = match q.state.action() {
            Action::ReadPage { offset, first } => {
                stats.tables_visited += u64::from(first);
                stats.index_pages += 1;
                (offset, mem::take(&mut q.scratch.page))
            }
            Action::ReadKey { offset, len } => {
                stats.key_reads += 1;
                q.scratch.key.resize(usize::from(len), 0);
                (offset, mem::take(&mut q.scratch.key))
            }
            _ => bail!("terminal search scheduled for I/O"),
        };
        io.scratch(Token::Lookup(slot), offset, buffer)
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
        let outcome = if let Err(e) = result {
            eprintln!("index read failed on connection {}: {e}", q.job.peer.id);
            End::Failed
        } else if q.job.peer.closed.load(Acquire) {
            End::Disconnected
        } else {
            match q
                .state
                .resume(q.job.key.bytes(), &q.scratch.page, &q.scratch.key)
            {
                Action::ReadPage { .. } | Action::ReadKey { .. } => {
                    self.issue(slot, io, stats)?;
                    return Ok(None);
                }
                Action::Found(record) if record.len != 0 => {
                    let job = self.release(slot);
                    self.ready.push_back((job, record));
                    return Ok(None);
                }
                Action::Found(_) => End::Empty(Status::Hit),
                Action::Tombstone => {
                    stats.tombstones += 1;
                    End::Empty(Status::Miss)
                }
                Action::Miss => End::Empty(Status::Miss),
                Action::Corrupt => End::Failed,
            }
        };
        Ok(Some((self.release(slot), outcome)))
    }

    fn release(&mut self, slot: usize) -> Job {
        let Lookup { job, scratch, .. } = self.active.remove(slot);
        self.spare.push(scratch);
        job
    }

    pub(super) fn reserved(&self) -> usize {
        // In-flight lookups already count toward Reads::pending().
        self.ready.len()
    }

    pub(super) fn drained(&self) -> bool {
        self.active.is_empty() && self.ready.is_empty()
    }
}
