//! A group contains already available frames from one stream and one receive.
//! Handles are internal. Limits, deadlines, exits and wire replies still count GETs.
use super::*;
use crate::transfer::FileRead;

const WIDTH: usize = 16;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub(super) enum ServerBatch {
    /// Original FIFO, one entry per GET.
    #[default]
    Off,
    /// Group admission and FIFO operations, leave the clock policy unchanged.
    Queue,
    /// Also share dispatch and pre-read clocks within each bounded slice.
    Clock,
    /// Also publish reads together and carry group membership through output.
    Full,
}

#[derive(Default, Debug, Serialize)]
pub(super) struct Counts {
    pub enqueued: u64,
    pub dequeued: u64,
    pub slices: u64,
    pub peak_size: usize,
    pub peak_queued: usize,
    pub peak_live: usize,
    pub canceled: u64,
    pub canceled_gets: u64,
    pub read_groups: u64,
    pub first_reads: u64,
    pub ready_runs: u64,
    pub ready_gets: u64,
    pub released: u64,
    // With --batch-audit only, bound how old the pre-read timestamp could be
    // by the time the SQ entries have been prepared.
    pub timed_groups: u64,
    pub max_prepare_us: u64,
    pub possible_late_reads: u64,
}

// A fixed pool covers the worst case of one queued or active GET per
// group. No pointer to a group or its members is ever given to the kernel.
struct Group {
    conn: usize,
    // A selected residence probe belongs to the GET, even if it is
    // dispatched in a later slice or leaves via cancellation.
    gets: [Waiting; WIDTH],
    first: usize,
    len: usize,
    // Full mode retains this storage after dequeue. Each job enters this
    // list at most once. The writer owns all residual chunks and retries.
    active: usize,
    ready: [usize; WIDTH],
    head: usize,
    tail: usize,
}

impl Group {
    fn new(work: Waiting) -> Self {
        Self {
            conn: work.conn,
            gets: [work; WIDTH],
            first: 0,
            len: 0,
            active: 0,
            ready: [0; WIDTH],
            head: 0,
            tail: 0,
        }
    }

    fn work(&self, index: usize) -> Waiting {
        self.gets[index]
    }

    fn remaining(&self) -> usize {
        self.len - self.first
    }

    fn ready_run(&self) -> &[usize] {
        &self.ready[self.head..self.tail]
    }
}

pub(super) struct Groups {
    fifo: VecDeque<usize>,
    items: Slab<Group>,
    pub waiting: usize,
    pub stats: Counts,
}

impl Groups {
    pub fn new(cfg: &Config, slots: usize) -> Self {
        let capacity = match cfg.server_batch {
            ServerBatch::Off => 0,
            ServerBatch::Queue | ServerBatch::Clock => cfg.queue,
            ServerBatch::Full => cfg.queue + slots,
        };
        Self {
            fifo: VecDeque::with_capacity(cfg.queue.min(capacity)),
            items: Slab::with_capacity(capacity),
            waiting: 0,
            stats: Counts::default(),
        }
    }

    pub fn live(&self) -> usize {
        self.items.len()
    }
    pub fn len(&self) -> usize {
        self.fifo.len()
    }

    fn append(&mut self, batch: &mut Option<usize>, work: Waiting) {
        let id = *batch.get_or_insert_with(|| {
            let id = self.items.insert(Group::new(work));
            self.fifo.push_back(id);
            self.stats.enqueued += 1;
            self.stats.peak_queued = self.stats.peak_queued.max(self.len());
            self.stats.peak_live = self.stats.peak_live.max(self.live());
            id
        });
        let g = &mut self.items[id];
        debug_assert_eq!(g.conn, work.conn);
        g.gets[g.len] = work;
        g.len += 1;
        self.waiting += 1;
        self.stats.peak_size = self.stats.peak_size.max(g.len);
    }

    fn consume(&mut self, id: usize, n: usize) {
        self.stats.slices += 1;
        let g = &mut self.items[id];
        g.first += n;
        if g.remaining() == 0 {
            assert_eq!(self.fifo.pop_front(), Some(id));
            self.stats.dequeued += 1;
            self.release_if_done(id);
        }
    }

    pub fn activate(&mut self, id: usize) {
        self.items[id].active += 1;
    }

    pub fn retire(&mut self, id: usize) {
        self.items[id].active -= 1;
        self.release_if_done(id);
    }

    fn release_if_done(&mut self, id: usize) {
        let g = &self.items[id];
        if g.remaining() == 0 && g.active == 0 {
            assert!(g.ready_run().is_empty());
            self.items.remove(id);
            self.stats.released += 1;
        }
    }

    // Release only the unscheduled suffix. Already submitted jobs still own
    // the group and connection until the last operation is accounted for.
    pub fn cancel(&mut self, conn: usize, mut abandon: impl FnMut(Waiting)) -> usize {
        let mut canceled = 0;
        self.fifo.retain(|&id| {
            let g = &mut self.items[id];
            if g.conn != conn {
                return true;
            }
            canceled += g.remaining();
            for &work in &g.gets[g.first..g.len] {
                abandon(work);
            }
            g.first = g.len;
            self.stats.canceled += 1;
            if g.active == 0 {
                self.items.remove(id);
                self.stats.released += 1;
            }
            false
        });
        self.waiting -= canceled;
        self.stats.canceled_gets += canceled as u64;
        canceled
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct Room {
    pub shared: Option<usize>,
    pub expected_us: u64,
    pub queue: usize,
    pub stream: usize,
}

#[derive(Default)]
pub(super) struct Incoming {
    id: Option<usize>,
    room: Room,
    left: u8,
}

impl Incoming {
    pub fn has_work(&self) -> bool {
        self.id.is_some()
    }
}

impl Server {
    pub(super) fn room(&self, conn: usize) -> Room {
        let peer = &self.conns[conn];
        let held = peer.outstanding - peer.rejections;
        let (limit, expected_us) = match &self.controller {
            Some(ctrl) => {
                let (cap, mean) = ctrl.bounds();
                (Some(cap), mean)
            }
            None => (self.limit(), 0),
        };
        let shared = limit.map(|cap| {
            let room = cap.saturating_sub(self.get_count());
            if self.cfg.admission.fair_share {
                room.min(cap.div_ceil(self.contenders).saturating_sub(held))
            } else {
                room
            }
        });
        // Leave space for another stream if the controller contracts.
        let stream = if self.controller.is_some() || self.retirement.is_some() {
            self.cfg
                .admission
                .max_outstanding
                .map_or(usize::MAX, |cap| {
                    cap.saturating_sub(1).max(1).saturating_sub(held)
                })
        } else {
            usize::MAX
        };
        Room {
            shared,
            expected_us,
            stream,
            queue: self.cfg.queue - self.queued(),
        }
    }

    pub(super) fn collect(
        &mut self,
        conn: usize,
        req: Request,
        received: &mut Option<u64>,
        incoming: &mut Incoming,
    ) -> Result<()> {
        if incoming.left == 0 {
            if incoming.has_work() {
                self.publish();
            }
            *incoming = Incoming {
                id: None,
                room: self.room(conn),
                left: self.cfg.server_batch_size,
            };
        }
        if let Some(work) = self.screen(conn, req, received, incoming.room)? {
            incoming.left -= 1;
            self.groups.append(&mut incoming.id, work);
            self.record_admission(conn);
            incoming.room.queue -= 1;
            incoming.room.stream -= 1;
            if let Some(left) = &mut incoming.room.shared {
                *left -= 1;
            }
        }
        Ok(())
    }

    pub(super) fn dispatch_groups(&mut self) -> Result<()> {
        let mode = self.cfg.server_batch;
        while let Some(&id) = self.groups.fifo.front() {
            let g = &self.groups.items[id];
            let (first, len) = (g.first, g.len);
            let shared = (mode != ServerBatch::Queue).then(|| self.deadline_time());
            let mut slots = [0; WIDTH];
            let mut count = 0;
            let mut consumed = 0;
            for index in first..len {
                let work = self.groups.items[id].work(index);
                let now = shared.unwrap_or_else(|| self.deadline_time());
                let feasible = now
                    .is_none_or(|t| work.end.dispatch(t, self.cfg.service_us) == Decision::Proceed);
                if feasible && (self.reads + count >= self.cfg.depth || self.free.is_empty()) {
                    break;
                }
                // Account for this GET exactly once across the FIFO -> job
                // handoff, including any drop that publishes a new population.
                self.groups.waiting -= 1;
                consumed += 1;
                let group = (mode == ServerBatch::Full).then_some(id);
                if let Some(slot) = self.lookup(work, now, feasible, group) {
                    if mode == ServerBatch::Queue {
                        self.start_read(slot)?;
                    } else {
                        slots[count] = slot;
                        count += 1;
                    }
                }
            }
            if consumed == 0 {
                break;
            }
            self.groups.consume(id, consumed);
            if count > 0 {
                self.issue_group(&slots[..count])?;
            }
            // If the next member already hit the depth limit, only a
            // pre-read expiry could have freed capacity during this slice.
            if first + consumed < len && (self.reads >= self.cfg.depth || self.free.is_empty()) {
                break;
            }
        }
        Ok(())
    }

    fn issue_group(&mut self, slots: &[usize]) -> Result<()> {
        // Take new time AFTER all index lookups and buffer reservations.
        // Nothing here waits for other groups, socket I/O or a completion.
        let mut reads = [FileRead::default(); WIDTH];
        let mut count = 0;
        let mut expired = [0; WIDTH];
        let mut dropped = 0;
        let now = self.deadline_time();
        for &slot in slots {
            let job = &self.jobs[slot];
            if now.is_some_and(|t| !job.end.can_start(t)) {
                // Retirement can probe a pipe. Do not put that syscall
                // between the common pre-read check and the last SQE.
                expired[dropped] = slot;
                dropped += 1;
                continue;
            }
            reads[count] = FileRead {
                slot,
                offset: job.record.offset,
                len: job.record.len.min(job.pipe.as_ref().unwrap().capacity),
            };
            count += 1;
        }
        if count > 0 {
            self.issue_checked(&reads[..count], now)?;
        }
        self.stats.dropped_dispatch += dropped as u64;
        for &slot in &expired[..dropped] {
            self.retire(slot)?;
        }
        Ok(())
    }

    fn issue_checked(&mut self, reads: &[FileRead], now: Option<u64>) -> Result<()> {
        let count = reads.len();
        self.groups.stats.read_groups += 1;
        self.groups.stats.first_reads += count as u64;
        if self.cfg.server_batch == ServerBatch::Full {
            let start = self.timer();
            self.reads += count;
            self.stats.max_reads = self.stats.max_reads.max(self.reads);
            self.stats.file_reads += count as u64;
            self.ring
                .submit_reads(self.snapshot.data.as_raw_fd(), reads)?;
            self.stats.fill_ns += Self::elapsed(start);
        } else {
            for read in reads {
                self.issue(read.slot, true, false)?;
            }
        }
        if self.cfg.batch_audit {
            let now = now.expect("audit requires deadline checks");
            let after = self.now();
            let stats = &mut self.groups.stats;
            stats.timed_groups += 1;
            stats.max_prepare_us = stats.max_prepare_us.max(after - now);
            stats.possible_late_reads += reads
                .iter()
                .filter(|r| !self.jobs[r.slot].end.can_start(after))
                .count() as u64;
        }
        Ok(())
    }

    // The stream stores one head per ready run. Full mode gathers only
    // siblings that have already completed. A delayed member joins later.
    pub(super) fn ready(&mut self, slot: usize) {
        let job = &self.jobs[slot];
        if let Some(id) = job.group {
            self.groups.stats.ready_gets += 1;
            let g = &mut self.groups.items[id];
            let first = g.head == g.tail;
            g.ready[g.tail] = slot;
            g.tail += 1;
            if !first {
                return;
            }
            self.groups.stats.ready_runs += 1;
        }
        self.conns[job.conn].ready.push_back(slot);
    }

    pub(super) fn ready_run<'a>(&'a self, head: &'a usize) -> &'a [usize] {
        if let Some(id) = self.jobs[*head].group {
            self.groups.items[id].ready_run()
        } else {
            std::slice::from_ref(head)
        }
    }

    pub(super) fn pop_ready(&mut self, conn: usize) -> Option<usize> {
        let q = &mut self.conns[conn].ready;
        let &slot = q.front()?;
        if let Some(id) = self.jobs[slot].group {
            let g = &mut self.groups.items[id];
            assert_eq!(g.ready[g.head], slot);
            g.head += 1;
            if g.head < g.tail {
                q[0] = g.ready[g.head];
                return Some(slot);
            }
        }
        q.pop_front()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    fn config(args: &str) -> Config {
        let cli = crate::Cli::parse_from(
            ["test", "serve", "unused"]
                .into_iter()
                .chain(args.split_whitespace()),
        );
        let crate::Command::Serve(cfg) = cli.command else {
            unreachable!()
        };
        cfg
    }

    #[test]
    fn retirement_preset_matches_the_per_get_fifo_experiment() {
        let cfg = config("--preset retire");
        assert_eq!((cfg.clock, cfg.writes), (Clock::Retire, Writes::Batch));
        assert!(cfg.transfer.buffered_ring_reads() && cfg.no_pipe_probe);
        cfg.transfer
            .check_output(true, true, cfg.no_pipe_probe)
            .unwrap();
        assert_eq!(cfg.server_batch, ServerBatch::Off);
        let a = &cfg.admission;
        assert_eq!(a.target_us, Some(700));
        assert_eq!((a.max_outstanding, cfg.per_connection), (Some(128), 16));
        assert_eq!(admission::Retirement::new(a, 192, false, false).limit(), 32);
        assert!(!a.retire_midpoint && !a.predict_budget && !a.reject_overload);
        assert!(!a.control_trace && !cfg.sample_audit && !cfg.residence_audit);

        let tuned = config(
            "--target-us 175 --preset retire --initial-limit 8 --max-outstanding 64 \
            --retire-midpoint --control-trace --predict-budget",
        );
        let a = &tuned.admission;
        assert_eq!(
            (a.target_us, a.initial_limit, a.max_outstanding),
            (Some(175), Some(8), Some(64))
        );
        assert!(a.retire_midpoint && a.control_trace && a.predict_budget);
        assert!(
            config("--preset retire --retire-midpoint")
                .admission
                .retire_midpoint
        );
        let plain = config("");
        assert_eq!(
            (plain.clock, plain.writes),
            (Clock::Precise, Writes::Single)
        );
        assert_eq!(
            (plain.admission.target_us, plain.admission.max_outstanding),
            (None, None)
        );
    }

    #[test]
    fn reject_unsupported_combinations_before_opening_the_fixture() {
        for opts in [
            "--server-batch full",
            "--server-batch-size 2",
            "--batch-audit",
            "--server-batch clock --clock receive --transfer buffer --write-mode direct --writes batch --read-mode direct",
        ] {
            match Server::new(config(opts)) {
                Ok(_) => panic!("unexpectedly started {opts}"),
                Err(e) => assert!(e.to_string().contains("batch"), "{e}"),
            }
        }
    }

    #[test]
    fn admission_only_requires_feedback_and_forbids_reactor_timers() {
        for opts in [
            "",
            "--target-us 700 --control-us 4000",
            "--target-us 700 --profile",
            "--target-us 700 --trace-ms 1",
            "--target-us 700 --server-batch clock",
            "--target-us 700 --server-batch full --batch-audit",
        ] {
            for mode in ["admission", "hybrid", "retire"] {
                match Server::new(config(&format!("--clock {mode} {opts}"))) {
                    Ok(_) => panic!("unexpectedly started {mode} {opts}"),
                    Err(e) => assert!(e.to_string().contains(mode), "{e}"),
                }
            }
        }
        let invalid = config("--clock retire --target-us 700 --control-us 100000");
        assert!(
            Server::new(invalid)
                .err()
                .unwrap()
                .to_string()
                .contains("--control-us")
        );
    }

    #[test]
    fn releasing_a_partial_group_needs_both_fifo_and_job_ownership_to_end() {
        let cfg = config("--server-batch full");
        let mut q = Groups::new(&cfg, 192);
        let mut id = None;
        for i in 1..=16 {
            q.append(
                &mut id,
                Waiting {
                    conn: 9,
                    arrived: 123,
                    sampled: false,
                    end: Deadline(123 + 10 * i),
                    req: Request {
                        id: i,
                        budget: 10 * i,
                        key: Some(42),
                    },
                },
            );
        }
        let id = id.unwrap();
        assert_eq!((q.len(), q.waiting, q.live()), (1, 16, 1));
        q.waiting -= 1;
        q.activate(id);
        q.consume(id, 1);
        let remaining = &q.items[id];
        let next = remaining.work(remaining.first);
        assert_eq!((next.req.id, next.arrived, next.end.0), (2, 123, 143));
        assert_eq!(q.cancel(3, |_| unreachable!()), 0);
        assert_eq!(q.cancel(9, |_| {}), 15);
        assert_eq!((q.len(), q.waiting, q.live()), (0, 0, 1));
        q.retire(id);
        assert_eq!((q.live(), q.stats.canceled, q.stats.released), (0, 1, 1));
    }
}
