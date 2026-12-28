//! Each connection reacts independently to its own NAKs.

// Small windows should not probe for more space after every single reply.
const MIN_GROWTH_REPLIES: u64 = 16;

pub(super) struct Window {
    ceiling: u64,
    pub(super) limit: u64,
    sent_through: u64,
    ignore_through: u64,
    good: u64,
    pub(super) naks: u64,
    pub(super) cuts: u64,
    pub(super) increases: u64,
}

impl Window {
    pub(super) fn new(ceiling: u64) -> Self {
        Self {
            ceiling,
            limit: ceiling,
            sent_through: 0,
            ignore_through: 0,
            good: 0,
            naks: 0,
            cuts: 0,
            increases: 0,
        }
    }

    pub(super) fn sent(&mut self, last_id: u64) {
        debug_assert!(last_id > self.sent_through);
        self.sent_through = last_id;
    }

    pub(super) fn nak(&mut self, id: u64) {
        self.naks += 1;
        // IDs increase in send order on this stream. All GETs already on
        // the wire saw the old window, even when replies arrive out of order.
        if id <= self.ignore_through {
            return;
        }
        self.ignore_through = self.sent_through;
        self.good = 0;
        let live = self.limit;
        // Keep some batching headroom. Cut by a quarter (at least one
        // slot) and always permit one GET so recovery remains possible.
        let next = (live - (live / 4).max(1)).max(1);
        self.cuts += u64::from(next < self.limit);
        self.limit = next;
    }

    pub(super) fn success(&mut self, id: u64) {
        if self.limit == self.ceiling || id <= self.ignore_through {
            return;
        }
        self.good += 1;
        if self.good >= self.limit.max(MIN_GROWTH_REPLIES) {
            self.good = 0;
            self.limit += 1;
            self.increases += 1;
        }
    }
}
