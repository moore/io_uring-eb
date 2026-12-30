// Appended to both copies of the production Runs implementation. Stop as
// soon as the record offset is known, before the value would be read.
use anyhow::ensure;

impl Runs {
    pub(crate) fn replay(
        &mut self,
        io: &mut Reads<Token>,
        stats: &mut Stats,
        jobs: &mut impl Iterator<Item = Job>,
        answers: &mut [u64],
        width: usize,
    ) -> Result<()> {
        for _ in 0..width {
            self.start(jobs.next().unwrap(), io, stats)?;
        }
        while io.pending() != 0 {
            io.flush()?;
            while let Some(cqe) = io.reap()? {
                let Token::Lookup(slot) = cqe.conn else {
                    bail!("unexpected payload")
                };
                if let Some((job, end)) = self.resume(slot, cqe.frame, cqe.result, io, stats)? {
                    ensure!(
                        matches!(end, End::Empty(Status::Miss)),
                        "wrong terminal result"
                    );
                    answers[job.id as usize] = 0;
                }
            }
        }
        for (job, hit) in self.ready.drain(..) {
            ensure!(hit.len == self.file.max_value, "short hit");
            answers[job.id as usize] = hit.offset;
        }
        ensure!(self.drained(), "lookup batch failed to drain");
        Ok(())
    }
}
