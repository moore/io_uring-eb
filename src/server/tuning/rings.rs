//! All service rings are sized before the listener is published.
//! A smaller allocation can fit a constrained kernel memory budget.
use super::{Fixed, Plan, share};
use anyhow::{Context, Result};
use io_uring::IoUring;
use std::io;

fn fit<T>(
    size: &mut usize,
    floor: usize,
    fixed: bool,
    mut allocate: impl FnMut(usize) -> io::Result<T>,
) -> io::Result<T> {
    loop {
        match allocate(*size) {
            Err(e)
                if !fixed
                    && *size > floor
                    && matches!(
                        e.raw_os_error(),
                        Some(libc::ENOMEM | libc::ENOSPC | libc::EAGAIN)
                    ) =>
            {
                *size = (*size / 2).max(floor);
            }
            result => return result,
        }
    }
}

impl Plan {
    pub fn rings(&mut self, fixed: &Fixed) -> Result<(Vec<IoUring>, Vec<Option<IoUring>>)> {
        self.allocate(fixed, IoUring::new)
    }

    fn allocate<R>(
        &mut self,
        fixed: &Fixed,
        mut create: impl FnMut(u32) -> io::Result<R>,
    ) -> Result<(Vec<R>, Vec<Option<R>>)> {
        let requested = self.ring_depth;
        let queries = self.queries;
        let files = fit(
            &mut self.ring_depth,
            queries,
            fixed.depth.is_some(),
            |depth| {
                // An allocation failure drops the partial set before retrying
                // with a smaller global budget. Each ring needs at least one slot.
                (0..queries)
                    .map(|i| create(share(depth, queries, i) as u32))
                    .collect::<io::Result<Vec<_>>>()
            },
        )
        .context("io_uring_setup failed (check kernel and sandbox policy)")?;
        if requested != self.ring_depth {
            self.depth = self.depth.min(self.ring_depth);
            self.fallbacks
                .push("file ring allocation constrained, reduced read depth");
        }
        let requested = self.write_batch;
        let sockets = fit(&mut self.write_batch, 1, self.fixed_batch, |width| {
            // Retry as a set. The previous attempt drops all its rings,
            // so every writer has the same limit and the same send path.
            (0..self.writers)
                .map(|_| (width > 1).then(|| create(width as u32)).transpose())
                .collect::<io::Result<Vec<_>>>()
        })
        .context("create socket send rings")?;
        if requested != self.write_batch {
            if fixed.output_burst.is_none() {
                self.output_burst = crate::server::width::Width::turn(None, self.write_batch)?;
            }
            self.fallbacks
                .push("send ring allocation constrained, reduced send width");
        }
        Ok((files, sockets))
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::config;
    use super::*;

    #[test]
    fn partial_file_sets_drop_before_retry_and_keep_one_slot_each() -> Result<()> {
        use std::rc::Rc;
        let cfg = config(&[
            "--queries",
            "3",
            "--buffers",
            "11",
            "--write-batch",
            "1",
            "--initial-limit",
            "10",
        ]);
        let mut plan = Plan::resolve(&cfg, 100, Default::default())?;
        assert_eq!((plan.depth, plan.ring_depth), (5, 11));
        let live = Rc::new(());
        let mut tried = Vec::new();
        let (files, sockets) = plan.allocate(&cfg.fixed, |size| {
            tried.push(size);
            match tried.len() {
                2 | 4 => return Err(io::Error::from_raw_os_error(libc::ENOMEM)),
                3 | 5 => assert_eq!(Rc::strong_count(&live), 1),
                _ => {}
            }
            Ok(Rc::clone(&live))
        })?;
        assert_eq!(tried, [4, 4, 2, 2, 1, 1, 1]);
        assert_eq!(files.len(), 3);
        assert_eq!(sockets, [None]);
        assert_eq!((plan.depth, plan.ring_depth), (3, 3));
        for id in 0..plan.queries {
            let r = plan.resources(id);
            assert_eq!((r.depth, r.ring_depth), (1, 1));
        }
        Ok(())
    }

    #[test]
    fn limited_memory_updates_the_working_depth_and_every_writer() -> Result<()> {
        for args in [&[][..], &["--output-burst", "32"]] {
            let mut cfg = config(args);
            cfg.fixed.writers = Some(3);
            let mut plan = Plan::resolve(&cfg, crate::wire::HEADER + 64, Default::default())?;
            assert!(plan.depth > 4 && plan.write_batch > 1);
            let mut live = false;
            let mut first_writer = true;
            let (depth, writers) = plan.allocate(&cfg.fixed, |size| {
                if !live && size <= 4 {
                    live = true;
                    return Ok(size);
                }
                // One partial writer set succeeds before the next
                // allocation fails. All writers must end up direct.
                if live && first_writer {
                    first_writer = false;
                    return Ok(size);
                }
                Err(io::Error::from_raw_os_error(libc::ENOMEM))
            })?;
            assert!(!first_writer);
            assert_eq!((depth, plan.depth, plan.ring_depth), (vec![4], 4, 4));
            assert_eq!(writers, [None, None, None]);
            assert_eq!(plan.write_batch, 1);
            assert_eq!(plan.output_burst.limit, cfg.fixed.output_burst.unwrap_or(1));
            assert!(
                plan.fallbacks
                    .iter()
                    .any(|reason| reason.contains("read depth"))
            );
            assert!(
                plan.fallbacks
                    .iter()
                    .any(|reason| reason.contains("send width"))
            );
        }
        Ok(())
    }

    #[test]
    fn retry_resource_errors_but_never_hide_policy_or_override_failures() {
        let mut size = 64;
        let mut tried = Vec::new();
        let got = fit(&mut size, 1, false, |n| {
            tried.push(n);
            if n > 8 {
                Err(io::Error::from_raw_os_error(libc::ENOMEM))
            } else {
                Ok(n)
            }
        })
        .unwrap();
        assert_eq!(tried, [64, 32, 16, 8]);
        assert_eq!((size, got), (8, 8));
        for (fixed, error, end) in [
            (true, libc::ENOMEM, 8),
            (false, libc::EPERM, 8),
            (false, libc::EINVAL, 8),
            (false, libc::ENOSPC, 1),
        ] {
            let mut size = 8;
            let got: io::Result<()> = fit(&mut size, 1, fixed, |_| {
                Err(io::Error::from_raw_os_error(error))
            });
            assert_eq!(got.unwrap_err().raw_os_error(), Some(error));
            assert_eq!(size, end);
        }
    }
}
