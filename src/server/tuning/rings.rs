//! All service rings are sized before the listener is published.
//! A smaller allocation can fit a constrained kernel memory budget.
use super::{Fixed, Plan};
use anyhow::{Context, Result};
use io_uring::IoUring;
use std::io;

fn fit<T>(
    size: &mut usize,
    fixed: bool,
    mut allocate: impl FnMut(usize) -> io::Result<T>,
) -> io::Result<T> {
    loop {
        match allocate(*size) {
            Err(e)
                if !fixed
                    && *size > 1
                    && matches!(
                        e.raw_os_error(),
                        Some(libc::ENOMEM | libc::ENOSPC | libc::EAGAIN)
                    ) =>
            {
                *size /= 2;
            }
            result => return result,
        }
    }
}

impl Plan {
    pub fn rings(&mut self, fixed: &Fixed) -> Result<(IoUring, Vec<Option<IoUring>>)> {
        self.allocate(fixed, IoUring::new)
    }

    fn allocate<R>(
        &mut self,
        fixed: &Fixed,
        mut create: impl FnMut(u32) -> io::Result<R>,
    ) -> Result<(R, Vec<Option<R>>)> {
        let requested = self.ring_depth;
        let file = fit(&mut self.ring_depth, fixed.depth.is_some(), |depth| {
            create(depth as u32)
        })
        .context("io_uring_setup failed (check kernel and sandbox policy)")?;
        if requested != self.ring_depth {
            self.depth = self.depth.min(self.ring_depth);
            self.fallbacks
                .push("file ring allocation constrained, reduced read depth");
        }
        let requested = self.write_batch;
        let sockets = fit(&mut self.write_batch, self.fixed_batch, |width| {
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
        Ok((file, sockets))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limited_memory_updates_the_working_depth_and_every_writer() -> Result<()> {
        use crate::{Cli, Command};
        use clap::Parser;
        for args in [&[][..], &["--output-burst", "32"]] {
            let cli = Cli::try_parse_from(
                ["test", "serve", "snapshot", "--writers", "3"]
                    .into_iter()
                    .chain(args.iter().copied()),
            )?;
            let Command::Serve(cfg) = cli.command else {
                unreachable!()
            };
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
            assert_eq!((depth, plan.depth, plan.ring_depth), (4, 4, 4));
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
        let got = fit(&mut size, false, |n| {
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
            let got: io::Result<()> = fit(&mut size, fixed, |_| {
                Err(io::Error::from_raw_os_error(error))
            });
            assert_eq!(got.unwrap_err().raw_os_error(), Some(error));
            assert_eq!(size, end);
        }
    }
}
