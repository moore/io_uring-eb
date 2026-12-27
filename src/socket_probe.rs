//! Loopback-only transport control. This deliberately omits deadline policy
//! and uses blocking writes. Every valid request must receive a response.
use std::{
    io::{self, IoSlice, Read, Write},
    net::{TcpListener, TcpStream},
    os::{fd::AsRawFd, unix::fs::FileExt},
    path::PathBuf,
    thread,
};

use anyhow::{Result, ensure};
use clap::{Args, ValueEnum};

use crate::{
    fixture::Snapshot,
    net::{cpu_us, interest, wait},
    wire::{self, HEADER, Status},
};

#[derive(Args)]
pub struct Config {
    dir: PathBuf,
    #[arg(long)]
    clients: usize,
    #[arg(long, value_enum, default_value = "poll")]
    schedule: Schedule,
    /// Group up to 32 responses from one receive in each writev.
    #[arg(long)]
    batch: bool,
    /// Diagnostic dose of unused monotonic clock reads per GET.
    #[arg(long, default_value_t = 0)]
    extra_clocks: u8,
}

#[derive(Clone, Copy, ValueEnum, PartialEq, Eq)]
enum Schedule {
    /// One blocking reader per connection on the same allowed CPU.
    Threads,
    /// Poll, then read and reply to one connection at a time.
    Poll,
    /// Read all ready connections, then write all their replies.
    Defer,
}

struct Peer<'a> {
    socket: TcpStream,
    input: Vec<u8>,
    ready: Vec<([u8; HEADER], &'a [u8])>,
    reads: u64,
    writes: u64,
    completed: u64,
    extra_clocks: u8,
}

impl<'a> Peer<'a> {
    fn receive(&mut self, snapshot: &Snapshot, data: &'a [u8]) -> Result<bool> {
        let mut buf = [0; 1024];
        let n = self.socket.read(&mut buf)?;
        if n == 0 {
            ensure!(self.input.is_empty(), "incomplete GET");
            return Ok(false);
        }
        self.reads += 1;
        self.input.extend_from_slice(&buf[..n]);
        let mut pos = 0;
        while let Some((req, used)) = wire::request(&self.input[pos..])? {
            for _ in 0..self.extra_clocks {
                std::hint::black_box(std::time::Instant::now());
            }
            let (status, body) = match req.key.and_then(|k| snapshot.index.get(&k)) {
                Some(r) => (Status::Hit, &data[r.offset as usize..][..r.len as usize]),
                None => (Status::Miss, &[][..]),
            };
            self.ready
                .push((wire::header(req.id, status, body.len() as u32), body));
            pos += used;
        }
        self.input.drain(..pos);
        Ok(true)
    }

    fn reply(&mut self, batch: bool) -> Result<()> {
        let mut iov = [IoSlice::new(&[]); 64];
        for group in self.ready.chunks(if batch { 32 } else { 1 }) {
            for (i, (header, bytes)) in group.iter().enumerate() {
                iov[i * 2] = IoSlice::new(header);
                iov[i * 2 + 1] = IoSlice::new(bytes);
            }
            let mut rest = &mut iov[..2 * group.len()];
            while !rest.is_empty() {
                self.writes += 1;
                match self.socket.write_vectored(rest) {
                    Ok(0) => anyhow::bail!("writev made no progress"),
                    Ok(n) => IoSlice::advance_slices(&mut rest, n),
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e.into()),
                }
            }
            self.completed += group.len() as u64;
        }
        self.ready.clear();
        Ok(())
    }
}

pub fn serve(cfg: Config) -> Result<()> {
    ensure!((1..=128).contains(&cfg.clients), "use 1..128 clients");
    let snapshot = Snapshot::open(&cfg.dir)?;
    let mut memory = vec![0; snapshot.data.metadata()?.len().try_into()?];
    snapshot.data.read_exact_at(&mut memory, 0)?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    println!(
        "{}",
        serde_json::json!({"records": snapshot.index.len(),"listen":listener.local_addr()?})
    );
    io::stdout().flush()?;
    let mut peers = Vec::new();
    for _ in 0..cfg.clients {
        let (socket, _) = listener.accept()?;
        socket.set_nodelay(true)?;
        peers.push(Peer {
            socket,
            input: Vec::with_capacity(2048),
            ready: Vec::with_capacity(64),
            reads: 0,
            writes: 0,
            completed: 0,
            extra_clocks: cfg.extra_clocks,
        });
    }
    if cfg.schedule == Schedule::Threads {
        thread::scope(|scope| -> Result<()> {
            let mut handles = Vec::new();
            for p in &mut peers {
                handles.push(scope.spawn(|| -> Result<()> {
                    while p.receive(&snapshot, &memory)? {
                        p.reply(cfg.batch)?;
                    }
                    Ok(())
                }));
            }
            for handle in handles {
                handle
                    .join()
                    .map_err(|_| anyhow::anyhow!("probe worker failed"))??;
            }
            Ok(())
        })?;
    } else {
        let mut fds: Vec<_> = peers
            .iter()
            .map(|p| interest(p.socket.as_raw_fd(), libc::POLLIN))
            .collect();
        while fds.iter().any(|fd| fd.fd >= 0) {
            wait(&mut fds, -1)?;
            for (fd, p) in fds.iter_mut().zip(&mut peers) {
                if fd.revents != 0 {
                    if !p.receive(&snapshot, &memory)? {
                        fd.fd = -1;
                    } else if cfg.schedule == Schedule::Poll {
                        p.reply(cfg.batch)?;
                    }
                }
            }
            if cfg.schedule == Schedule::Defer {
                for p in &mut peers {
                    if !p.ready.is_empty() {
                        p.reply(cfg.batch)?;
                    }
                }
            }
        }
    }
    println!(
        "{}",
        serde_json::json!({"cpu_us":cpu_us(),
        "completed": peers.iter().map(|p|p.completed).sum::<u64>(),
        "recv_calls": peers.iter().map(|p|p.reads).sum::<u64>(),
        "output_calls": peers.iter().map(|p|p.writes).sum::<u64>()})
    );
    Ok(())
}
