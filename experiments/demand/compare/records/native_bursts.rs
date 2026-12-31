//! Native burst driver. Reads replies as they arrive, even while the other
//! core is still sending the rest of the group. No server instrumentation.
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::{self, BufRead, Read, Write},
    net::TcpStream,
    os::fd::AsRawFd,
    sync::mpsc::{Receiver, SyncSender, sync_channel},
    thread,
    time::{Duration, Instant},
};

const PAGE: usize = 4096;
const TABLE: usize = 33 + 8192 + 32;
const SIZE: usize = (1 + 8 * TABLE) * PAGE;
const FRAME: usize = 13 + PAGE;

// Same deterministic value oracle as src/fixture.rs. The build includes
// only that function. Validation never reads the snapshot contents.
include!("pattern.inc");

fn pin(cpu: usize) -> Result<()> {
    // SAFETY: local initialized mask for the calling thread only.
    unsafe {
        let mut set = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        if libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set) != 0 {
            return Err(io::Error::last_os_error().into());
        }
    }
    Ok(())
}

struct Cache(*mut libc::c_void);

impl Cache {
    fn open(path: &str) -> Result<Self> {
        let db = File::open(path)?;
        ensure!(db.metadata()?.len() == SIZE as u64);
        // SAFETY: private observer, never dereferenced. Only mincore uses its addresses.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                SIZE,
                libc::PROT_NONE,
                libc::MAP_PRIVATE,
                db.as_raw_fd(),
                0,
            )
        };
        ensure!(ptr != libc::MAP_FAILED);
        Ok(Self(ptr))
    }

    fn resident(&self, key: u64) -> Result<u8> {
        ensure!(key < 65536);
        let k = key as usize;
        let page = 1 + k % 8 * TABLE + 33 + (k / 8) * (PAGE + 16) / PAGE;
        let mut bits = [0; 2];
        // SAFETY: each record covers two pages within the observed snapshot.
        if unsafe { libc::mincore(self.0.add(page * PAGE), 2 * PAGE, bits.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error().into());
        }
        Ok((bits[0] & 1) + (bits[1] & 1))
    }
}

impl Drop for Cache {
    fn drop(&mut self) {
        // SAFETY: the observer owns the entire mapping.
        unsafe { libc::munmap(self.0, SIZE) };
    }
}

#[derive(Debug)]
struct Job {
    first_id: u64,
    keys: Vec<u64>,
}

fn receive(
    mut sockets: Vec<TcpStream>,
    epoch: Instant,
    jobs: Receiver<Job>,
    ready: SyncSender<()>,
    finished: SyncSender<Vec<u64>>,
) -> Result<()> {
    pin(12)?;
    let mut expected = [0; PAGE];
    let mut frames = vec![[0; FRAME]; sockets.len()];
    while let Ok(group) = jobs.recv() {
        let n = group.keys.len();
        let mut end = vec![0; n];
        let mut got = vec![0; n];
        let mut events: Vec<_> = sockets[..n]
            .iter()
            .map(|s| libc::pollfd {
                fd: s.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            })
            .collect();
        ready.send(())?;
        let mut remaining = n;
        while remaining != 0 {
            // SAFETY: the vector owns n initialized poll descriptors.
            ensure!(
                unsafe { libc::poll(events.as_mut_ptr(), n as _, 3000) } > 0,
                "reply timeout"
            );
            for (i, e) in events.iter_mut().enumerate() {
                if e.revents == 0 {
                    continue;
                }
                let m = sockets[i].read(&mut frames[i][got[i]..])?;
                ensure!(m > 0, "unexpected EOF");
                got[i] += m;
                if got[i] == FRAME {
                    end[i] = epoch.elapsed().as_nanos() as u64;
                    remaining -= 1;
                    e.fd = -1;
                }
            }
        }
        // Check every byte, including late answers, after all completion timestamps.
        for (i, &key) in group.keys.iter().enumerate() {
            let f = &frames[i];
            ensure!(f[..8] == (group.first_id + i as u64).to_be_bytes());
            ensure!(f[8] == 0 && f[9..13] == (PAGE as u32).to_be_bytes());
            pattern(key, &mut expected);
            ensure!(f[13..] == expected);
        }
        finished.send(end)?;
    }
    Ok(())
}

fn encode(id: u64, key: u64) -> [u8; 26] {
    let mut q = [0; 26];
    q[..8].copy_from_slice(&id.to_be_bytes());
    q[8..16].copy_from_slice(&2000u64.to_be_bytes());
    q[16..18].copy_from_slice(&8u16.to_be_bytes());
    q[18..].copy_from_slice(&key.to_be_bytes());
    q
}

#[derive(Deserialize)]
struct Pass {
    keys: Vec<u64>,
    gap_ns: u64,
}

#[derive(Serialize, Default)]
struct Times {
    resident: Vec<u8>,
    issued: Vec<u64>,
    ns: Vec<u64>,
}

fn main() -> Result<()> {
    let args = std::env::args().collect::<Vec<_>>();
    ensure!(args.len() == 4 && args[1].starts_with("127.0.0.1:"));
    let width = args[2].parse::<usize>()?;
    ensure!((1..=32).contains(&width));
    let observer = Cache::open(&args[3])?;
    let mut sockets = Vec::new();
    let mut readers = Vec::new();
    for _ in 0..width {
        let s = TcpStream::connect(&args[1])?;
        s.set_nodelay(true)?;
        s.set_write_timeout(Some(Duration::from_secs(3)))?;
        s.set_read_timeout(Some(Duration::from_secs(3)))?;
        readers.push(s.try_clone()?);
        sockets.push(s);
    }
    let (tx, jobs) = sync_channel(0);
    let (ready, rx) = sync_channel(0);
    let (finished, done) = sync_channel(0);
    let epoch = Instant::now();
    let thread = thread::spawn(move || receive(readers, epoch, jobs, ready, finished));
    pin(10)?;
    let mut first_id = 1;
    for line in io::stdin().lock().lines() {
        let pass: Pass = serde_json::from_str(&line?)?;
        ensure!(pass.gap_ns == 0 || (width == 2 && pass.gap_ns <= 1_000_000));
        let mut result = Times::default();
        for keys in pass.keys.chunks(width) {
            let mut requests = Vec::new();
            for (i, &key) in keys.iter().enumerate() {
                result.resident.push(observer.resident(key)?);
                requests.push(encode(first_id + i as u64, key));
            }
            let mut starts = Vec::with_capacity(keys.len());
            tx.send(Job {
                first_id,
                keys: keys.to_vec(),
            })
            .context("start group")?;
            rx.recv()?;
            for (i, frame) in requests.iter().enumerate() {
                if i == 1 && pass.gap_ns > 0 {
                    while (epoch.elapsed().as_nanos() as u64) < starts[0] + pass.gap_ns {
                        std::hint::spin_loop();
                    }
                }
                starts.push(epoch.elapsed().as_nanos() as u64);
                sockets[i].write_all(frame)?;
            }
            let ends = done.recv()?;
            for (i, end) in ends.into_iter().enumerate() {
                ensure!(end > starts[i]);
                result.issued.push(starts[i] - starts[0]);
                result.ns.push(end - starts[i]);
            }
            first_id += keys.len() as u64;
        }
        println!("{}", serde_json::to_string(&result)?);
        io::stdout().flush()?;
    }
    drop(tx);
    thread.join().expect("reply reader panicked")
}
