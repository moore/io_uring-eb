//! A deliberately small TCP adapter for an embedded LMDB snapshot. One
//! blocking reader per stream, all sharing the server's single CPU affinity.
//! Like Redis, it answers every GET and leaves the deadline to the client.
use std::{
    fs,
    io::{self, BufRead, BufReader, IoSlice, Read, Write},
    net::{TcpListener, TcpStream},
    os::unix::fs::FileExt,
    path::Path,
    thread,
};

use anyhow::{Context, Result, ensure};
use lmdb::{Database, Environment, EnvironmentFlags, Transaction, WriteFlags};

use crate::{
    fixture::Snapshot,
    net::cpu_us,
    wire::{self, Status},
};

pub fn import(fixture: &Path, dir: &Path) -> Result<()> {
    let snapshot = Snapshot::open(fixture)?;
    let count = snapshot.index.len();
    // Allow space for LMDB overflow pages, the B-tree and transaction metadata.
    let size = count
        .checked_mul(8192)
        .and_then(|n| n.checked_add(16 << 20))
        .context("too many records")?;
    let map = size
        .checked_add(snapshot.data.metadata()?.len().try_into()?)
        .context("map too large")?;
    fs::create_dir(dir).context("choose a new LMDB directory")?;
    let env = Environment::new().set_map_size(map).open(dir)?;
    let db = env.open_db(None)?;
    let mut buf = Vec::new();
    let mut keys: Vec<_> = snapshot.index.into_iter().collect();
    keys.sort_unstable_by_key(|&(k, _)| k);
    for batch in keys.chunks(1024) {
        let mut txn = env.begin_rw_txn()?;
        for (key, record) in batch {
            buf.resize(record.len as usize, 0);
            snapshot.data.read_exact_at(&mut buf, record.offset)?;
            txn.put(db, &key.to_be_bytes(), &buf, WriteFlags::APPEND)?;
        }
        txn.commit()?;
    }
    env.sync(true)?;
    ensure!(env.stat()?.entries() == count, "LMDB import count mismatch");
    Ok(())
}

fn send(mut stream: &TcpStream, header: &[u8], body: &[u8]) -> io::Result<()> {
    let mut iov = &mut [IoSlice::new(header), IoSlice::new(body)][..];
    while !iov.is_empty() {
        match stream.write_vectored(iov) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => IoSlice::advance_slices(&mut iov, n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn connection(stream: TcpStream, env: &Environment, db: Database, extra_clocks: u8) -> Result<u64> {
    stream.set_nodelay(true)?;
    let mut input = BufReader::new(&stream);
    let txn = env.begin_ro_txn()?;
    let mut frame = [0; wire::REQUEST + wire::MAX_KEY];
    let mut completed = 0;
    while !input.fill_buf()?.is_empty() {
        input.read_exact(&mut frame[..wire::REQUEST])?;
        let len = u16::from_be_bytes(frame[16..18].try_into()?) as usize;
        ensure!((1..=wire::MAX_KEY).contains(&len), "invalid key length");
        let end = wire::REQUEST + len;
        input.read_exact(&mut frame[wire::REQUEST..end])?;
        let id = u64::from_be_bytes(frame[..8].try_into()?);
        // Same controlled cost as socket-probe. Zero in all normal comparisons.
        for _ in 0..extra_clocks {
            std::hint::black_box(std::time::Instant::now());
        }
        let (status, body) = match txn.get(db, &&frame[wire::REQUEST..end]) {
            Ok(bytes) => (Status::Hit, bytes),
            Err(lmdb::Error::NotFound) => (Status::Miss, &[][..]),
            Err(e) => return Err(e.into()),
        };
        ensure!(body.len() <= wire::MAX_BODY as usize, "oversize LMDB value");
        // The read transaction pins the borrowed value through the last write.
        send(&stream, &wire::header(id, status, body.len() as u32), body)?;
        completed += 1;
    }
    Ok(completed)
}

pub fn serve(dir: &Path, clients: usize, extra_clocks: u8) -> Result<()> {
    ensure!((1..=64).contains(&clients), "use 1..64 LMDB clients");
    let env = Environment::new()
        .set_flags(EnvironmentFlags::READ_ONLY | EnvironmentFlags::NO_READAHEAD)
        .open(dir)?;
    let db = env.open_db(None)?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    println!(
        "{}",
        serde_json::json!({"listen":listener.local_addr()?, "records":env.stat()?.entries()})
    );
    io::stdout().flush()?;
    let completed = thread::scope(|scope| -> Result<u64> {
        let mut workers = Vec::new();
        let env = &env;
        for _ in 0..clients {
            let (stream, _) = listener.accept()?;
            workers.push(scope.spawn(move || connection(stream, env, db, extra_clocks)));
        }
        let mut total = 0;
        for h in workers {
            total += h
                .join()
                .map_err(|_| anyhow::anyhow!("LMDB reader panicked"))??;
        }
        Ok(total)
    })?;
    println!(
        "{}",
        serde_json::json!({"completed":completed,"cpu_us":cpu_us()})
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture;

    #[test]
    fn import_preserves_nonzero_offsets_and_absent_keys() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        for n in [0, 4096] {
            let source = tmp.path().join(format!("db-{n}"));
            let dst = tmp.path().join(format!("lmdb-{n}"));
            fixture::build(&source, 3, n)?;
            import(&source, &dst)?;
            assert!(import(&source, &dst).is_err());
            let env = Environment::new().open(&dst)?;
            let db = env.open_db(None)?;
            let txn = env.begin_ro_txn()?;
            let mut expected = vec![0; n as usize];
            fixture::pattern(2, &mut expected);
            assert_eq!(txn.get(db, &2u64.to_be_bytes())?, expected);
            assert_eq!(txn.get(db, &3u64.to_be_bytes()), Err(lmdb::Error::NotFound));
        }
        Ok(())
    }
}
