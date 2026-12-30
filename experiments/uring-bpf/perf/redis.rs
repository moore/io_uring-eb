//! Optional same-guest reference. This code runs only in the isolated initramfs.
use super::*;
use std::{io::Read, net::TcpStream};

fn info(s: &mut BufReader<TcpStream>) -> Result<String> {
    s.get_mut().write_all(b"INFO all\r\n")?;
    let mut line = String::new();
    s.read_line(&mut line)?;
    let len = line
        .trim()
        .strip_prefix('$')
        .context("INFO header")?
        .parse::<usize>()?;
    let mut data = vec![0; len + 2];
    s.read_exact(&mut data)?;
    Ok(String::from_utf8(data)?)
}

fn field<'a>(info: &'a str, name: &str) -> Result<&'a str> {
    info.lines()
        .find_map(|l| l.strip_prefix(name))
        .with_context(|| format!("missing {name}"))
}

pub(super) fn trial(c: &Case, file: &str) -> Result<Value> {
    ensure!(
        c.tables == 0 && c.bytes == 4096 && c.records == 4096,
        "Redis reference fixture"
    );
    let mut srv = program("/redis-server", SERVER)
        .args([
            "--bind",
            "127.0.0.1",
            "--port",
            "6380",
            "--dir",
            "/tmp",
            "--save",
            "",
            "--appendonly",
            "no",
            "--databases",
            "1",
            "--io-threads",
            "5",
            "--maxclients",
            "4100",
            "--loglevel",
            "warning",
            "--logfile",
            "/tmp/redis.log",
        ])
        .stdout(Stdio::null())
        .spawn()
        .context("Redis startup")?;
    let addr = "127.0.0.1:6380";
    let start = Instant::now();
    let mut s = BufReader::new(loop {
        if let Ok(conn) = TcpStream::connect(addr) {
            break conn;
        }
        ensure!(
            srv.try_wait()?.is_none() && start.elapsed().as_secs() < 8,
            "Redis startup: {:?}",
            fs::read_to_string("/tmp/redis.log")
        );
        sleep(Duration::from_millis(5));
    });
    s.get_ref().set_nodelay(true)?;
    let ready = info(&mut s)?;
    ensure!(
        field(&ready, "process_id:")?.parse::<u32>()? == srv.id(),
        "wrong process"
    );
    let data = fs::read(format!("{file}/records.bin"))?;
    ensure!(
        data.len() == c.records as usize * c.bytes,
        "wrong fixture size"
    );
    for (i, value) in data.chunks_exact(c.bytes).enumerate() {
        let socket = s.get_mut();
        socket.write_all(b"*3\r\n$3\r\nSET\r\n$8\r\n")?;
        socket.write_all(&(i as u64).to_be_bytes())?;
        socket.write_all(b"\r\n$4096\r\n")?;
        socket.write_all(value)?;
        socket.write_all(b"\r\n")?;
        let mut reply = [0; 5];
        s.read_exact(&mut reply)?;
        ensure!(&reply == b"+OK\r\n", "Redis SET failed");
    }
    let mut tasks = vec![srv.id() as i32];
    let task_ids = ids(srv.id())?;
    for i in 1..SERVER.len() {
        let tid = task_ids
            .iter()
            .find(|&&tid| {
                fs::read_to_string(format!("/proc/{tid}/comm"))
                    .is_ok_and(|name| name.trim() == format!("io_thd_{i}"))
            })
            .context("Redis I/O thread")?;
        tasks.push(*tid);
    }
    for (&tid, &cpu) in tasks.iter().zip([2, 0, 4, 6, 8].iter()) {
        pin(tid, &[cpu])?;
    }
    let (rows, cpu) = bench(c, tasks, addr)?;
    let end = info(&mut s)?;
    let count = |k| -> Result<u64> { Ok(field(&end, k)?.parse()?) };
    let gets = field(&end, "cmdstat_get:calls=")?
        .split(',')
        .next()
        .unwrap()
        .parse::<u64>()?;
    let stats = json!({"version":field(&end,"redis_version:")?,"received":gets,
        "hits":count("keyspace_hits:")?,"misses":count("keyspace_misses:")?,
        "used_memory":count("used_memory:")?,"io_threads":5});
    s.get_mut().write_all(b"SHUTDOWN NOSAVE\r\n")?;
    ensure!(srv.wait()?.success(), "Redis shutdown");
    Ok(json!({"config":c,"rows":rows,"cpu":cpu,"server":{"stats":stats}}))
}
