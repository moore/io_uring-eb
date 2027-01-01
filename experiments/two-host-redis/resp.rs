//! The RESP2 subset for pipelined binary GETs. Redis replies have no request
//! ID, so a stream must retain every sent ID (even expired ones) in order.
use std::{
    collections::VecDeque,
    io::{BufRead, Read, Write},
};

use anyhow::{Context, Result, ensure};

use crate::wire::{MAX_BODY, Reply, Status};

/// Build once before connecting, using one line sent over the SSH stdin pipe.
/// Neither the command line nor any benchmark record contains the credential.
pub fn auth_frame(mut input: impl BufRead) -> Result<Vec<u8>> {
    let mut line = String::new();
    input.read_line(&mut line)?;
    let token = line
        .strip_suffix('\n')
        .context("missing Redis credential line")?;
    ensure!(
        token.len() == 64 && token.bytes().all(|c| c.is_ascii_hexdigit()),
        "invalid Redis credential"
    );
    let mut frame = b"*3\r\n$4\r\nAUTH\r\n$5\r\nbench\r\n$64\r\n".to_vec();
    frame.extend_from_slice(token.as_bytes());
    frame.extend_from_slice(b"\r\n");
    Ok(frame)
}

/// Authenticate synchronously before the worker barrier and CPU samples.
pub fn authenticate(stream: &mut (impl Read + Write), frame: &[u8]) -> Result<()> {
    stream.write_all(frame)?;
    let mut status = [0; 5];
    stream.read_exact(&mut status)?;
    ensure!(&status == b"+OK\r\n", "Redis authentication failed");
    Ok(())
}

const PREFIX: &[u8] = b"*2\r\n$3\r\nGET\r\n$8\r\n";
pub const QUERY: usize = PREFIX.len() + 10;

pub fn get(key: u64) -> [u8; QUERY] {
    let mut buf = [0; QUERY];
    buf[..PREFIX.len()].copy_from_slice(PREFIX);
    buf[PREFIX.len()..PREFIX.len() + 8].copy_from_slice(&key.to_be_bytes());
    buf[PREFIX.len() + 8..].copy_from_slice(b"\r\n");
    buf
}

pub fn reply<'a>(bytes: &'a [u8], sent: &mut VecDeque<u64>) -> Result<Option<(Reply<'a>, usize)>> {
    if bytes.is_empty() {
        return Ok(None);
    }
    ensure!(bytes[0] == b'$', "unexpected Redis GET reply");
    let Some(end) = bytes.iter().take(12).position(|&b| b == b'\n') else {
        ensure!(bytes.len() < 12, "overlong RESP prefix");
        return Ok(None);
    };
    ensure!(
        end >= 3 && bytes[end - 1] == b'\r',
        "bad RESP length prefix"
    );
    let raw = &bytes[1..end - 1];
    let start = end + 1;
    let (status, body, used) = if raw == b"-1" {
        (Status::Miss, &bytes[..0], start)
    } else {
        ensure!(raw.iter().all(u8::is_ascii_digit), "invalid RESP length");
        let len: u32 = std::str::from_utf8(raw)?.parse()?;
        ensure!(len <= MAX_BODY, "Redis record exceeds maximum size");
        let stop = start + len as usize;
        if bytes.len() < stop + 2 {
            return Ok(None);
        }
        ensure!(&bytes[stop..stop + 2] == b"\r\n", "bad RESP terminator");
        (Status::Hit, &bytes[start..stop], stop + 2)
    };
    let id = sent.pop_front().context("unsolicited Redis response")?;
    Ok(Some((Reply { id, status, body }, used)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_reads_just_one_validated_line() -> Result<()> {
        let mut input = vec![b'a'; 64];
        input.extend_from_slice(b"\nextra");
        let mut lines = input.as_slice();
        let frame = auth_frame(&mut lines)?;
        assert_eq!(lines, b"extra");
        assert_eq!(
            frame,
            [
                &b"*3\r\n$4\r\nAUTH\r\n$5\r\nbench\r\n$64\r\n"[..],
                &input[..64],
                b"\r\n"
            ]
            .concat()
        );
        assert!(auth_frame(&input[..64]).is_err());
        assert!(auth_frame(&input[1..]).is_err());
        input[0] = b'!';
        assert!(auth_frame(&input[..]).is_err());
        Ok(())
    }

    #[test]
    fn only_ok_authenticates() {
        // Place the simulated reply immediately after the expected write.
        let mut io = std::io::Cursor::new(*b"....+OK\r\n");
        authenticate(&mut io, b"data").unwrap();
        assert_eq!(io.into_inner(), *b"data+OK\r\n");
        for bad in [b"-ERR ".as_slice(), b"+NO\r\n", b"+OK"] {
            let mut io = std::io::Cursor::new(bad.to_vec());
            assert!(authenticate(&mut io, b"").is_err());
        }
    }

    #[test]
    fn binary_key_and_partial_coalesced_replies() -> Result<()> {
        let key = *b"\0\xff\r\nkey!";
        assert_eq!(
            &get(u64::from_be_bytes(key)),
            b"*2\r\n$3\r\nGET\r\n$8\r\n\0\xff\r\nkey!\r\n"
        );
        let part = b"$4\r\n\0\xff\r\n\r\n";
        let mut sent = VecDeque::from([3, 8, 10]);
        for n in 0..part.len() {
            assert!(reply(&part[..n], &mut sent)?.is_none());
            assert_eq!(sent.len(), 3);
        }
        let data = [part.as_slice(), b"$-1\r\n$0\r\n\r\n"].concat();
        let (hit, n) = reply(&data, &mut sent)?.unwrap();
        assert_eq!((hit.id, hit.status, hit.body), (3, Status::Hit, &key[..4]));
        let (miss, m) = reply(&data[n..], &mut sent)?.unwrap();
        assert_eq!((miss.id, miss.status), (8, Status::Miss));
        let (empty, k) = reply(&data[n + m..], &mut sent)?.unwrap();
        assert_eq!(
            (empty.id, empty.status, empty.body.len()),
            (10, Status::Hit, 0)
        );
        assert_eq!(n + m + k, data.len());
        assert!(sent.is_empty());
        Ok(())
    }

    #[test]
    fn invalid_reply_does_not_advance_stream() {
        let mut sent = VecDeque::from([7]);
        for bad in [
            b"-ERR error\r\n".as_slice(),
            b"$-2\r\n",
            b"$99999999\r\n",
            b"$2\r\nxxyy",
            b"$1\n",
        ] {
            assert!(reply(bad, &mut sent).is_err());
            assert_eq!(sent.front(), Some(&7));
        }
        assert!(reply(b"$-1\r\n", &mut VecDeque::new()).is_err());
    }
}
