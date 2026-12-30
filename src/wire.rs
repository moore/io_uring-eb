use anyhow::{Result, ensure};

pub const MAX_KEY: usize = lsm_reader::KEY_LIMIT;
pub const MAX_BODY: u32 = lsm_reader::VALUE_LIMIT;
pub const REQUEST: usize = 18;
pub const HEADER: usize = 13;
pub const QUERY: usize = REQUEST + 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Status {
    Hit = 0,
    Miss = 1,
}

#[derive(Debug, Clone, Copy)]
pub struct Request {
    pub id: u64,
    pub budget: u64,
    // Numeric fast path. Other keys stay in the receive buffer until admission.
    pub key: Option<u64>,
}

pub fn query(id: u64, budget: u64, key: u64) -> [u8; QUERY] {
    let mut bytes = [0; QUERY];
    bytes[..8].copy_from_slice(&id.to_be_bytes());
    bytes[8..16].copy_from_slice(&budget.to_be_bytes());
    bytes[16..18].copy_from_slice(&8u16.to_be_bytes());
    bytes[18..].copy_from_slice(&key.to_be_bytes());
    bytes
}

pub fn binary_query(id: u64, budget: u64, key: &[u8]) -> Result<Vec<u8>> {
    ensure!(
        (1..=MAX_KEY).contains(&key.len()),
        "key must have 1..={MAX_KEY} bytes"
    );
    let mut bytes = Vec::with_capacity(REQUEST + key.len());
    bytes.extend_from_slice(&id.to_be_bytes());
    bytes.extend_from_slice(&budget.to_be_bytes());
    bytes.extend_from_slice(&(key.len() as u16).to_be_bytes());
    bytes.extend_from_slice(key);
    Ok(bytes)
}

pub fn request(bytes: &[u8]) -> Result<Option<(Request, usize)>> {
    if bytes.len() < REQUEST {
        return Ok(None);
    }
    let len = u16::from_be_bytes(bytes[16..18].try_into()?) as usize;
    ensure!((1..=MAX_KEY).contains(&len), "invalid key length {len}");
    let end = REQUEST + len;
    if bytes.len() < end {
        return Ok(None);
    }
    Ok(Some((
        Request {
            id: u64::from_be_bytes(bytes[..8].try_into()?),
            budget: u64::from_be_bytes(bytes[8..16].try_into()?),
            key: bytes[18..end].try_into().ok().map(u64::from_be_bytes),
        },
        end,
    )))
}

pub fn header(id: u64, status: Status, len: u32) -> [u8; HEADER] {
    let mut bytes = [0; HEADER];
    bytes[..8].copy_from_slice(&id.to_be_bytes());
    bytes[8] = status as u8;
    bytes[9..].copy_from_slice(&len.to_be_bytes());
    bytes
}

#[derive(Debug)]
pub struct Reply<'a> {
    pub id: u64,
    pub status: Status,
    pub body: &'a [u8],
}

pub fn reply(bytes: &[u8]) -> Result<Option<Reply<'_>>> {
    if bytes.len() < HEADER {
        return Ok(None);
    }
    let status = match bytes[8] {
        0 => Status::Hit,
        1 => Status::Miss,
        code => anyhow::bail!("bad status {code}"),
    };
    let len = u32::from_be_bytes(bytes[9..13].try_into()?);
    ensure!(
        len <= MAX_BODY && (len == 0 || status == Status::Hit),
        "bad response length {len}"
    );
    let end = HEADER + len as usize;
    if bytes.len() < end {
        return Ok(None);
    }
    Ok(Some(Reply {
        id: u64::from_be_bytes(bytes[..8].try_into()?),
        status,
        body: &bytes[HEADER..end],
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_and_coalesced_frames() -> Result<()> {
        let two = [query(7, 1200, 99), query(8, 0, 2)].concat();
        for end in 0..QUERY {
            assert!(request(&two[..end])?.is_none());
        }
        let (first, consumed) = request(&two)?.unwrap();
        assert_eq!((first.id, first.budget, first.key), (7, 1200, Some(99)));
        assert_eq!(request(&two[consumed..])?.unwrap().0.id, 8);
        let mut data = header(5, Status::Hit, 3).to_vec();
        data.extend([1, 2, 3]);
        data.extend(header(7, Status::Miss, 0));
        for end in 0..HEADER + 3 {
            assert!(reply(&data[..end])?.is_none());
        }
        assert_eq!(reply(&data)?.unwrap().body, &[1, 2, 3]);
        assert_eq!(reply(&data[HEADER + 3..])?.unwrap().id, 7);
        for status in [Status::Hit, Status::Miss] {
            assert_eq!(reply(&header(9, status, 0))?.unwrap().status, status);
        }
        Ok(())
    }

    #[test]
    fn reject_unknown_status_even_when_body_is_empty() {
        let mut frame = header(1, Status::Miss, 0);
        frame[8] = 2;
        assert!(reply(&frame).is_err());
    }

    #[test]
    fn reject_invalid_lengths_before_waiting_for_payload() {
        assert!(request(&[0; REQUEST]).is_err());
        assert!(request(&[255; REQUEST]).is_err());
        assert!(reply(&header(1, Status::Miss, 4)).is_err());
        assert!(reply(&header(1, Status::Hit, MAX_BODY + 1)).is_err());
        assert!(reply(&[255; HEADER]).is_err());
    }
}
