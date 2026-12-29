//! Estimate the warm lookup and data-copy cost without touching any
//! production records. A synchronous positional read on an anonymous
//! file avoids measuring an io-wq context switch for every sample.
use super::median_cost;
use crate::{
    fixture::Record,
    wire::{self, HEADER, Status},
};
use rustix::fs::{MemfdFlags, memfd_create};
use std::{
    collections::HashMap,
    fs::File,
    io::{self, Write},
    os::unix::fs::FileExt,
    time::Instant,
};

pub(super) fn measure(frame_bytes: usize, end: Instant) -> io::Result<u64> {
    if Instant::now() >= end {
        return Err(io::ErrorKind::TimedOut.into());
    }
    let size = (frame_bytes - HEADER).min(8192);
    let mut file = File::from(memfd_create("kv-calibration", MemfdFlags::CLOEXEC)?);
    file.write_all(&vec![1; size])?;
    let index = HashMap::from([(
        1u64,
        Record {
            len: size as u32,
            offset: 0,
        },
    )]);
    let mut frame = vec![0; size + HEADER];
    median_cost(end, || {
        let record = index[&std::hint::black_box(1u64)];
        frame[..HEADER].copy_from_slice(&wire::header(1, Status::Hit, record.len));
        file.read_exact_at(&mut frame[HEADER..], record.offset)?;
        std::hint::black_box(&frame);
        Ok(())
    })
}
