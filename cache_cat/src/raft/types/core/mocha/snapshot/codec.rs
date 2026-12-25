//! The on-disk v2 frame is length-prefixed. The common path encodes into
//! one reusable page and patches the prefix there. On overflow the first
//! pass counts the remainder, without growing the buffer. A second pass
//! streams the exact frame into its own file extent.
use super::output::{Output, Priority};
use super::{Entry, MyValue, PAGE_BYTES};
use crate::raft::types::core::value_object::{HashValue, ValueObject};
use bytes::Bytes;
use std::io::{self, Write};

// Leave space for another small record without growing a page.
const TARGET: usize = PAGE_BYTES - 8 * 1024;
const PREFIX: usize = size_of::<u64>();

#[derive(Debug, Default)]
pub(super) struct Page {
    bytes: Vec<u8>,
}

impl Page {
    #[cfg(test)]
    pub(super) fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub(super) fn full(&self) -> bool {
        self.bytes.len() >= TARGET
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.bytes.len()
    }

    pub(super) fn flush(&mut self, output: &Output, priority: Priority) -> io::Result<()> {
        output.submit(priority, &mut self.bytes, None)
    }

    pub(super) fn record(
        &mut self,
        output: &Output,
        priority: Priority,
        db: u16,
        key: &Bytes,
        entry: &Entry<MyValue>,
    ) -> io::Result<()> {
        if self.full() {
            self.flush(output, priority)?;
        }
        output.prepare(&mut self.bytes)?;
        let start = self.bytes.len();
        self.bytes.extend_from_slice(&[0; PREFIX]);
        let mut first = FirstPass {
            bytes: &mut self.bytes,
            overflow: 0,
        };
        payload(&mut first, db, key, entry)?;
        let overflow = first.overflow;
        let len = overflow
            .checked_add((self.bytes.len() - start - PREFIX) as u64)
            .ok_or_else(size_error)?;
        if overflow == 0 {
            self.bytes[start..start + PREFIX].copy_from_slice(&len.to_be_bytes());
            return Ok(());
        }

        // No part of this record has been sent yet. Publish only the complete
        // records preceding it, then reuse this lane's one staging page.
        self.bytes.truncate(start);
        self.flush(output, priority)?;
        let size = len.checked_add(PREFIX as u64).ok_or_else(size_error)?;
        let offset = output.reserve_frame(size)?;
        let mut stream = FrameStream {
            output,
            priority,
            bytes: &mut self.bytes,
            offset,
            remaining: size,
        };
        stream.write_all(&len.to_be_bytes())?;
        payload(&mut stream, db, key, entry)?;
        stream.flush()?;
        if stream.remaining != 0 {
            return Err(size_error());
        }
        Ok(())
    }
}

fn size_error() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "snapshot frame size mismatch")
}

/// Large dense containers can count their remaining bytes by reading
/// lengths alone, avoiding an entire pass of tiny serializer writes.
trait Sink: Write {
    #[inline]
    fn count_sequence(
        &mut self,
        _fixed: usize,
        _sizes: impl Iterator<Item = usize>,
    ) -> io::Result<bool> {
        Ok(false)
    }
}

struct FirstPass<'a> {
    bytes: &'a mut Vec<u8>,
    overflow: u64,
}

impl Sink for FirstPass<'_> {
    #[inline]
    fn count_sequence(
        &mut self,
        fixed: usize,
        mut sizes: impl Iterator<Item = usize>,
    ) -> io::Result<bool> {
        if self.overflow == 0 && fixed <= PAGE_BYTES - self.bytes.len() {
            return Ok(false);
        }
        let start = self
            .overflow
            .checked_add(fixed as u64)
            .ok_or_else(size_error)?;
        self.overflow = sizes
            .try_fold(start, |n, size| n.checked_add(size as u64))
            .ok_or_else(size_error)?;
        Ok(true)
    }
}

impl Write for FirstPass<'_> {
    #[inline]
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.write_all(data)?;
        Ok(data.len())
    }

    #[inline]
    fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        if self.overflow == 0 && data.len() <= PAGE_BYTES - self.bytes.len() {
            self.bytes.extend_from_slice(data);
        } else {
            self.overflow = self
                .overflow
                .checked_add(data.len() as u64)
                .ok_or_else(size_error)?;
        }
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct FrameStream<'a> {
    output: &'a Output,
    priority: Priority,
    bytes: &'a mut Vec<u8>,
    offset: u64,
    remaining: u64,
}

impl Sink for FrameStream<'_> {}

impl Write for FrameStream<'_> {
    #[inline]
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if self.bytes.len() == PAGE_BYTES {
            self.flush()?;
        }
        self.output.prepare(self.bytes)?;
        let n = data.len().min(PAGE_BYTES - self.bytes.len());
        self.bytes.extend_from_slice(&data[..n]);
        Ok(n)
    }

    #[inline]
    fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        // Most calls encode a scalar or a short member. Charge the frame
        // once per submitted page rather than once for every tiny write.
        if data.len() <= self.bytes.capacity().min(PAGE_BYTES) - self.bytes.len() {
            self.bytes.extend_from_slice(data);
            return Ok(());
        }
        self.write_chunks(data)
    }

    fn flush(&mut self) -> io::Result<()> {
        let len = self.bytes.len() as u64;
        self.remaining = self.remaining.checked_sub(len).ok_or_else(size_error)?;
        self.output
            .submit(self.priority, self.bytes, Some(self.offset))?;
        self.offset += len;
        Ok(())
    }
}

impl FrameStream<'_> {
    #[inline(never)]
    fn write_chunks(&mut self, mut data: &[u8]) -> io::Result<()> {
        while !data.is_empty() {
            let n = self.write(data)?;
            data = &data[n..];
        }
        Ok(())
    }
}

// Match the shared bincode2 schema. Dense containers keep their exact order
// and use direct byte writes. The format is checked byte-for-byte in tests.
fn payload(out: &mut impl Sink, db: u16, key: &Bytes, entry: &Entry<MyValue>) -> io::Result<()> {
    const LIST: u32 = 2;
    const HASH: u32 = 3;
    const HASH_STR: u32 = 0;
    const HASH_INT: u32 = 1;
    let header = (db, key, entry.expire_at.get());
    match &entry.value.data {
        ValueObject::List(list) => {
            bincode2::serialize_into(&mut *out, &header).map_err(io::Error::other)?;
            let list = list.lock();
            out.write_all(&LIST.to_le_bytes())?;
            out.write_all(&(list.len() as u64).to_le_bytes())?;
            if out.count_sequence(list.len() * 8, list.iter().map(Bytes::len))? {
                return Ok(());
            }
            for item in list.iter() {
                put_bytes(out, item)?;
            }
        }
        ValueObject::Hash(map) => {
            bincode2::serialize_into(&mut *out, &header).map_err(io::Error::other)?;
            let map = map.lock();
            out.write_all(&HASH.to_le_bytes())?;
            out.write_all(&(map.len() as u64).to_le_bytes())?;
            // Field length (8), enum tag (4), then either an i64 or
            // another length (8). Count just the variable bytes on top.
            let sizes = map.iter().map(|(field, value)| {
                field.len()
                    + match value {
                        HashValue::Str(bytes) => bytes.len(),
                        HashValue::Int(_) => 0,
                    }
            });
            if out.count_sequence(map.len() * 20, sizes)? {
                return Ok(());
            }
            for (field, value) in map.iter() {
                put_bytes(out, field)?;
                match value {
                    HashValue::Str(bytes) => {
                        out.write_all(&HASH_STR.to_le_bytes())?;
                        put_bytes(out, bytes)?;
                    }
                    HashValue::Int(n) => {
                        out.write_all(&HASH_INT.to_le_bytes())?;
                        out.write_all(&n.to_le_bytes())?;
                    }
                }
            }
        }
        _ => bincode2::serialize_into(out, &(header, &entry.value)).map_err(io::Error::other)?,
    }
    Ok(())
}

#[inline]
fn put_bytes(out: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    out.write_all(&(bytes.len() as u64).to_le_bytes())?;
    out.write_all(bytes)
}
