//! The writer alone owns the file. Producers submit fixed-size pages, never
//! borrowing the file or a value across a handoff.
use super::{PAGE_BYTES, QUEUE_BYTES};
use parking_lot::{Condvar, Mutex};
use std::collections::VecDeque;
use std::io::{self, Seek, SeekFrom, Write};
use std::sync::Arc;

const SLOTS: usize = QUEUE_BYTES / PAGE_BYTES;
const BACKGROUND_SLOTS: usize = SLOTS / 4;
// At most one page being filled (or waiting to submit) per expiry lane,
// one for apply and one for traversal, regardless of reader thread count.
const MAX_PAGES: usize = SLOTS + super::EXPIRE_LANES + 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Priority {
    Apply,
    Background,
}

#[derive(Debug)]
struct Batch {
    offset: u64,
    bytes: Vec<u8>,
}

#[derive(Debug, Default)]
struct State {
    pending: VecDeque<Batch>,
    free: Vec<Vec<u8>>,
    // Includes the page currently being written. A page is not returned to
    // the pool and its credit is not released until write_all succeeds.
    outstanding: usize,
    allocated: usize,
    end: u64,
    phase: Phase,
}

#[derive(Debug, Default)]
enum Phase {
    #[default]
    Open,
    Draining,
    Aborted(io::Error),
}

impl State {
    fn ensure_open(&self) -> io::Result<()> {
        match self.phase {
            Phase::Open => Ok(()),
            _ => Err(io::Error::other("snapshot output closed")),
        }
    }

    fn reserve(&mut self, len: u64) -> io::Result<u64> {
        let offset = self.end;
        self.end = offset
            .checked_add(len)
            .ok_or_else(|| io::Error::other("snapshot size overflow"))?;
        Ok(offset)
    }
}

#[derive(Debug, Default)]
pub(super) struct Output {
    state: Mutex<State>,
    data: Condvar,
    front_space: Condvar,
    background_space: Condvar,
}

impl Output {
    #[cfg(test)]
    pub(super) fn full(&self) -> bool {
        self.state.lock().outstanding == SLOTS
    }

    /// Allocate lazily. All pages, including staging, in-flight writes and
    /// the recycle pool, come from this one finite allowance per snapshot.
    #[inline]
    pub(super) fn prepare(&self, bytes: &mut Vec<u8>) -> io::Result<()> {
        if bytes.capacity() != 0 {
            return Ok(());
        }
        let mut state = self.state.lock();
        if let Some(page) = state.free.pop() {
            *bytes = page;
        } else {
            if state.allocated >= MAX_PAGES {
                return Err(io::Error::other("snapshot page budget exhausted"));
            }
            state.allocated += 1;
            drop(state);
            bytes
                .try_reserve_exact(PAGE_BYTES)
                .map_err(io::Error::other)?;
        }
        Ok(())
    }

    /// Assign a contiguous range before sending a multi-page record. Pages of
    /// other records can pass between its chunks without corrupting the frame.
    pub(super) fn reserve_frame(&self, size: u64) -> io::Result<u64> {
        let mut state = self.state.lock();
        state.ensure_open()?;
        state.reserve(size)
    }

    /// The caller keeps its single staging page while waiting. Swap in a
    /// recycled page only after admission; never detach a buffer per waiter.
    pub(super) fn submit(
        &self,
        priority: Priority,
        page: &mut Vec<u8>,
        at: Option<u64>,
    ) -> io::Result<()> {
        if page.is_empty() {
            return Ok(());
        }
        if page.capacity() > PAGE_BYTES {
            return Err(io::Error::other("oversized snapshot page"));
        }
        let (limit, space) = match priority {
            Priority::Apply => (SLOTS, &self.front_space),
            Priority::Background => (BACKGROUND_SLOTS, &self.background_space),
        };
        let mut state = self.state.lock();
        space.wait_while(&mut state, |s| {
            matches!(s.phase, Phase::Open) && s.outstanding >= limit
        });
        state.ensure_open()?;
        let offset = match at {
            Some(at) if state.end.saturating_sub(at) >= page.len() as u64 => at,
            Some(_) => return Err(io::Error::other("snapshot page outside reserved extent")),
            None => state.reserve(page.len() as u64)?,
        };
        let bytes = std::mem::take(page);
        if let Some(spare) = state.free.pop() {
            *page = spare;
        }
        state.pending.push_back(Batch { offset, bytes });
        state.outstanding += 1;
        self.data.notify_one();
        Ok(())
    }

    /// The first close wins. Route producer failures through the only
    /// consumer so the builder always receives the original I/O error.
    pub(super) fn close(&self, result: io::Result<()>) {
        let mut state = self.state.lock();
        if matches!(state.phase, Phase::Open) {
            state.phase = match result {
                Ok(()) => Phase::Draining,
                Err(error) => Phase::Aborted(error),
            };
            self.data.notify_one();
            self.front_space.notify_all();
            self.background_space.notify_all();
        }
    }

    pub(super) fn abort(&self) {
        self.close(Err(io::ErrorKind::ConnectionAborted.into()));
    }

    fn next(&self) -> io::Result<Option<Batch>> {
        let mut state = self.state.lock();
        self.data.wait_while(&mut state, |s| {
            matches!(s.phase, Phase::Open) && s.pending.is_empty()
        });
        if let Phase::Aborted(error) = &mut state.phase {
            return Err(std::mem::replace(
                error,
                io::ErrorKind::ConnectionAborted.into(),
            ));
        }
        Ok(state.pending.pop_front())
    }

    fn recycle(&self, mut bytes: Vec<u8>) {
        bytes.clear();
        let mut state = self.state.lock();
        state.free.push(bytes);
        state.outstanding -= 1;
        // Only one apply lane. Wake the background class only when it
        // can actually make progress; one returned page admits one producer.
        self.front_space.notify_one();
        if state.outstanding < BACKGROUND_SLOTS {
            self.background_space.notify_one();
        }
    }
}

/// Created before spawning the writer, so even a failed spawn, file open,
/// write or unwind releases every blocked producer.
pub(super) struct Receiver(pub(super) Arc<Output>);

impl Receiver {
    pub(super) fn write_to(self, writer: &mut (impl Write + Seek)) -> io::Result<()> {
        let start = writer.stream_position()?;
        let absolute = |offset| {
            start
                .checked_add(offset)
                .map(SeekFrom::Start)
                .ok_or_else(|| io::Error::other("snapshot offset overflow"))
        };
        let mut position = 0;
        let mut written = 0u64;
        while let Some(batch) = self.0.next()? {
            if batch.offset != position {
                writer.seek(absolute(batch.offset)?)?;
            }
            writer.write_all(&batch.bytes)?;
            position = batch.offset + batch.bytes.len() as u64;
            written = written
                .checked_add(batch.bytes.len() as u64)
                .ok_or_else(|| io::Error::other("snapshot length overflow"))?;
            self.0.recycle(batch.bytes);
        }
        let end = self.0.state.lock().end;
        if written != end {
            return Err(io::Error::other("incomplete snapshot frame"));
        }
        if position != end {
            writer.seek(absolute(end)?)?;
        }
        Ok(())
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::{Context, Result, anyhow};
    use bytes::Buf;
    use std::sync::{Barrier, mpsc};
    use std::time::Duration;

    #[test]
    fn reserved_frames_are_contiguous_even_when_their_pages_interleave() -> Result<()> {
        let output = Arc::new(Output::default());
        let first = output.reserve_frame(6)?;
        let second = output.reserve_frame(4)?;
        for (offset, data) in [
            (Some(first), "aa"),
            (Some(second), "b"),
            (None, "zz"),
            (Some(second + 1), "bbb"),
            (Some(first + 2), "aaaa"),
        ] {
            output.submit(Priority::Apply, &mut data.as_bytes().to_vec(), offset)?;
        }
        output.close(Ok(()));
        let mut file = io::Cursor::new(vec![0; 3]);
        file.set_position(3);
        Receiver(output).write_to(&mut file)?;
        file.write_all(b"end")?;
        assert_eq!(file.into_inner(), b"\0\0\0aaaaaabbbbzzend");

        let output = Arc::new(Output::default());
        output.reserve_frame(8)?;
        output.close(Ok(()));
        assert!(
            Receiver(output)
                .write_to(&mut io::Cursor::new(Vec::new()))
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn interleaved_producers_deliver_each_batch_once() -> Result<()> {
        const PRODUCERS: u32 = 8;
        const WRITES: u32 = 512;
        let output = Arc::new(Output::default());
        let receiver = Receiver(output.clone());
        let sink = std::thread::spawn(move || -> io::Result<_> {
            let mut writer = io::Cursor::new(Vec::new());
            receiver.write_to(&mut writer)?;
            Ok(writer.into_inner())
        });
        let gate = Barrier::new(PRODUCERS as usize);
        std::thread::scope(|scope| -> Result<()> {
            let mut producers = Vec::new();
            for id in 0..PRODUCERS {
                let gate = &gate;
                let output = &output;
                producers.push(scope.spawn(move || -> io::Result<()> {
                    let mut page = Vec::new();
                    let class = if id == 0 {
                        Priority::Apply
                    } else {
                        Priority::Background
                    };
                    gate.wait();
                    for seq in 0..WRITES {
                        output.prepare(&mut page)?;
                        page.extend_from_slice(&id.to_le_bytes());
                        page.extend_from_slice(&seq.to_le_bytes());
                        output.submit(class, &mut page, None)?;
                    }
                    Ok(())
                }));
            }
            for p in producers {
                p.join().map_err(|_| anyhow!("producer panicked"))??;
            }
            Ok(())
        })?;
        output.close(Ok(()));
        let data = sink.join().map_err(|_| anyhow!("consumer panicked"))??;
        assert_eq!(data.len(), (PRODUCERS * WRITES * 8) as usize);
        let mut next = [0; PRODUCERS as usize];
        for mut frame in data.chunks_exact(8) {
            let id = frame.try_get_u32_le()? as usize;
            let seq = frame.try_get_u32_le()?;
            assert_eq!(next[id], seq);
            next[id] += 1;
        }
        assert_eq!(next, [WRITES; PRODUCERS as usize]);
        assert!(output.submit(Priority::Apply, &mut vec![1], None).is_err());
        Ok(())
    }

    #[test]
    fn admission_counts_staging_and_inflight_and_failure_releases_both_classes() -> Result<()> {
        struct BrokenDisk(mpsc::Sender<()>, mpsc::Receiver<()>);
        impl Write for BrokenDisk {
            fn write(&mut self, data: &[u8]) -> io::Result<usize> {
                assert_eq!(data.len(), PAGE_BYTES);
                self.0.send(()).map_err(io::Error::other)?;
                self.1
                    .recv_timeout(Duration::from_secs(5))
                    .map_err(io::Error::other)?;
                Err(io::Error::other("injected disk failure"))
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        impl Seek for BrokenDisk {
            fn seek(&mut self, _: SeekFrom) -> io::Result<u64> {
                Ok(0)
            }
        }
        let out = Arc::new(Output::default());
        let receiver = Receiver(out.clone());
        let prepare = || -> io::Result<Vec<u8>> {
            let mut page = Vec::new();
            out.prepare(&mut page)?;
            page.resize(PAGE_BYTES, 1);
            Ok(page)
        };
        for _ in 0..BACKGROUND_SLOTS {
            out.submit(Priority::Background, &mut prepare()?, None)?;
        }
        let (entered, ready) = mpsc::channel();
        let (release, paused) = mpsc::channel();
        let writer =
            std::thread::spawn(move || receiver.write_to(&mut BrokenDisk(entered, paused)));
        ready.recv_timeout(Duration::from_secs(5))?;
        assert_eq!(out.state.lock().outstanding, BACKGROUND_SLOTS);
        std::thread::scope(|scope| -> Result<()> {
            let (tx, rx) = mpsc::channel();
            let background = tx.clone();
            let queue = &out;
            let mut bg_page = prepare()?;
            scope.spawn(move || {
                let _ = background.send(queue.submit(Priority::Background, &mut bg_page, None));
            });
            // The blocked scan cannot use Raft's reserved slots.
            for _ in BACKGROUND_SLOTS..SLOTS {
                out.submit(Priority::Apply, &mut prepare()?, None)?;
            }
            let mut front_page = prepare()?;
            scope.spawn(move || {
                let _ = tx.send(queue.submit(Priority::Apply, &mut front_page, None));
            });
            assert!(matches!(
                rx.recv_timeout(Duration::from_millis(50)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ));
            assert_eq!(out.state.lock().outstanding, SLOTS);
            let mut other_lanes = Vec::new();
            for _ in 0..MAX_PAGES - SLOTS - 2 {
                let mut page = Vec::new();
                out.prepare(&mut page)?;
                other_lanes.push(page);
            }
            assert_eq!(out.state.lock().allocated, MAX_PAGES);
            assert!(out.prepare(&mut Vec::new()).is_err());
            release.send(())?;
            for _ in 0..2 {
                assert!(rx.recv_timeout(Duration::from_secs(5))?.is_err());
            }
            Ok(())
        })?;
        assert_eq!(
            writer
                .join()
                .map_err(|_| anyhow!("file writer panicked"))?
                .err()
                .context("broken disk accepted write")?
                .to_string(),
            "injected disk failure"
        );
        Ok(())
    }
}
