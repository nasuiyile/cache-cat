//! A snapshot captures the state before a Raft batch. Traversal, apply and
//! expiration all claim the same physical entry before reading its payload.
mod codec;
mod output;

use self::codec::Page;
use self::output::{Output, Priority, Receiver};
use super::core::{MyCache, MyValue};
use crate::mocha::{Entry, EntrySnapshot, ExpirySubscription, Mocha};
use bytes::Bytes;
use parking_lot::{Condvar, Mutex};
use std::fs::File;
use std::io::{self, Read, Seek, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::AsyncWrite;
use tokio::sync::oneshot;

type Database = Mocha<Bytes, MyValue>;
static NEXT_EPOCH: AtomicU64 = AtomicU64::new(1);
const PAGE_BYTES: usize = 128 * 1024;
const QUEUE_BYTES: usize = 4 * 1024 * 1024;
const EXPIRE_LANES: usize = 8;

// Mark only the entry being encoded. In particular, a large value blocked
// on output does not hold a stripe shared with unrelated keys.
const BUSY: u64 = u64::MAX;
const WAITING: u64 = BUSY - 1;

/// Shared only by producers. The builder owns the writer and the subscriptions.
pub struct SnapshotCapture {
    epoch: u64,
    clock: u64,
    wait: Mutex<()>,
    saved: Condvar,
    apply: Mutex<Page>,
    expiry: [Mutex<Page>; EXPIRE_LANES],
    output: Arc<Output>,
}

/// Keep the entry pinned until its complete old image belongs to the
/// capture. On unwind the build must fail and all contenders must wake.
struct Claim<'a> {
    state: &'a SnapshotCapture,
    mark: &'a AtomicU64,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.state.output.abort();
        }
        if self.mark.swap(self.state.epoch, Ordering::Release) == WAITING {
            let _lock = self.state.wait.lock();
            self.state.saved.notify_all();
        }
    }
}

impl SnapshotCapture {
    fn claim<'a>(&'a self, entry: &'a Entry<MyValue>) -> Option<Claim<'a>> {
        let mark = &entry.captured;
        if entry.expire_at.get().is_some_and(|at| at <= self.clock) {
            return None;
        }
        let mut old = mark.load(Ordering::Acquire);
        loop {
            if old == self.epoch {
                return None;
            }
            if old == BUSY || old == WAITING {
                // Set WAITING under the same lock that the owner takes to
                // notify. The owner never holds this lock while encoding.
                let mut guard = self.wait.lock();
                // The claim may have completed between the load and locking.
                if let Err(current) =
                    mark.compare_exchange(BUSY, WAITING, Ordering::AcqRel, Ordering::Acquire)
                    && current != WAITING
                {
                    old = current;
                    continue;
                }
                while mark.load(Ordering::Acquire) == WAITING {
                    self.saved.wait(&mut guard);
                }
                return None;
            }
            match mark.compare_exchange(old, BUSY, Ordering::Acquire, Ordering::Acquire) {
                Ok(_) => return Some(Claim { state: self, mark }),
                Err(new) => old = new,
            }
        }
    }

    fn preserve(&self, db: u16, key: &Bytes, entry: &Entry<MyValue>, priority: Priority) {
        let Some(_claim) = self.claim(entry) else {
            return;
        };
        // Exactly one staging page per lane, even if many readers expire
        // keys simultaneously. No buffer is detached while waiting for credit.
        let lane = match priority {
            Priority::Apply => &self.apply,
            Priority::Background => {
                let index = (std::ptr::from_ref(entry) as usize >> 6) % EXPIRE_LANES;
                &self.expiry[index]
            }
        };
        let result = lane.lock().record(&self.output, priority, db, key, entry);
        if let Err(error) = result {
            // Report to the builder only. Never roll back a committed command.
            self.output.close(Err(error));
        }
    }

    fn scan_page(
        &self,
        db: u16,
        cache: &Database,
        cursor: &mut crate::mocha::map::SnapshotCursor,
        page: &mut Page,
    ) -> io::Result<bool> {
        let mut result = Ok(());
        let more = cache.snapshot_page(cursor, 512, |key, entry| {
            if let Some(_claim) = self.claim(entry) {
                result = page.record(&self.output, Priority::Background, db, key, entry);
            }
            result.is_ok() && !page.full()
        });
        result.map(|()| more)
    }

    fn flush_lanes(&self) -> io::Result<()> {
        self.apply.lock().flush(&self.output, Priority::Apply)?;
        for lane in &self.expiry {
            lane.lock().flush(&self.output, Priority::Background)?;
        }
        Ok(())
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }

    #[cfg(test)]
    pub(crate) fn pending_bytes(&self) -> usize {
        self.apply.lock().len()
            + self
                .expiry
                .iter()
                .map(|lane| lane.lock().len())
                .sum::<usize>()
    }

    pub(crate) fn get_for_write(
        &self,
        db: u16,
        cache: &Database,
        key: &Bytes,
    ) -> Option<EntrySnapshot<MyValue>> {
        cache.get_for_update(key, |key, entry| {
            self.preserve(db, key, entry, Priority::Apply)
        })
    }

    pub(crate) fn preserve_key(&self, db: u16, cache: &Database, key: &Bytes) {
        cache.visit_key(key, |key, entry| {
            self.preserve(db, key, entry, Priority::Apply)
        });
    }

    pub(crate) fn preserve_db(&self, db: u16, cache: &Database) {
        let mut cursor = Default::default();
        while cache.snapshot_page(&mut cursor, 256, |key, entry| {
            self.preserve(db, key, entry, Priority::Apply);
            true
        }) {}
    }
}

impl std::fmt::Debug for SnapshotCapture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotCapture")
            .field("epoch", &self.epoch())
            .field("clock", &self.clock)
            .finish_non_exhaustive()
    }
}

/// Single owner of a build. Only the capture is shared with apply and scan.
pub struct SnapshotBuild<T = File> {
    pub(crate) capture: Arc<SnapshotCapture>,
    subscriptions: Vec<ExpirySubscription<Bytes, MyValue>>,
    writer: oneshot::Receiver<io::Result<T>>,
}

impl<T> SnapshotBuild<T> {
    pub fn capture(&self) -> &SnapshotCapture {
        &self.capture
    }

    /// Synchronously join expiry callbacks while apply is excluded. The
    /// returned future flushes partial pages only after the caller releases
    /// the Raft metadata lock. Consuming the build prevents a second finish.
    pub(crate) fn finish(mut self, scanned: io::Result<()>) -> impl Future<Output = io::Result<T>> {
        self.subscriptions.clear();
        async move {
            let result = scanned.and_then(|()| self.capture.flush_lanes());
            self.capture.output.close(result);
            // Even a failed scan must wait for the writer to release its file.
            (&mut self.writer).await.map_err(io::Error::other)?
        }
    }
}

impl<T> Drop for SnapshotBuild<T> {
    fn drop(&mut self) {
        // Unblock producers before dropping any live subscriptions.
        self.capture.output.abort();
    }
}

/// The file thread writes the same body for Raft and standalone snapshots.
pub(crate) struct SnapshotBody {
    databases: u16,
    receiver: Receiver,
}

impl SnapshotBody {
    pub(crate) fn write_to(self, file: &mut File) -> io::Result<()> {
        file.write_all(&self.databases.to_be_bytes())?;
        self.receiver.write_to(file)?;
        file.write_all(&0u64.to_be_bytes())
    }
}

impl MyCache {
    /// Standalone callers attach an AsyncWrite after starting capture. Use an
    /// anonymous seekable body so early writes have the same bounded consumer.
    /// Raft supplies the publication file directly and needs no second copy.
    pub fn begin_snapshot(&self) -> io::Result<SnapshotBuild> {
        self.begin_capture(|body| {
            let mut file = tempfile::tempfile()?;
            body.write_to(&mut file)?;
            file.rewind()?;
            Ok(file)
        })
    }

    pub(crate) fn begin_capture<T: Send + 'static>(
        &self,
        write: impl FnOnce(SnapshotBody) -> io::Result<T> + Send + 'static,
    ) -> io::Result<SnapshotBuild<T>> {
        let epoch = NEXT_EPOCH
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < WAITING).then_some(n + 1)
            })
            .map_err(|_| io::Error::other("snapshot epoch exhausted"))?;
        let state = Arc::new(SnapshotCapture {
            epoch,
            clock: self.get_write_clock(),
            output: Arc::default(),
            wait: Mutex::new(()),
            saved: Condvar::new(),
            apply: Mutex::default(),
            expiry: std::array::from_fn(|_| Mutex::default()),
        });
        let mut subscriptions = Vec::with_capacity(self.databases.len());
        // No later apply can advance the clock while the cut is held, so the
        // only expirations possible before the writer starts predate the cut.
        for (db, database) in self.databases.iter().enumerate() {
            let capture = state.clone();
            subscriptions.push(
                database
                    .mocha
                    .listen_for_expiry(Box::new(move |key, entry| {
                        capture.preserve(db as u16, key, entry, Priority::Background);
                    }))?,
            );
        }
        let body = SnapshotBody {
            databases: self.databases.len() as u16,
            receiver: Receiver(state.output.clone()),
        };
        let (done, writer) = oneshot::channel();
        std::thread::Builder::new()
            .name("snapshot-writer".into())
            .spawn(move || {
                let _ = done.send(write(body));
            })?;
        Ok(SnapshotBuild {
            capture: state,
            subscriptions,
            writer,
        })
    }

    pub(crate) fn scan_snapshot(&self, state: &SnapshotCapture) -> io::Result<()> {
        let mut page = Page::default();
        for (db, database) in self.databases.iter().enumerate() {
            let mut cursor = Default::default();
            loop {
                let more = state.scan_page(db as u16, &database.mocha, &mut cursor, &mut page)?;
                if page.full() {
                    page.flush(&state.output, Priority::Background)?;
                }
                if !more {
                    break;
                }
            }
        }
        page.flush(&state.output, Priority::Background)
    }

    pub async fn write_snapshot_body<W: AsyncWrite + Unpin + Send>(
        &self,
        build: SnapshotBuild,
        writer: &mut W,
    ) -> io::Result<()> {
        let scanned = self.scan_snapshot(build.capture());
        let file = build.finish(scanned).await?;
        tokio::io::copy(&mut tokio::fs::File::from_std(file), writer).await?;
        Ok(())
    }

    pub async fn dump_cache_to_writer<W: AsyncWrite + Unpin + Send>(
        &self,
        writer: &mut W,
    ) -> io::Result<()> {
        self.write_snapshot_body(self.begin_snapshot()?, writer)
            .await
    }

    /// Decode directly from the bounded body. Frame payloads never need a
    /// second full-size allocation, and neither nested lengths nor a corrupt
    /// outer length can consume the following frame or metadata.
    pub(crate) fn restore_body(&self, input: impl Read, body_len: u64) -> io::Result<()> {
        let mut body = input.take(body_len);
        let mut count = [0; 2];
        body.read_exact(&mut count)?;
        let db_count = u16::from_be_bytes(count) as usize;
        if db_count > self.databases.len() {
            return Err(invalid("snapshot contains more databases than configured"));
        }
        loop {
            let mut prefix = [0; 8];
            body.read_exact(&mut prefix)?;
            let len = u64::from_be_bytes(prefix);
            if len == 0 {
                return if body.limit() == 0 {
                    Ok(())
                } else {
                    Err(invalid("trailing snapshot body data"))
                };
            }
            if len > body.limit().saturating_sub(8) {
                return Err(invalid("truncated snapshot entry"));
            }
            let mut frame = (&mut body).take(len);
            let (db, key, expire_at, value): (u16, Bytes, Option<u64>, MyValue) =
                bincode2::config()
                    .limit(len)
                    .deserialize_from(&mut frame)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            if db as usize >= db_count || frame.limit() != 0 {
                return Err(invalid("invalid snapshot entry"));
            }
            self.databases[db as usize]
                .mocha
                .insert_snapshot(key, EntrySnapshot { value, expire_at });
        }
    }

    #[cfg(test)]
    pub(crate) fn restore_bytes(&self, bytes: &[u8]) -> io::Result<()> {
        self.restore_body(bytes, bytes.len() as u64)
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests;
