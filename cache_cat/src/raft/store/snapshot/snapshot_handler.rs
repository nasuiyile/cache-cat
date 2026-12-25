use crate::raft::store::statemachine::RaftMetaData;
use crate::raft::store::statemachine::SnapshotState::{End, Start, Tail};
use crate::raft::types::core::mocha::core::MyCache;
use crate::raft::types::core::mocha::snapshot::SnapshotBody;
use crate::raft::types::raft_types::SnapshotMeta;
use bytes::{Buf, BufMut};
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use tokio::sync::Mutex;

const CACHE_MAGIC_NUM: &[u8; 4] = b"MCDC";

pub(crate) const VERSION: u8 = 2;

// Magic, version, and two big-endian u64s locating the metadata at EOF.
const HEADER_LENGTH: u64 = 4 + 1 + 8 + 8;

pub const SNAPSHOT_FILE_NAME: &str = "snapshot";

pub fn get_snapshot_file_name() -> String {
    format!("{}.bin", SNAPSHOT_FILE_NAME)
}

#[derive(Serialize, Deserialize)]
pub(crate) struct CacheCatSnapshotMeta {
    pub meta: SnapshotMeta,
    pub write_clock: u64,
}

/// The writer is independent of the Raft locks and the Tokio blocking pool.
/// Its sole output is the temporary file that will be atomically published.
pub async fn dump_cache_to_path<P: AsRef<Path>>(
    cache: Arc<MyCache>,
    path: P,
    raft_meta: Arc<Mutex<RaftMetaData>>,
) -> io::Result<SnapshotMeta> {
    let snapshot_dir = path.as_ref().join("snapshot");
    let build = {
        let mut state = raft_meta.lock().await;
        if state.snapshot_state() {
            return Err(io::Error::other("snapshot already in progress"));
        }
        let metadata = CacheCatSnapshotMeta {
            meta: SnapshotMeta {
                last_log_id: state.last_applied_log_id,
                last_membership: state.last_membership.clone(),
            },
            write_clock: cache.get_write_clock(),
        };
        let build =
            cache.begin_capture(move |body| write_snapshot(&snapshot_dir, body, metadata))?;
        state.snapshot_state = Start(build.capture.clone());
        build
    };

    let capture = build.capture.clone();
    let scanned = tokio::task::spawn_blocking(move || cache.scan_snapshot(&capture))
        .await
        .map_err(io::Error::other)
        .and_then(|r| r);

    let written = {
        // Join apply and detach expiry under the lock. Flush and wait outside it.
        let mut state = raft_meta.lock().await;
        state.snapshot_state = Tail;
        build.finish(scanned)
    };
    let result = written.await;
    raft_meta.lock().await.snapshot_state = End;
    result
}

/// A failed write or rename drops the unpublished file. The receiver can
/// finish the body only after every producer has handed off its last page.
pub(super) fn write_snapshot(
    dir: &Path,
    body: SnapshotBody,
    metadata: CacheCatSnapshotMeta,
) -> io::Result<SnapshotMeta> {
    fs::create_dir_all(dir)?;
    // Keep File::create_new permissions and let the temporary path own cleanup.
    let mut temp = tempfile::Builder::new()
        .prefix("snapshot_from_mem_")
        .suffix(".tmp")
        .make_in(dir, |path| File::create_new(path))?;
    let file = temp.as_file_mut();
    file.seek(SeekFrom::Start(HEADER_LENGTH))?;
    body.write_to(file)?;

    let offset = file.stream_position()?;
    let bytes = bincode2::serialize(&metadata).map_err(io::Error::other)?;
    file.write_all(&bytes)?;
    let mut header = [0; HEADER_LENGTH as usize];
    let mut fields = &mut header[..];
    fields.put_slice(CACHE_MAGIC_NUM);
    fields.put_u8(VERSION);
    fields.put_u64(offset);
    fields.put_u64(bytes.len() as u64);
    file.rewind()?;
    file.write_all(&header)?;
    file.sync_all()?;
    temp.into_temp_path()
        .persist(dir.join(get_snapshot_file_name()))?;
    Ok(metadata.meta)
}

/// Batch the small metadata I/O operations into one blocking task instead of
/// dispatching each read/seek/stat separately through Tokio's filesystem pool.
/// The returned handle is positioned at the snapshot body.
pub(crate) async fn open_snapshot(
    path: &Path,
) -> io::Result<Option<(File, CacheCatSnapshotMeta, u64)>> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let mut file = match File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let (meta, body_len) = read_snapshot_metadata(&mut file)?;
        file.seek(SeekFrom::Start(HEADER_LENGTH))?;
        Ok(Some((file, meta, body_len)))
    })
    .await
    .map_err(io::Error::other)?
}

/// Shared by full restoration and metadata-only reads of the same file handle.
fn read_snapshot_metadata(file: &mut File) -> io::Result<(CacheCatSnapshotMeta, u64)> {
    let mut header = [0u8; HEADER_LENGTH as usize];
    file.read_exact(&mut header)?;
    if &header[..4] != CACHE_MAGIC_NUM {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid file magic",
        ));
    }
    if header[4] != VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsupported version",
        ));
    }
    let mut location = &header[5..];
    let meta_offset = location.try_get_u64()?;
    let meta_len = location.try_get_u64()?;
    let file_len = file.metadata()?.len();
    if meta_offset < HEADER_LENGTH
        || meta_len == 0
        || meta_offset.checked_add(meta_len) != Some(file_len)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid snapshot metadata range",
        ));
    }
    let len =
        usize::try_from(meta_len).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(len)
        .map_err(|e| io::Error::new(io::ErrorKind::OutOfMemory, e))?;
    bytes.resize(len, 0);
    file.seek(SeekFrom::Start(meta_offset))?;
    file.read_exact(&mut bytes)?;
    let mut cursor = std::io::Cursor::new(bytes);
    // bincode2's slice API ignores the configured limit. Its reader API checks
    // nested string lengths against this budget before allocating their buffers.
    let meta: CacheCatSnapshotMeta = bincode2::config()
        .limit(meta_len)
        .deserialize_from(&mut cursor)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if cursor.position() != meta_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid snapshot metadata",
        ));
    }
    Ok((meta, meta_offset - HEADER_LENGTH))
}

pub async fn load_cache_from_path<P: AsRef<Path>>(
    cache: Arc<MyCache>,
    path: P,
) -> io::Result<Option<(SnapshotMeta, u64)>> {
    restore_snapshot(cache, path.as_ref(), None).await
}

pub(crate) async fn load_received_snapshot(
    cache: Arc<MyCache>,
    path: &Path,
    expected: &SnapshotMeta,
) -> io::Result<()> {
    restore_snapshot(cache, path, Some(expected))
        .await?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "received snapshot is missing"))?;
    Ok(())
}

async fn restore_snapshot(
    cache: Arc<MyCache>,
    path: &Path,
    expected: Option<&SnapshotMeta>,
) -> io::Result<Option<(SnapshotMeta, u64)>> {
    let Some((file, meta, body_len)) = open_snapshot(path).await? else {
        return Ok(None);
    };
    if expected.is_some_and(|expected| *expected != meta.meta) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot metadata differs from the Raft install request",
        ));
    }

    // Match the normal multi-key write lock order. No await while holding
    // the synchronous read barrier: the blocking worker owns the entire
    // restore, including the clock change and expiration restart.
    let write = cache.write_lock.clone().lock_owned().await;
    tokio::task::spawn_blocking(move || {
        let _write = write;
        let _read = cache.read_lock.write();
        cache.pause_expire_workers();
        cache.reset_write_clock();
        cache.invalidate_all();
        // Do not resume expiration on partial load. OpenRaft treats failed
        // installation as a fatal storage error.
        cache.restore_body(BufReader::new(file.take(body_len)), body_len)?;
        cache.set_write_clock(meta.write_clock);
        cache.resume_expire_workers();
        Ok(Some((meta.meta, meta.write_clock)))
    })
    .await
    .map_err(io::Error::other)?
}
