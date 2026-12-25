//! Test a snapshot at a Raft log boundary and ordinary replay of the suffix.
//! The log belongs to the test, independently of the snapshot body.
use crate::raft::types::core::mocha::core::{MyCache, Update, UpdateType};
use crate::raft::types::core::mocha::request_handler::do_request;
use crate::raft::types::core::mocha::snapshot::SnapshotBuild;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::entry::request::{Operation, Request};
use bytes::Bytes;
use std::collections::BTreeMap;

type State = BTreeMap<(usize, Bytes), Vec<u8>>;

// Compare complete serialized entries (including absolute deadlines and container
// order). The order in which distinct keys are scanned is node-local.
fn state(cache: &MyCache) -> State {
    let mut entries = State::new();
    for (db, database) in cache.databases.iter().enumerate() {
        database.mocha.visit_entries(None, |key, _| {
            let entry = database.mocha.get_entry(key).unwrap();
            entries.insert((db, key.clone()), bincode2::serialize(&entry).unwrap());
        });
    }
    entries
}

async fn load(databases: usize, body: &[u8], clock: u64) -> MyCache {
    let cache = MyCache::new(databases as u16).unwrap();
    cache.pause_expire_workers();
    cache.restore_bytes(body).unwrap();
    cache.set_write_clock(clock);
    cache.resume_expire_workers();
    cache
}

pub(super) struct SnapshotRun<'a> {
    cache: &'a MyCache,
    build: Option<SnapshotBuild>,
    start_clock: u64,
    initial: State,
    body: Vec<u8>,
    log: Vec<Vec<u8>>,
}

impl<'a> SnapshotRun<'a> {
    pub(super) fn begin(cache: &'a MyCache) -> Self {
        let initial = state(cache);
        Self {
            cache,
            build: Some(match cache.begin_snapshot() {
                Ok(build) => build,
                Err(error) => panic!("test fixture could not start a snapshot: {error}"),
            }),
            start_clock: cache.get_write_clock(),
            initial,
            body: Vec::new(),
            log: Vec::new(),
        }
    }

    pub(super) fn state(&self) -> State {
        state(self.cache)
    }

    pub(super) fn len(&self) -> usize {
        self.log.len()
    }

    pub(super) async fn restore_start(&mut self) -> MyCache {
        if let Some(build) = self.build.take()
            && let Err(error) = self.cache.write_snapshot_body(build, &mut self.body).await
        {
            panic!("test fixture could not write a snapshot: {error}");
        }
        let restored = load(self.cache.databases.len(), &self.body, self.start_clock).await;
        assert_eq!(
            state(&restored),
            self.initial,
            "snapshot must restore its start state"
        );
        restored
    }

    /// Start a fresh capture at each requested log boundary. Apply the suffix
    /// while its scan is pending, then also replay it on the restored replica.
    pub(super) async fn recover_at(&mut self, cut: usize) -> MyCache {
        let mut restored = self.restore_start().await;
        if cut > 0 {
            for record in &self.log[..cut] {
                execute(&restored, record, None);
            }
            let mut later = SnapshotRun::begin(&restored);
            for record in &self.log[cut..] {
                execute(&restored, record, later.build.as_ref());
            }
            let start = later.restore_start().await;
            drop(later);
            restored = start;
        }
        for record in &self.log[cut..] {
            execute(&restored, record, None);
        }
        assert_eq!(restored.get_write_clock(), self.cache.get_write_clock());
        assert_eq!(state(&restored), state(self.cache), "log cut {cut}");
        restored
    }
}

pub(super) fn apply(
    cache: &MyCache,
    operation: Operation,
    db: u16,
    clock: u64,
    snapshot: Option<&mut SnapshotRun<'_>>,
) -> Value {
    let bytes = bincode2::serialize(&Request::new(clock, db, operation)).unwrap();
    if let Some(run) = snapshot {
        assert!(std::ptr::eq(run.cache, cache));
        let result = execute(cache, &bytes, run.build.as_ref());
        run.log.push(bytes);
        result
    } else {
        execute(cache, &bytes, None)
    }
}

fn execute(cache: &MyCache, bytes: &[u8], build: Option<&SnapshotBuild>) -> Value {
    let update_type = build.map_or(UpdateType::None, |b| UpdateType::Snapshot(b.capture()));
    let request: Request = bincode2::deserialize(bytes).unwrap();
    let (clock, db_number) = request.split_u64();
    let mut update = Update {
        effects: None,
        waiters: None,
        db_number,
        write_clock: cache.set_write_clock(clock),
        update_type: &update_type,
    };
    do_request(cache, request.operation, &mut update, true)
}
