use crate::mocha::{EntrySnapshot, ExpirePolicy, MochaOperation};
use crate::protocol::key::del::DelReq;
use crate::raft::types::core::mocha::core::{
    MyCache, MyValue, Update, UpdateType, next_snapshot_revision,
};
use crate::raft::types::core::mocha::request_handler::base_request;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::entry::base_operation::{BaseOperation, InsertReq};
use crate::raft::types::entry::request::AtomicRequest;
use crate::utils::OptionalU64;
use bytes::Bytes;

pub trait ComputeCommand: Send + 'static {
    fn key(&self) -> &Bytes;

    fn into_base_op(self) -> BaseOperation;

    /// 返回: (是否修改, 返回值)
    fn mutate(
        self,
        entry: EntrySnapshot<MyValue>,
        write_clock: u64,
    ) -> (MochaOperation<MyValue>, Value);

    /// 返回: (初始化值, 返回值)
    fn init(self) -> (MochaOperation<MyValue>, Value);
}

/// 多 key 读取 + 多 key 写入的确定性计算命令。
/// `mutate_writes` 返回已经计算完成的写集；快照回放只记录这些具体写入，
/// 因而不会再次读取可能已经变化的源 key。
pub trait MultiReadComputeCommand: Send + 'static {
    /// Return every key that participates in the read phase, in the order
    /// expected by `mutate_writes`.
    fn read_keys(&self) -> impl Iterator<Item = &Bytes>;

    /// The position in `read_keys` of the key whose value `mutate_writes`
    /// changes where it is and writes back, for a command that updates what
    /// its destination holds instead of building a new value.
    ///
    /// During the snapshot `Start` phase the executor hands that entry a
    /// private copy, as `execute_compute` does, so the value the scan may be
    /// writing out stays as it is. At any other time the command works on the
    /// live value and nothing is copied.
    fn written_in_place(&self) -> Option<usize> {
        None
    }

    /// Compute the complete deterministic write set. The executor applies
    /// every returned operation in order and records those concrete
    /// operations during snapshotting. Do not mutate the input entries in
    /// place, other than the one `written_in_place` names. Return an empty
    /// write set on errors or when no change is needed.
    fn mutate_writes(
        self,
        read_entries: Vec<Option<EntrySnapshot<MyValue>>>,
        write_clock: u64,
    ) -> (Vec<ComputedWrite>, Value);
}

/// A concrete change to one key. The single-key writer records the destination's
/// pre-state and assigns the result revision, never copying the source revision.
#[derive(Debug, Clone)]
pub struct ComputedWrite {
    pub key: Bytes,
    pub operation: MochaOperation<MyValue>,
}

impl ComputedWrite {
    fn into_base_operation(self, write_clock: u64) -> Option<BaseOperation> {
        let key = self.key;
        match self.operation {
            MochaOperation::Insert { value, expire } => {
                let expires_at = match expire {
                    ExpirePolicy::Absolute(at) => at,
                    ExpirePolicy::Persistent => 0,
                    ExpirePolicy::Ttl(ttl) => write_clock.saturating_add(ttl),
                };
                Some(BaseOperation::Insert(InsertReq {
                    key,
                    value: value.data,
                    expires_at,
                }))
            }
            MochaOperation::Remove => Some(BaseOperation::Del(DelReq { key })),
            MochaOperation::Abort => None,
        }
    }
}

impl MyCache {
    // Reuse the single-key writers for versions and snapshot/CAS handling.
    pub(crate) fn execute_computed_writes(&self, writes: Vec<ComputedWrite>, update: &mut Update) {
        if writes
            .iter()
            .any(|write| matches!(write.operation, MochaOperation::Abort))
        {
            return;
        }
        for write in writes {
            if let Some(request) = write.into_base_operation(update.write_clock) {
                base_request(self, request, update);
            }
        }
    }

    /// Callers serialize writes with `write_lock`. Commands that can write
    /// multiple keys also hold `read_lock.write()` at the outer request boundary
    /// so EXEC/Lua can reuse their existing lock without acquiring it twice.
    pub fn execute_multi_read_compute<C>(&self, cmd: C, update: &mut Update) -> Value
    where
        C: MultiReadComputeCommand,
    {
        // 所有 MultiReadComputeCommand命令，都会被内部执行为baseoperation。因此重放阶段不会存在。
        if matches!(update.update_type, UpdateType::CAS { .. }) {
            return Value::error("multi-key commands must replay their computed writes");
        }
        let cache = match self.get_cache(update.db_number) {
            Err(err) => return err,
            Ok(v) => &v.mocha,
        };
        let mut read_entries: Vec<Option<EntrySnapshot<MyValue>>> =
            cmd.read_keys().map(|key| cache.get_entry(key)).collect();
        if matches!(update.update_type, UpdateType::Snapshot { .. })
            && let Some(Some(entry)) = cmd
                .written_in_place()
                .and_then(|at| read_entries.get_mut(at))
        {
            // Keep mutable payloads owned by the concurrent full scan intact.
            entry.value.data = entry.value.data.snapshot_clone();
        }
        let (writes, return_value) = cmd.mutate_writes(read_entries, update.write_clock);
        self.execute_computed_writes(writes, update);
        return_value
    }

    pub fn execute_compute<C>(&self, cmd: C, update: &mut Update) -> Value
    where
        C: ComputeCommand + Clone,
    {
        let cache = match self.databases.get(update.db_number as usize) {
            None => return Value::error("Key not found"),
            Some(v) => &v.mocha,
        };

        let key = cmd.key().clone();
        let entry = cache.get_entry(&key);
        let expected_revision = entry.as_ref().map_or(OptionalU64::NONE, |entry| {
            OptionalU64::some(entry.value.version)
        });
        if let UpdateType::CAS {
            expected_revision: expected,
            ..
        } = update.update_type
            && *expected != expected_revision
        {
            // A missing key may have expired since the full scan; it must not
            // cause an originally existing-key operation to run its init path.
            return Value::Null;
        }

        let snapshotting = matches!(update.update_type, UpdateType::Snapshot { .. });
        let recorded_cmd = snapshotting.then(|| cmd.clone());
        let (changed, response) = match entry {
            Some(mut entry) => {
                if snapshotting {
                    // Keep mutable payloads owned by the concurrent full scan intact.
                    entry.value.data = entry.value.data.snapshot_clone();
                }
                cmd.mutate(entry, update.write_clock)
            }
            None => cmd.init(),
        };
        if matches!(changed, MochaOperation::Abort)
            || (expected_revision.is_none() && matches!(changed, MochaOperation::Remove))
        {
            return response;
        }

        // Ordinary writes need no counter or atomic operation. Only Start writes
        // need unique tokens, and replay installs the exact recorded result token.
        let revision = match update.update_type {
            UpdateType::None => 0,
            UpdateType::Snapshot { revision, .. } => next_snapshot_revision(revision),
            UpdateType::CAS { revision, .. } => *revision,
        };
        match changed {
            MochaOperation::Insert { mut value, expire } => {
                value.version = revision;
                cache.insert_entry_without_snapshot(key, value, expire);
            }
            MochaOperation::Remove => {
                cache.remove(&key);
            }
            MochaOperation::Abort => unreachable!(),
        }
        if let UpdateType::Snapshot { queue, .. } = update.update_type {
            queue.push(AtomicRequest {
                request: recorded_cmd
                    .expect("snapshot command retained")
                    .into_base_op(),
                expected_revision,
                version: revision,
                write_clock: update.write_clock,
                db_number: update.db_number,
            });
        }
        response
    }
}
