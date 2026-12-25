use crate::mocha::{EntrySnapshot, ExpirePolicy, MochaOperation};
use crate::protocol::key::del::DelReq;
use crate::raft::types::core::mocha::core::{MyCache, MyValue, Update, UpdateType};
use crate::raft::types::core::mocha::request_handler::base_request;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::entry::base_operation::{BaseOperation, InsertReq};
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

/// Compute a deterministic write set before committing its per-key changes.
pub trait MultiReadComputeCommand: Send + 'static {
    /// Return every key that participates in the read phase, in the order
    /// expected by `mutate_writes`.
    fn read_keys(&self) -> impl Iterator<Item = &Bytes>;

    /// The position in `read_keys` of the key whose value `mutate_writes`
    /// changes where it is and writes back, for a command that updates what
    /// its destination holds instead of building a new value.
    ///
    /// The executor preserves that destination before handing out a mutable
    /// container. Other inputs must remain read-only.
    fn written_in_place(&self) -> Option<usize> {
        None
    }

    /// Compute the complete deterministic write set. The executor applies
    /// every returned operation in order. Do not mutate the input entries in
    /// place, other than the one `written_in_place` names. Return an empty
    /// write set on errors or when no change is needed.
    fn mutate_writes(
        self,
        read_entries: Vec<Option<EntrySnapshot<MyValue>>>,
        write_clock: u64,
    ) -> (Vec<ComputedWrite>, Value);
}

/// A concrete change to one key.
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
    // Reuse the single-key write barrier, including for deletions and moves.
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
        let cache = match self.get_cache(update.db_number) {
            Err(err) => return err,
            Ok(v) => &v.mocha,
        };
        let in_place = match update.update_type {
            UpdateType::Snapshot(capture) => cmd.written_in_place().map(|idx| (idx, *capture)),
            UpdateType::None => None,
        };
        let read_entries = cmd
            .read_keys()
            .enumerate()
            .map(|(idx, key)| {
                if let Some((target, capture)) = in_place
                    && idx == target
                {
                    capture.get_for_write(update.db_number, cache, key)
                } else {
                    cache.get_entry(key)
                }
            })
            .collect();
        let (writes, return_value) = cmd.mutate_writes(read_entries, update.write_clock);
        self.execute_computed_writes(writes, update);
        return_value
    }

    pub fn execute_compute<C>(&self, cmd: C, update: &mut Update) -> Value
    where
        C: ComputeCommand,
    {
        let cache = match self.databases.get(update.db_number as usize) {
            None => return Value::error("Key not found"),
            Some(v) => &v.mocha,
        };

        let key = cmd.key().clone();
        // Capture before mutate: the command can change an Arc payload in
        // place, including on a partial error, before publishing its entry.
        let (entry, epoch) = match update.update_type {
            UpdateType::None => (cache.get_entry(&key), 0),
            UpdateType::Snapshot(capture) => (
                capture.get_for_write(update.db_number, cache, &key),
                capture.epoch(),
            ),
        };
        let (changed, response) = match entry {
            Some(entry) => cmd.mutate(entry, update.write_clock),
            None => cmd.init(),
        };
        match changed {
            MochaOperation::Insert { value, expire } => {
                cache.insert_entry_without_snapshot(key, value, expire, epoch);
            }
            MochaOperation::Remove => {
                cache.remove(&key);
            }
            MochaOperation::Abort => {}
        }
        response
    }
}
