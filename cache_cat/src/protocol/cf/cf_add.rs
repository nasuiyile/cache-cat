use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::{EntrySnapshot, ExpirePolicy, MochaOperation};
use crate::protocol::cf::ensure_expandable;
use crate::protocol::cf::error::{CuckooOperation, from_engine};
use crate::protocol::command::{Client, Command};
use crate::protocol::raft_command::RaftCommand;
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::cas::ComputeCommand;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::cuckoo_filter::CuckooFilter;
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::request::Operation;
use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq)]
pub struct CfAddParams {
    pub key: Bytes,
    pub item: Bytes,
}

impl CfAddParams {
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        if items.len() != 3 {
            return Err(ProtocolError::WrongArgCount("cf.add"));
        }

        let key = items[1]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;

        let item = items[2]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("item"))?;

        Ok(Self { key, item })
    }
}

pub struct CfAddCommand;

impl RaftCommand for CfAddCommand {
    fn raft_request(&self, items: &[Value]) -> Result<Operation, ProtocolError> {
        let params = CfAddParams::parse(items)?;

        Ok(Operation::Base(BaseOperation::CfAdd(CfAddReq {
            key: params.key,
            item: params.item,
        })))
    }
}

#[async_trait]
impl Command for CfAddCommand {
    async fn execute(
        &self,
        client: &mut Client,
        items: &[Value],
        server: &RedisServer,
    ) -> Result<Value, CacheCatError> {
        if let Some(queue) = client.transaction_queue.as_mut() {
            queue.push(self.raft_request(items)?);
            return Ok(Value::queued());
        }

        let operation = self.raft_request(items)?;

        server.app.write(operation, client.db_number).await
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct CfAddReq {
    pub key: Bytes,
    pub item: Bytes,
}

impl fmt::Display for CfAddReq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CfAddReq {{ key: {}, item: {} }}",
            String::from_utf8_lossy(&self.key),
            String::from_utf8_lossy(&self.item),
        )
    }
}

impl CfAddReq {
    /// CF.ADD stores another copy of an item that is already present. A refusal
    /// leaves the filter byte for byte as it was.
    fn add(&self, filter: &mut CuckooFilter) -> Result<(), ProtocolError> {
        ensure_expandable(filter)?;
        filter
            .insert(&self.item)
            .map_err(|error| from_engine(error, CuckooOperation::Insert))
    }
}

impl ComputeCommand for CfAddReq {
    fn key(&self) -> &Bytes {
        &self.key
    }

    fn into_base_op(self) -> BaseOperation {
        BaseOperation::CfAdd(self)
    }

    fn mutate(
        self,
        entry: EntrySnapshot<MyValue>,
        _write_clock: u64,
    ) -> (MochaOperation<MyValue>, Value) {
        let ValueObject::Cuckoo(filter) = &entry.value.data else {
            return (MochaOperation::Abort, ProtocolError::WrongType.into());
        };
        // Abort is only correct because nothing was written: during a snapshot
        // the write goes to a private copy that Abort throws away, while other
        // replicas change the live value in place.
        if let Err(error) = self.add(&mut filter.write()) {
            return (MochaOperation::Abort, error.into());
        }

        let expire = entry.get_expire_policy();
        (
            MochaOperation::Insert {
                value: entry.value,
                expire,
            },
            Value::Boolean(true),
        )
    }

    fn init(self) -> (MochaOperation<MyValue>, Value) {
        let mut filter = match CuckooFilter::redis_default() {
            Ok(filter) => filter,
            Err(error) => {
                return (
                    MochaOperation::Abort,
                    from_engine(error, CuckooOperation::Create).into(),
                );
            }
        };
        // RedisBloom keeps and replicates the filter it just created even when
        // the insert that follows is refused.
        let reply = match self.add(&mut filter) {
            Ok(()) => Value::Boolean(true),
            Err(error) => error.into(),
        };
        (
            MochaOperation::Insert {
                value: MyValue::new(ValueObject::Cuckoo(Arc::new(RwLock::new(filter)))),
                expire: ExpirePolicy::Persistent,
            },
            reply,
        )
    }
}
