use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::{EntrySnapshot, MochaOperation};
use crate::protocol::cf::error::NOT_FOUND;
use crate::protocol::cf::existing_filter;
use crate::protocol::command::{Client, Command};
use crate::protocol::raft_command::RaftCommand;
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::cas::ComputeCommand;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::request::Operation;
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct CfDelReq {
    pub key: Bytes,
    pub item: Bytes,
}

impl fmt::Display for CfDelReq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CfDelReq {{ key: {}, item: {} }}",
            String::from_utf8_lossy(&self.key),
            String::from_utf8_lossy(&self.item),
        )
    }
}

impl CfDelReq {
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        if items.len() != 3 {
            return Err(ProtocolError::WrongArgCount("cf.del"));
        }

        let key = items[1]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;

        let item = items[2]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("item"))?;

        Ok(Self { key, item })
    }

    /// RedisBloom gives the same reply for a missing key and for a key that
    /// holds another type.
    fn not_found() -> (MochaOperation<MyValue>, Value) {
        (
            MochaOperation::Abort,
            ProtocolError::response(NOT_FOUND).into(),
        )
    }
}

pub struct CfDelCommand;

impl RaftCommand for CfDelCommand {
    fn raft_request(&self, items: &[Value]) -> Result<Operation, ProtocolError> {
        Ok(Operation::Base(BaseOperation::CfDel(CfDelReq::parse(
            items,
        )?)))
    }
}

#[async_trait]
impl Command for CfDelCommand {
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

impl ComputeCommand for CfDelReq {
    fn key(&self) -> &Bytes {
        &self.key
    }

    fn into_base_op(self) -> BaseOperation {
        BaseOperation::CfDel(self)
    }

    fn mutate(
        self,
        entry: EntrySnapshot<MyValue>,
        _write_clock: u64,
    ) -> (MochaOperation<MyValue>, Value) {
        let Some(filter) = existing_filter(Some(&entry)) else {
            return Self::not_found();
        };
        // Abort is only correct because a miss writes nothing: during a
        // snapshot the write goes to a private copy that Abort throws away,
        // while other replicas change the live value in place.
        if !filter.write().delete(&self.item) {
            return (MochaOperation::Abort, Value::Boolean(false));
        }

        // The key stays, with its TTL, even when its last item is deleted.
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
        Self::not_found()
    }
}
