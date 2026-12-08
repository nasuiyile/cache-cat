use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::EntrySnapshot;
use crate::protocol::cf::existing_filter;
use crate::protocol::command::{Client, Command};
use crate::protocol::raft_command::{RaftCommand, ReadRaftCommand};
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::mocha::read_command::ReadCommand;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::entry::read_operation::ReadOperation;
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CfCountParams {
    pub key: Bytes,
    pub item: Bytes,
}

impl fmt::Display for CfCountParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CF.COUNT {} {}",
            String::from_utf8_lossy(&self.key),
            String::from_utf8_lossy(&self.item),
        )
    }
}

impl CfCountParams {
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        if items.len() != 3 {
            return Err(ProtocolError::WrongArgCount("cf.count"));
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

impl ReadCommand for CfCountParams {
    fn key(&self) -> &Bytes {
        &self.key
    }

    /// The count depends only on the slot bytes, which are replicated state, so
    /// it is the same on every replica and needs no clock: the item is hashed
    /// once and its two buckets are counted in each sub-filter.
    fn execute(&self, value: Option<EntrySnapshot<MyValue>>) -> Value {
        let count =
            existing_filter(value.as_ref()).map_or(0, |filter| filter.read().count(&self.item));

        // An integer in RESP3 too; only the existence checks reply with booleans.
        Value::Integer(count as i64)
    }
}

pub struct CfCountCommand;

impl ReadRaftCommand for CfCountCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError> {
        Ok(ReadOperation::CfCount(CfCountParams::parse(items)?))
    }
}

#[async_trait]
impl Command for CfCountCommand {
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

        let operation = self.read_operation(items)?;

        server.app.read(operation, client.db_number).await
    }
}
