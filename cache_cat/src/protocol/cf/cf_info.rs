use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::EntrySnapshot;
use crate::protocol::cf::error::KEY_NOT_FOUND;
use crate::protocol::command::{Client, Command};
use crate::protocol::raft_command::{RaftCommand, ReadRaftCommand};
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::mocha::read_command::ReadCommand;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::read_operation::ReadOperation;
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CfInfoParams {
    pub key: Bytes,
}

impl fmt::Display for CfInfoParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CF.INFO {}", String::from_utf8_lossy(&self.key))
    }
}

impl CfInfoParams {
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        if items.len() != 2 {
            return Err(ProtocolError::WrongArgCount("cf.info"));
        }

        let key = items[1]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;

        Ok(Self { key })
    }
}

impl ReadCommand for CfInfoParams {
    fn key(&self) -> &Bytes {
        &self.key
    }

    /// Every number follows from replicated state, the size included, so the
    /// reply is the same on every replica and needs no clock. The cost does
    /// not depend on how many items the filter holds.
    fn execute(&self, value: Option<EntrySnapshot<MyValue>>) -> Value {
        // Unlike the lookups, CF.INFO tells a missing key from another type.
        let Some(entry) = value else {
            return ProtocolError::response(KEY_NOT_FOUND).into();
        };
        let ValueObject::Cuckoo(filter) = &entry.value.data else {
            return ProtocolError::WrongType.into();
        };
        // One read lock for all eight numbers: they describe a single state.
        let info = filter.read().info();

        // RedisBloom converts its unsigned counters to `long long` like this.
        let field = |name: &str, value: u64| {
            (
                Value::SimpleString(name.to_string()),
                Value::Integer(value as i64),
            )
        };
        // A map in RESP3; in RESP2 the same names and numbers as a flat array.
        Value::Map(vec![
            field("Size", info.size),
            field("Number of buckets", info.num_buckets),
            field("Number of filters", info.num_filters),
            field("Number of items inserted", info.num_items),
            field("Number of items deleted", info.num_deletes),
            field("Bucket size", u64::from(info.bucket_size)),
            field("Expansion rate", u64::from(info.expansion)),
            field("Max iterations", u64::from(info.max_iterations)),
        ])
    }
}

pub struct CfInfoCommand;

impl ReadRaftCommand for CfInfoCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError> {
        Ok(ReadOperation::CfInfo(CfInfoParams::parse(items)?))
    }
}

#[async_trait]
impl Command for CfInfoCommand {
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
