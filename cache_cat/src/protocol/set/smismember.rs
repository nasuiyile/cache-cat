//! SMISMEMBER key member [member ...]

use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::EntrySnapshot;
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SMIsMemberParams {
    pub key: Bytes,
    pub members: Vec<Bytes>,
}

impl fmt::Display for SMIsMemberParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SMISMEMBER {} ({} members)",
            String::from_utf8_lossy(&self.key),
            self.members.len()
        )
    }
}

impl ReadCommand for SMIsMemberParams {
    fn key(&self) -> &Bytes {
        &self.key
    }

    fn execute(&self, value: Option<EntrySnapshot<MyValue>>) -> Value {
        let Some(entry) = value else {
            return Value::Array(Some(vec![Value::Integer(0); self.members.len()]));
        };
        let ValueObject::Set(set) = entry.value.data else {
            return ProtocolError::WrongType.into();
        };

        // Hold the set lock once so all answers describe the same state.
        let mut results = Vec::with_capacity(self.members.len());
        let set = set.lock();
        for member in &self.members {
            results.push(Value::Integer(i64::from(set.contains(member))));
        }
        Value::Array(Some(results))
    }
}

pub struct SMIsMemberCommand;

impl ReadRaftCommand for SMIsMemberCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError> {
        let (key, members) = super::parse_key_members(items, "smismember")?;
        Ok(ReadOperation::SMIsMember(SMIsMemberParams { key, members }))
    }
}

#[async_trait]
impl Command for SMIsMemberCommand {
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
        server
            .app
            .read(self.read_operation(items)?, client.db_number)
            .await
    }
}
