//! GETDEL key

use super::get::string_reply;
use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::{EntrySnapshot, MochaOperation};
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

pub struct GetDelCommand;

impl RaftCommand for GetDelCommand {
    fn raft_request(&self, items: &[Value]) -> Result<Operation, ProtocolError> {
        let [_, key] = items else {
            return Err(ProtocolError::WrongArgCount("getdel"));
        };
        let key = key
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;
        Ok(Operation::Base(GetDelReq { key }.into_base_op()))
    }
}

#[async_trait]
impl Command for GetDelCommand {
    async fn execute(
        &self,
        client: &mut Client,
        items: &[Value],
        server: &RedisServer,
    ) -> Result<Value, CacheCatError> {
        let operation = self.raft_request(items)?;
        if let Some(queue) = client.transaction_queue.as_mut() {
            queue.push(operation);
            return Ok(Value::queued());
        }
        server.app.write(operation, client.db_number).await
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetDelReq {
    pub key: Bytes,
}

impl fmt::Display for GetDelReq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GETDEL {}", String::from_utf8_lossy(&self.key))
    }
}

impl ComputeCommand for GetDelReq {
    fn key(&self) -> &Bytes {
        &self.key
    }

    fn into_base_op(self) -> BaseOperation {
        BaseOperation::GetDel(self)
    }

    fn mutate(
        self,
        entry: EntrySnapshot<MyValue>,
        _write_clock: u64,
    ) -> (MochaOperation<MyValue>, Value) {
        match string_reply(entry.value.data) {
            Ok(reply) => (MochaOperation::Remove, reply),
            Err(error) => (MochaOperation::Abort, error.into()),
        }
    }

    fn init(self) -> (MochaOperation<MyValue>, Value) {
        (MochaOperation::Abort, Value::BulkString(None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::types::core::value_object::ValueObject;

    #[test]
    fn getdel_parses_one_binary_key_as_a_write() {
        let name = Value::BulkString(Some("GETDEL".into()));
        for key in [b"".as_slice(), b"k\0\xff"] {
            let items = [
                name.clone(),
                Value::BulkString(Some(Bytes::from_static(key))),
            ];
            let Operation::Base(BaseOperation::GetDel(req)) =
                GetDelCommand.raft_request(&items).unwrap()
            else {
                panic!("expected a GETDEL write");
            };
            assert_eq!(req.key.as_ref(), key);
        }
        assert_eq!(
            GetDelCommand
                .raft_request(&[name, Value::Null])
                .unwrap_err(),
            ProtocolError::InvalidArgument("key")
        );
    }

    #[test]
    fn getdel_returns_the_original_string_without_copying_it() {
        for bytes in [Bytes::new(), Bytes::from(vec![0, 0xff, b'\r', b'\n'])] {
            let entry = EntrySnapshot {
                value: MyValue::new(ValueObject::String(bytes.clone())),
                expire_at: Some(100),
            };
            let (change, reply) = GetDelReq { key: "k".into() }.mutate(entry, 99);
            assert!(matches!(change, MochaOperation::Remove));
            let Value::BulkString(Some(value)) = reply else {
                panic!("expected a non-null bulk string");
            };
            assert_eq!(value, bytes);
            assert_eq!(value.as_ptr(), bytes.as_ptr());
        }
    }
}
