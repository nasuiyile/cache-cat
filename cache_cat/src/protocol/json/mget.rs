//! JSON.MGET key [key ...] path

use super::format::JsonFormatting;
use super::get::bytes_arg;
use super::path::PathSource;
use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::EntrySnapshot;
use crate::protocol::command::{Client, Command};
use crate::protocol::raft_command::ReadRaftCommand;
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::mocha::read_command::MultiReadCommand;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::{read_operation::ReadOperation, request::Operation};
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{fmt, ops::ControlFlow};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonMGetParams {
    keys: Vec<Bytes>,
    path: Bytes,
}

impl fmt::Display for JsonMGetParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "JSON.MGET")?;
        for key in &self.keys {
            write!(f, " {}", String::from_utf8_lossy(key))?;
        }
        write!(f, " {}", String::from_utf8_lossy(&self.path))
    }
}

impl MultiReadCommand for JsonMGetParams {
    fn keys(&self) -> &Vec<Bytes> {
        &self.keys
    }

    fn execute(&self, entries: Vec<Option<EntrySnapshot<MyValue>>>) -> Value {
        // Validate at execution time so invalid UTF-8 occupies its own EXEC reply.
        let Ok(source) = std::str::from_utf8(&self.path) else {
            return Value::error("Couldn't parse as UTF-8 string");
        };
        let source = PathSource::new(source);
        let Ok(path) = source.parse() else {
            return Value::Array(Some(vec![Value::Null; entries.len()]));
        };
        let single = source.is_legacy() && !path.is_projection();
        let format = JsonFormatting::default();
        let results = entries
            .into_iter()
            .map(|entry| {
                let Some(ValueObject::Json(document)) = entry.map(|entry| entry.value.data) else {
                    return Value::Null;
                };
                let document = document.lock();
                let root = document.value();
                let json = if single {
                    path.visit_matches(root, |node| ControlFlow::Break(format.encode(&node)))
                        .break_value()
                        .and_then(Result::ok)
                } else {
                    format.encode(&path.select(root)).ok()
                };
                json.map_or(Value::Null, |bytes| Value::BulkString(Some(bytes.into())))
            })
            .collect();
        Value::Array(Some(results))
    }
}

pub struct JsonMGetCommand;

impl ReadRaftCommand for JsonMGetCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError> {
        if items.len() < 3 {
            return Err(ProtocolError::WrongArgCount("json.mget"));
        }
        let (path, keys) = items[1..].split_last().expect("arity checked");
        Ok(ReadOperation::JsonMGet(JsonMGetParams {
            keys: keys.iter().map(bytes_arg).collect::<Result<_, _>>()?,
            path: bytes_arg(path)?,
        }))
    }
}

#[async_trait]
impl Command for JsonMGetCommand {
    async fn execute(
        &self,
        client: &mut Client,
        items: &[Value],
        server: &RedisServer,
    ) -> Result<Value, CacheCatError> {
        let operation = self.read_operation(items)?;
        if let Some(queue) = client.transaction_queue.as_mut() {
            queue.push(Operation::Read(operation));
            return Ok(Value::queued());
        }
        server.app.multi_read(operation, client.db_number).await
    }
}
