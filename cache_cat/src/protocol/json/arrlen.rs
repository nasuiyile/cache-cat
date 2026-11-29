//! JSON.ARRLEN key [path]

use super::get::{bytes_arg, text_arg};
use super::path::PathSource;
use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::EntrySnapshot;
use crate::protocol::command::{Client, Command};
use crate::protocol::raft_command::ReadRaftCommand;
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::mocha::read_command::ReadCommand;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::{read_operation::ReadOperation, request::Operation};
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{convert::Infallible, fmt, ops::ControlFlow};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonArrLenParams {
    key: Bytes,
    path: Option<String>,
}

impl fmt::Display for JsonArrLenParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "JSON.ARRLEN {} {}",
            String::from_utf8_lossy(&self.key),
            self.path.as_deref().unwrap_or(".")
        )
    }
}

impl ReadCommand for JsonArrLenParams {
    fn key(&self) -> &Bytes {
        &self.key
    }

    fn execute(&self, entry: Option<EntrySnapshot<MyValue>>) -> Value {
        let source = PathSource::new(self.path.as_deref().unwrap_or("."));
        let legacy = source.is_legacy();
        let Some(entry) = entry else {
            return if legacy {
                Value::Null
            } else {
                Value::error("ERR could not perform this operation on a key that doesn't exist")
            };
        };
        let ValueObject::Json(document) = entry.value.data else {
            return Value::error("Existing key has wrong Redis type");
        };
        let path = match source.parse() {
            Ok(path) if path.is_projection() => {
                return Value::error(
                    "ERR computed/projection expressions are only supported by JSON.GET/JSON.MGET/JSON.RESP",
                );
            }
            Ok(path) => path,
            Err(err) => return Value::error(err.to_string()),
        };
        let document = document.lock();
        let root = document.value();
        if legacy {
            // The first match determines the reply, even if it is not an array.
            return match path.visit_matches(root, |node| {
                ControlFlow::Break(node.as_value().as_array().map(|array| array.len()))
            }) {
                ControlFlow::Break(Some(len)) => Value::Integer(i64::from(len)),
                ControlFlow::Break(None) => Value::error("ERR Path does not exist or not an array"),
                ControlFlow::Continue(()) => Value::error("ERR Path does not exist"),
            };
        }

        let mut lengths = Vec::new();
        let ControlFlow::<Infallible>::Continue(()) = path.visit_matches(root, |node| {
            let length = node
                .as_value()
                .as_array()
                .map_or(Value::Null, |array| Value::Integer(i64::from(array.len())));
            lengths.push(length);
            ControlFlow::Continue(())
        });
        Value::Array(Some(lengths))
    }
}

pub struct JsonArrLenCommand;

impl ReadRaftCommand for JsonArrLenCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError> {
        let key = items
            .get(1)
            .ok_or(ProtocolError::WrongArgCount("json.arrlen"))?;
        Ok(ReadOperation::JsonArrLen(JsonArrLenParams {
            key: bytes_arg(key)?,
            // An omitted or non-UTF-8 path defaults to the legacy root.
            path: items.get(2).and_then(|path| text_arg(path).ok()),
        }))
    }
}

#[async_trait]
impl Command for JsonArrLenCommand {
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
        server.app.read(operation, client.db_number).await
    }
}
