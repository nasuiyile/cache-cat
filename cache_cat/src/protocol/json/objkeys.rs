//! JSON.OBJKEYS key [path]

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
use ijson::IObject;
use serde::{Deserialize, Serialize};
use std::{convert::Infallible, fmt, ops::ControlFlow};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonObjKeysParams {
    key: Bytes,
    path: Option<String>,
}

impl fmt::Display for JsonObjKeysParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "JSON.OBJKEYS {} {}",
            String::from_utf8_lossy(&self.key),
            self.path.as_deref().unwrap_or(".")
        )
    }
}

fn object_keys(object: &IObject) -> Value {
    // The dense field order is preserved by mutations and snapshots.
    let mut keys = Vec::with_capacity(object.len() as usize);
    keys.extend(
        object
            .keys()
            .map(|key| Value::BulkString(Some(Bytes::copy_from_slice(key.as_bytes())))),
    );
    Value::Array(Some(keys))
}

impl ReadCommand for JsonObjKeysParams {
    fn key(&self) -> &Bytes {
        &self.key
    }

    fn execute(&self, entry: Option<EntrySnapshot<MyValue>>) -> Value {
        let source = PathSource::new(self.path.as_deref().unwrap_or("."));
        let legacy = source.is_legacy();
        let document = match entry.as_ref().map(|entry| &entry.value.data) {
            Some(ValueObject::Json(document)) => Ok(Some(document)),
            Some(_) => Err("Existing key has wrong Redis type"),
            None if legacy => Ok(None),
            None => Err("ERR could not perform this operation on a key that doesn't exist"),
        };
        // A legacy projection is rejected before the key's existence or type is checked.
        // Modern paths are compiled only when the key holds a JSON document.
        let path = if legacy || matches!(document, Ok(Some(_))) {
            match source.parse() {
                Ok(path) if path.is_projection() => {
                    return Value::error(
                        "ERR computed/projection expressions are only supported by JSON.GET/JSON.MGET/JSON.RESP",
                    );
                }
                Ok(path) => Some(path),
                Err(_) if legacy => None,
                Err(err) => return Value::error(err.to_string()),
            }
        } else {
            None
        };
        let document = match document {
            Err(err) => return Value::error(err),
            Ok(document) => document,
        };
        let (Some(document), Some(path)) = (document, path) else {
            return Value::Null;
        };
        let document = document.lock();
        let root = document.value();
        if legacy {
            return match path.visit_matches(root, |node| {
                ControlFlow::Break(node.as_value().as_object().map(object_keys))
            }) {
                ControlFlow::Break(Some(keys)) => keys,
                ControlFlow::Break(None) => {
                    Value::error("ERR Path does not exist or not an object")
                }
                ControlFlow::Continue(()) => Value::Null,
            };
        }

        let mut keys = Vec::new();
        let ControlFlow::<Infallible>::Continue(()) = path.visit_matches(root, |node| {
            keys.push(node.as_value().as_object().map_or(Value::Null, object_keys));
            ControlFlow::Continue(())
        });
        Value::Array(Some(keys))
    }
}

pub struct JsonObjKeysCommand;

impl ReadRaftCommand for JsonObjKeysCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError> {
        let key = items
            .get(1)
            .ok_or(ProtocolError::WrongArgCount("json.objkeys"))?;
        Ok(ReadOperation::JsonObjKeys(JsonObjKeysParams {
            key: bytes_arg(key)?,
            // An omitted or non-UTF-8 path defaults to the legacy root.
            path: items.get(2).and_then(|path| text_arg(path).ok()),
        }))
    }
}

#[async_trait]
impl Command for JsonObjKeysCommand {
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
