use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::EntrySnapshot;
use crate::protocol::command::{Client, Command};
use crate::protocol::raft_command::{RaftCommand, ReadRaftCommand};
use crate::protocol::tdigest::existing_digest;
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
pub struct TDigestInfoParams {
    pub key: Bytes,
}

impl fmt::Display for TDigestInfoParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TDIGEST.INFO {}", String::from_utf8_lossy(&self.key))
    }
}

impl TDigestInfoParams {
    /// TDIGEST.INFO key
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        if items.len() != 2 {
            return Err(ProtocolError::WrongArgCount("tdigest.info"));
        }

        let key = items[1]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;

        Ok(Self { key })
    }
}

impl ReadCommand for TDigestInfoParams {
    fn key(&self) -> &Bytes {
        &self.key
    }

    /// Every number follows from replicated state, the memory included, so
    /// the reply is the same on every replica and needs no clock. The digest
    /// is read as it is: RedisBloom does not compress it for this command
    /// either, and nothing is built here.
    fn execute(&self, value: Option<EntrySnapshot<MyValue>>) -> Value {
        let digest = match existing_digest(value.as_ref()) {
            Ok(digest) => digest,
            Err(error) => return error.into(),
        };
        // One read lock for all nine numbers: they describe a single state.
        let info = digest.read().info();

        let field =
            |name: &str, value: i64| (Value::SimpleString(name.to_string()), Value::Integer(value));
        // A map in RESP3; in RESP2 the same names and numbers as a flat array.
        Value::Map(vec![
            field("Compression", i64::from(info.compression)),
            field("Capacity", i64::from(info.capacity)),
            field("Merged nodes", i64::from(info.merged_nodes)),
            field("Unmerged nodes", i64::from(info.unmerged_nodes)),
            field("Merged weight", info.merged_weight),
            field("Unmerged weight", info.unmerged_weight),
            field("Observations", info.observations),
            // RedisBloom counts compressions in a `long long`.
            field("Total compressions", info.total_compressions as i64),
            field("Memory usage", info.memory_usage as i64),
        ])
    }
}

pub struct TDigestInfoCommand;

impl ReadRaftCommand for TDigestInfoCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError> {
        Ok(ReadOperation::TDigestInfo(TDigestInfoParams::parse(items)?))
    }
}

#[async_trait]
impl Command for TDigestInfoCommand {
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

#[cfg(test)]
mod tests {
    use super::*;

    const ARITY: &str = "ERR wrong number of arguments for 'tdigest.info' command";

    fn parse(args: &[&str]) -> Result<TDigestInfoParams, String> {
        let items = args
            .iter()
            .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
            .collect::<Vec<_>>();
        TDigestInfoParams::parse(&items).map_err(|error| error.to_string())
    }

    #[test]
    fn the_key_is_the_only_argument() {
        assert_eq!(parse(&["TDIGEST.INFO", "t"]).unwrap().key, "t");
        assert_eq!(parse(&["tdigest.info", ""]).unwrap().key, "");
        for args in [
            &["TDIGEST.INFO"][..],
            &["TDIGEST.INFO", "t", "1"],
            &["TDIGEST.INFO", "t", "u"],
        ] {
            assert_eq!(parse(args).unwrap_err(), ARITY, "{args:?}");
        }
    }
}
