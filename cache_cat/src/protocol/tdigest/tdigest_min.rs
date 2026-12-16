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
pub struct TDigestMinParams {
    pub key: Bytes,
}

impl fmt::Display for TDigestMinParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TDIGEST.MIN {}", String::from_utf8_lossy(&self.key))
    }
}

impl TDigestMinParams {
    /// TDIGEST.MIN key
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        if items.len() != 2 {
            return Err(ProtocolError::WrongArgCount("tdigest.min"));
        }

        let key = items[1]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;

        Ok(Self { key })
    }
}

impl ReadCommand for TDigestMinParams {
    fn key(&self) -> &Bytes {
        &self.key
    }

    /// The smallest value is replicated state the writes keep up to date, so
    /// the reply is the same on every replica and needs no clock. Unlike the
    /// queries that estimate, this one needs no merged centroids: RedisBloom
    /// does not compress the digest for it either, and nothing is built here.
    fn execute(&self, value: Option<EntrySnapshot<MyValue>>) -> Value {
        match existing_digest(value.as_ref()) {
            // A bulk string in RESP2, a double in RESP3; `nan` for a digest
            // without samples.
            Ok(digest) => Value::Double(digest.read().min()),
            Err(error) => error.into(),
        }
    }
}

pub struct TDigestMinCommand;

impl ReadRaftCommand for TDigestMinCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError> {
        Ok(ReadOperation::TDigestMin(TDigestMinParams::parse(items)?))
    }
}

#[async_trait]
impl Command for TDigestMinCommand {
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

    const ARITY: &str = "ERR wrong number of arguments for 'tdigest.min' command";

    fn parse(args: &[&str]) -> Result<TDigestMinParams, String> {
        let items = args
            .iter()
            .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
            .collect::<Vec<_>>();
        TDigestMinParams::parse(&items).map_err(|error| error.to_string())
    }

    #[test]
    fn the_key_is_the_only_argument() {
        assert_eq!(parse(&["TDIGEST.MIN", "t"]).unwrap().key, "t");
        assert_eq!(parse(&["tdigest.min", ""]).unwrap().key, "");
        for args in [
            &["TDIGEST.MIN"][..],
            &["TDIGEST.MIN", "t", "1"],
            &["TDIGEST.MIN", "t", "u"],
        ] {
            assert_eq!(parse(args).unwrap_err(), ARITY, "{args:?}");
        }
    }
}
