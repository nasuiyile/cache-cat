use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::EntrySnapshot;
use crate::protocol::cms::existing_sketch;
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
pub struct CmsQueryParams {
    pub key: Bytes,
    /// The items in argument order. An item may come more than once and gets
    /// its estimate each time.
    pub items: Vec<Bytes>,
}

impl fmt::Display for CmsQueryParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CMS.QUERY {}", String::from_utf8_lossy(&self.key))?;
        for item in &self.items {
            write!(f, " {}", String::from_utf8_lossy(item))?;
        }
        Ok(())
    }
}

impl CmsQueryParams {
    /// CMS.QUERY key item [item ...]
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        if items.len() < 3 {
            return Err(ProtocolError::WrongArgCount("cms.query"));
        }

        let key = items[1]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;

        // Any bytes are an item, so nothing after the key can be refused.
        let mut asked = Vec::with_capacity(items.len() - 2);
        for item in &items[2..] {
            let item = item
                .string_bytes_clone()
                .ok_or(ProtocolError::InvalidArgument("item"))?;
            asked.push(item);
        }

        Ok(Self { key, items: asked })
    }
}

impl ReadCommand for CmsQueryParams {
    fn key(&self) -> &Bytes {
        &self.key
    }

    /// An estimate depends only on the counters, which are replicated state,
    /// so the reply is the same on every replica and needs no clock. Each
    /// item is hashed once a row, as in `CMS_Query`, and nothing is written.
    fn execute(&self, value: Option<EntrySnapshot<MyValue>>) -> Value {
        let sketch = match existing_sketch(value.as_ref()) {
            Ok(sketch) => sketch,
            Err(error) => return error.into(),
        };
        // One read lock for all the items. A counting command holds the write
        // lock for all of its pairs, so the estimates describe the sketch
        // before such a command or after it, never halfway, as in Redis.
        let sketch = sketch.read();
        let estimates = self
            .items
            .iter()
            // No counter holds more than `i64::MAX`.
            .map(|item| Value::Integer(sketch.query(item) as i64))
            .collect();
        Value::Array(Some(estimates))
    }
}

pub struct CmsQueryCommand;

impl ReadRaftCommand for CmsQueryCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError> {
        Ok(ReadOperation::CmsQuery(CmsQueryParams::parse(items)?))
    }
}

#[async_trait]
impl Command for CmsQueryCommand {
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

    const ARITY: &str = "ERR wrong number of arguments for 'cms.query' command";

    fn parse(args: &[&str]) -> Result<CmsQueryParams, String> {
        let items = args
            .iter()
            .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
            .collect::<Vec<_>>();
        CmsQueryParams::parse(&items).map_err(|error| error.to_string())
    }

    #[test]
    fn the_key_is_followed_by_one_or_more_items() {
        for args in [&["CMS.QUERY"][..], &["CMS.QUERY", "k"]] {
            assert_eq!(parse(args).unwrap_err(), ARITY, "{args:?}");
        }
        let request = parse(&["CMS.QUERY", "k", "a"]).unwrap();
        assert_eq!(request.key, "k");
        assert_eq!(request.items, vec!["a"]);
        // The command in any case.
        let request = parse(&["cms.query", "", "a", "b"]).unwrap();
        assert_eq!(request.key, "");
        assert_eq!(request.items, vec!["a", "b"]);
        let many = [&["CMS.QUERY", "k"][..], &["a"; 1000]].concat();
        assert_eq!(parse(&many).unwrap().items, vec!["a"; 1000]);
    }

    #[test]
    fn items_are_kept_in_argument_order_with_their_repeats() {
        let request = parse(&["CMS.QUERY", "k", "b", "a", "b", "", "a"]).unwrap();
        assert_eq!(request.items, vec!["b", "a", "b", "", "a"]);
        // An item is any bytes: a number or the name of an option is one too.
        let request = parse(&["CMS.QUERY", "k", "5", "-1", "CELL_SIZE", "k"]).unwrap();
        assert_eq!(request.items, vec!["5", "-1", "CELL_SIZE", "k"]);
        let items = [&b"CMS.QUERY"[..], b"k", b"\0\xff\r\n", b"\0"]
            .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg))));
        let request = CmsQueryParams::parse(&items).unwrap();
        assert_eq!(request.items, vec![&b"\0\xff\r\n"[..], b"\0"]);
    }

    #[test]
    fn a_missing_key_is_an_error_and_not_a_sketch_without_counts() {
        let request = parse(&["CMS.QUERY", "k", "a", "b"]).unwrap();
        // No `ERR` in front: RedisBloom sends it as it is.
        assert_eq!(
            request.execute(None).encode(),
            b"-CMS: key does not exist\r\n"
        );
    }
}
