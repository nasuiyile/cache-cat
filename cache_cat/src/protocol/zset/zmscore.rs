//! ZMSCORE key member [member ...]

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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ZMScoreParams {
    pub key: Bytes,
    pub members: Vec<Bytes>,
}

impl fmt::Display for ZMScoreParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ZMSCORE {}", String::from_utf8_lossy(&self.key))?;
        for member in &self.members {
            write!(f, " {}", String::from_utf8_lossy(member))?;
        }
        Ok(())
    }
}

impl ReadCommand for ZMScoreParams {
    fn key(&self) -> &Bytes {
        &self.key
    }

    fn execute(&self, value: Option<EntrySnapshot<MyValue>>) -> Value {
        let Some(entry) = value else {
            return Value::Array(Some(vec![Value::Null; self.members.len()]));
        };
        let ValueObject::ZSet(set) = entry.value.data else {
            return ProtocolError::WrongType.into();
        };

        // Read one consistent view of the member index. Fill the reply directly
        // and leave score formatting to the codec after the lock is released.
        let mut scores = Vec::with_capacity(self.members.len());
        let set = set.lock();
        for member in &self.members {
            scores.push(set.zscore(member).map_or(Value::Null, Value::Double));
        }
        Value::Array(Some(scores))
    }
}

pub struct ZMScoreCommand;

impl ReadRaftCommand for ZMScoreCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError> {
        let (key, members) = super::parse_key_members(items, "zmscore")?;
        Ok(ReadOperation::ZMScore(ZMScoreParams { key, members }))
    }
}

#[async_trait]
impl Command for ZMScoreCommand {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::raft_command::RaftCommandFactory;
    use crate::raft::types::core::structure::sorted_set::SortedSet;
    use crate::raft::types::entry::request::Operation;
    use parking_lot::Mutex;
    use std::sync::Arc;

    #[test]
    fn zmscore_parses_binary_members_as_one_read_and_shares_their_bytes() {
        let key = Bytes::from_static(b"z\0\xff");
        let member = Bytes::from(vec![0, 0xff, b'\r', b'\n']);
        let args = [
            Value::SimpleString("zMsCoRe".into()),
            Value::BulkString(Some(key.clone())),
            Value::BulkString(Some(member.clone())),
            Value::BulkString(Some(Bytes::new())),
            Value::SimpleString("WITHSCORES".into()),
            Value::BulkString(Some(member.clone())),
        ];
        let Operation::Read(ReadOperation::ZMScore(params)) =
            RaftCommandFactory::init_lua().parse_request(&args).unwrap()
        else {
            panic!("expected a single ZMSCORE read");
        };
        assert_eq!(params.key(), &key);
        assert_eq!(params.members[0].as_ptr(), member.as_ptr());
        assert_eq!(params.members[3].as_ptr(), member.as_ptr());

        let mut set = SortedSet::new();
        set.zincrby(member, 1.5);
        set.zincrby(Bytes::new(), f64::NEG_INFINITY);
        let reply = params.execute(Some(EntrySnapshot {
            value: MyValue::new(ValueObject::ZSet(Arc::new(Mutex::new(set)))),
            expire_at: Some(100),
        }));
        assert_eq!(
            reply.encode_proto(2),
            b"*4\r\n$3\r\n1.5\r\n$4\r\n-inf\r\n$-1\r\n$3\r\n1.5\r\n"
        );
        assert_eq!(
            reply.encode_proto(3),
            b"*4\r\n,1.5\r\n,-inf\r\n_\r\n,1.5\r\n"
        );
    }

    #[test]
    fn zmscore_requires_a_key_and_at_least_one_string_member() {
        let args = ["ZMSCORE", "key", "member"].map(|arg| Value::BulkString(Some(arg.into())));
        for count in 0..3 {
            assert_eq!(
                ZMScoreCommand.raft_request(&args[..count]).unwrap_err(),
                ProtocolError::WrongArgCount("zmscore")
            );
        }
        for (index, name) in [(1, "key"), (2, "member")] {
            let mut invalid = args.clone();
            invalid[index] = Value::Null;
            assert_eq!(
                ZMScoreCommand.raft_request(&invalid).unwrap_err(),
                ProtocolError::InvalidArgument(name)
            );
        }
        let ReadOperation::ZMScore(params) = ZMScoreCommand.read_operation(&args).unwrap() else {
            panic!("expected ZMSCORE");
        };
        assert_eq!(params.execute(None).encode_proto(2), b"*1\r\n$-1\r\n");
        assert_eq!(params.execute(None).encode_proto(3), b"*1\r\n_\r\n");
    }
}
