//! ZREVRANGE key start stop [WITHSCORES]

use super::zrange::{ZRangeParams, parse_limit, parse_rank_spec};
use crate::error::{CacheCatError, ProtocolError};
use crate::protocol::command::{Client, Command};
use crate::protocol::option_eq;
use crate::protocol::raft_command::ReadRaftCommand;
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::entry::read_operation::ReadOperation;
use crate::raft::types::entry::request::{Operation, RedisOperation};
use async_trait::async_trait;

pub struct ZRevRangeCommand;

impl ReadRaftCommand for ZRevRangeCommand {
    fn read_operation(&self, items: &[Value]) -> Result<ReadOperation, ProtocolError> {
        let [_, key, start, stop, options @ ..] = items else {
            return Err(ProtocolError::WrongArgCount("zrevrange"));
        };
        let key = key
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;

        let (with_scores, limit) = parse_reverse_options(options)?;
        Ok(ReadOperation::ZRange(ZRangeParams {
            key,
            spec: parse_rank_spec(start, stop, limit)?,
            reverse: true,
            limit: None,
            with_scores,
        }))
    }
}

/// Both legacy reverse ranges have a fixed mode and direction. Redis checks
/// the options before either bound and lets the last LIMIT win.
pub(super) fn parse_reverse_options(
    options: &[Value],
) -> Result<(bool, Option<(i64, i64)>), ProtocolError> {
    let mut with_scores = false;
    let mut limit = None;
    let mut index = 0;
    while let Some(arg) = options.get(index) {
        let option = match arg {
            Value::BulkString(Some(bytes)) | Value::VerbatimString { data: bytes, .. } => {
                bytes.as_ref()
            }
            Value::SimpleString(text) => text.as_bytes(),
            _ => return Err(ProtocolError::SyntaxError),
        };
        if option_eq(option, b"WITHSCORES") {
            with_scores = true;
            index += 1;
        } else if option_eq(option, b"LIMIT") {
            limit = Some(parse_limit(&options[index + 1..])?);
            index += 3;
        } else {
            return Err(ProtocolError::SyntaxError);
        }
    }
    Ok((with_scores, limit))
}

#[async_trait]
impl Command for ZRevRangeCommand {
    async fn execute(
        &self,
        client: &mut Client,
        items: &[Value],
        server: &RedisServer,
    ) -> Result<Value, CacheCatError> {
        execute_reverse_range(self, client, items, server).await
    }
}

pub(super) async fn execute_reverse_range(
    command: &impl ReadRaftCommand,
    client: &mut Client,
    items: &[Value],
    server: &RedisServer,
) -> Result<Value, CacheCatError> {
    if let Some(queue) = client.transaction_queue.as_mut() {
        use ProtocolError::{NotAnInteger, Response, SyntaxError};

        // Only arity is checked at queue time. Syntax and numeric errors
        // have deterministic replies and occupy their own slot in EXEC.
        queue.push(match command.raft_request(items) {
            Ok(op) => op,
            Err(e @ (NotAnInteger | SyntaxError | Response(_))) => {
                Operation::Redis(RedisOperation::RedisReply(e.into()))
            }
            Err(e) => return Err(e.into()),
        });
        return Ok(Value::queued());
    }
    server
        .app
        .read(command.read_operation(items)?, client.db_number)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mocha::EntrySnapshot;
    use crate::protocol::raft_command::{RaftCommand, RaftCommandFactory};
    use crate::protocol::zset::zrange::ZRangeSpec;
    use crate::raft::types::core::mocha::core::MyValue;
    use crate::raft::types::core::mocha::read_command::ReadCommand;
    use crate::raft::types::core::structure::sorted_set::SortedSet;
    use crate::raft::types::core::value_object::ValueObject;
    use bytes::Bytes;
    use parking_lot::Mutex;
    use std::sync::Arc;

    fn args(parts: &[&'static str]) -> Vec<Value> {
        parts
            .iter()
            .map(|s| Value::BulkString(Some((*s).into())))
            .collect()
    }

    fn params(parts: &[&'static str]) -> ZRangeParams {
        let ReadOperation::ZRange(query) = ZRevRangeCommand.read_operation(&args(parts)).unwrap()
        else {
            panic!("expected a ZRANGE read");
        };
        query
    }

    #[test]
    fn zrevrange_reuses_the_serialized_reverse_rank_read() {
        let factory = RaftCommandFactory::init_lua();
        let mut items = args(&[
            "zReVrAnGe",
            "",
            "-9223372036854775808",
            "9223372036854775807",
            "wItHsCoReS",
            "WITHSCORES\0suffix",
        ]);
        items[1] = Value::BulkString(Some(Bytes::from_static(b"k\0\xff")));
        let op = factory.parse_request(&items).unwrap();
        let Operation::Read(ReadOperation::ZRange(query)) = &op else {
            panic!("expected a single-key rank read");
        };
        assert_eq!(query.key().as_ref(), b"k\0\xff");
        assert!(matches!(
            query.spec,
            ZRangeSpec::Rank {
                start: i64::MIN,
                stop: i64::MAX
            }
        ));
        assert!(query.reverse && query.with_scores);
        assert_eq!(query.limit, None);

        items[0] = Value::SimpleString("ZRANGE".into());
        items[5] = Value::SimpleString("REV".into());
        let equivalent = factory.parse_request(&items).unwrap();
        assert_eq!(
            bincode2::serialize(&op).unwrap(),
            bincode2::serialize(&equivalent).unwrap()
        );
    }

    #[test]
    fn zrevrange_validates_options_before_canonical_ranks() {
        let short = args(&["ZREVRANGE", "z", "0"]);
        for n in 0..=short.len() {
            assert_eq!(
                ZRevRangeCommand.raft_request(&short[..n]).unwrap_err(),
                ProtocolError::WrongArgCount("zrevrange")
            );
        }
        for invalid in [
            "",
            "+1",
            "01",
            "-0",
            " 1",
            "1\0",
            "1.0",
            "-9223372036854775809",
            "9223372036854775808",
        ] {
            for (start, stop) in [(invalid, "-1"), ("0", invalid)] {
                assert_eq!(
                    ZRevRangeCommand
                        .raft_request(&args(&["ZREVRANGE", "z", start, stop]))
                        .unwrap_err(),
                    ProtocolError::NotAnInteger
                );
            }
        }
        for option in [
            "REV",
            "BYSCORE",
            "BYLEX",
            "WITHSCORE",
            "WITH\0SCORES",
            "LIMIT",
            "unknown",
        ] {
            assert_eq!(
                ZRevRangeCommand
                    .raft_request(&args(&["ZREVRANGE", "z", "invalid", "0", option]))
                    .unwrap_err(),
                ProtocolError::SyntaxError,
                "{option:?}"
            );
        }
        let limit = |parts: &[&'static str]| {
            let mut items = args(&["ZREVRANGE", "z", "0", "-1", "LIMIT"]);
            items.extend(args(parts));
            ZRevRangeCommand.raft_request(&items)
        };
        assert_eq!(limit(&["bad"]).unwrap_err(), ProtocolError::SyntaxError);
        assert_eq!(
            limit(&["bad", "-1"]).unwrap_err(),
            ProtocolError::NotAnInteger
        );
        assert_eq!(
            limit(&["0", "1"]).unwrap_err().to_string(),
            "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX"
        );
        assert!(limit(&["0", "2", "limit", "7", "-1"]).is_ok());
    }

    #[test]
    fn zrevrange_uses_reverse_byte_order_for_ties_and_shares_member_bytes() {
        let binary = Bytes::from(vec![0xff]);
        let mut set = SortedSet::new();
        for (member, score) in [
            (Bytes::new(), f64::NEG_INFINITY),
            ("a\0".into(), 1.5),
            (binary.clone(), 1.5),
            ("a".into(), 1.5),
            ("top".into(), f64::INFINITY),
        ] {
            set.zincrby(member, score).unwrap();
        }
        let snapshot = EntrySnapshot {
            value: MyValue::new(ValueObject::ZSet(Arc::new(Mutex::new(set)))),
            expire_at: Some(100),
        };
        let read = |options: &[&'static str]| params(options).execute(Some(snapshot.clone()));
        let reply = read(&["ZREVRANGE", "z", "1", "-2"]);
        assert_eq!(
            reply.encode(),
            b"*3\r\n$1\r\n\xff\r\n$2\r\na\0\r\n$1\r\na\r\n"
        );
        let Value::Array(Some(values)) = reply else {
            panic!("expected members")
        };
        assert_eq!(values.capacity(), values.len());
        let Value::BulkString(Some(first)) = &values[0] else {
            panic!("expected bulk string")
        };
        assert_eq!(first.as_ptr(), binary.as_ptr());
        let scored = read(&["ZREVRANGE", "z", "-99", "1", "WITHSCORES"]);
        assert_eq!(
            scored.encode_proto(2),
            b"*4\r\n$3\r\ntop\r\n$3\r\ninf\r\n$1\r\n\xff\r\n$3\r\n1.5\r\n"
        );
        assert_eq!(
            scored.encode_proto(3),
            b"*2\r\n*2\r\n$3\r\ntop\r\n,inf\r\n*2\r\n$1\r\n\xff\r\n,1.5\r\n"
        );
        let Value::MemberScores(pairs) = scored else {
            panic!("expected member and score pairs")
        };
        assert_eq!(pairs.capacity(), pairs.len());
        assert_eq!(pairs[1].0.as_ptr(), binary.as_ptr());
        assert_eq!(
            read(&["ZREVRANGE", "z", "-1", "99"]).encode(),
            b"*1\r\n$0\r\n\r\n"
        );
        for (start, stop) in [("4", "3"), ("0", "-6"), ("5", "6")] {
            assert_eq!(
                read(&["ZREVRANGE", "z", start, stop, "WITHSCORES"]).encode(),
                b"*0\r\n"
            );
        }
    }
}
