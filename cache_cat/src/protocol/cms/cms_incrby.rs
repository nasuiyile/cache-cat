use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::{EntrySnapshot, MochaOperation};
use crate::protocol::cms::KEY_NOT_FOUND;
use crate::protocol::command::{Client, Command};
use crate::protocol::raft_command::RaftCommand;
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::cas::ComputeCommand;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::count_min_sketch::{CountMinSketch, IncrementError};
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::request::Operation;
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::fmt;

/// What an item gets in its place in the reply when the sketch has no room
/// for its increment, in the total count or in one of the item's counters.
const OVERFLOW: &str = "CMS: INCRBY overflow";

/// The same for a decrement that is more than the total count or one of the
/// item's counters holds.
const UNDERFLOW: &str = "CMS: INCRBY underflow";

/// What is wrong with the first increment that cannot be used.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncrementArgError {
    /// Not an integer as Redis reads one.
    Unparsable,
    /// The smallest 64-bit integer: it has no positive counterpart, and no
    /// counter can hold that much.
    Invalid,
}

impl IncrementArgError {
    fn message(self) -> &'static str {
        match self {
            Self::Unparsable => "CMS: Cannot parse number",
            Self::Invalid => "CMS: invalid increment",
        }
    }
}

/// One increment, which may be negative. `parseIncrByArgs` checks each one
/// for both faults before it looks at the next, so the first bad increment
/// decides the reply.
fn parse_increment(arg: &Value) -> Result<i64, IncrementArgError> {
    match arg.parse_canonical_i64() {
        None => Err(IncrementArgError::Unparsable),
        Some(i64::MIN) => Err(IncrementArgError::Invalid),
        Some(value) => Ok(value),
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct CmsIncrByReq {
    pub key: Bytes,
    /// The items and their increments, in argument order. An item may come
    /// more than once; each time counts on from the one before.
    ///
    /// `Err` holds the reply for an increment that cannot be used. RedisBloom
    /// looks at the key before it reads the increments, so the error is
    /// decided while parsing but sent only once the key turns out to hold a
    /// sketch.
    pub increments: Result<Vec<(Bytes, i64)>, IncrementArgError>,
}

impl fmt::Display for CmsIncrByReq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CmsIncrByReq {{ key: {}, increments: {:?} }}",
            String::from_utf8_lossy(&self.key),
            self.increments,
        )
    }
}

impl CmsIncrByReq {
    /// CMS.INCRBY key item increment [item increment ...]
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        // At least one pair, and no item without an increment.
        if items.len() < 4 || items.len() % 2 == 1 {
            return Err(ProtocolError::WrongArgCount("cms.incrby"));
        }

        let key = items[1]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;

        let pairs = items[2..].chunks_exact(2);
        let mut increments = Vec::with_capacity(pairs.len());
        for pair in pairs {
            let item = pair[0]
                .string_bytes_clone()
                .ok_or(ProtocolError::InvalidArgument("item"))?;
            match parse_increment(&pair[1]) {
                Ok(value) => increments.push((item, value)),
                Err(error) => {
                    let increments = Err(error);
                    return Ok(Self { key, increments });
                }
            }
        }

        let increments = Ok(increments);
        Ok(Self { key, increments })
    }

    /// Counts the pairs one after another, as `CMSketch_IncrBy` does. Each
    /// gets the new estimate of its item in the reply. A pair the sketch
    /// refuses gets an error in its place and changes nothing; the pairs
    /// before and after it are counted all the same.
    ///
    /// Returns whether the sketch changed along with the reply.
    fn count(increments: &[(Bytes, i64)], sketch: &mut CountMinSketch) -> (bool, Value) {
        let mut changed = false;
        let estimates = increments
            .iter()
            .map(|(item, value)| match sketch.incr_by(item, *value) {
                Ok(estimate) => {
                    // An increment of zero only reads the estimate.
                    changed |= *value != 0;
                    // No counter holds more than `i64::MAX`.
                    Value::Integer(estimate as i64)
                }
                Err(IncrementError::Overflow) => ProtocolError::response(OVERFLOW).into(),
                Err(IncrementError::Underflow) => ProtocolError::response(UNDERFLOW).into(),
            })
            .collect();
        (changed, Value::Array(Some(estimates)))
    }
}

pub struct CmsIncrByCommand;

impl RaftCommand for CmsIncrByCommand {
    fn raft_request(&self, items: &[Value]) -> Result<Operation, ProtocolError> {
        Ok(Operation::Base(BaseOperation::CmsIncrBy(
            CmsIncrByReq::parse(items)?,
        )))
    }
}

#[async_trait]
impl Command for CmsIncrByCommand {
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

        let operation = self.raft_request(items)?;

        server.app.write(operation, client.db_number).await
    }
}

impl ComputeCommand for CmsIncrByReq {
    fn key(&self) -> &Bytes {
        &self.key
    }

    fn into_base_op(self) -> BaseOperation {
        BaseOperation::CmsIncrBy(self)
    }

    fn mutate(
        self,
        entry: EntrySnapshot<MyValue>,
        _write_clock: u64,
    ) -> (MochaOperation<MyValue>, Value) {
        let ValueObject::CountMin(sketch) = &entry.value.data else {
            return (MochaOperation::Abort, ProtocolError::WrongType.into());
        };
        let increments = match self.increments {
            Ok(increments) => increments,
            Err(error) => {
                return (
                    MochaOperation::Abort,
                    ProtocolError::response(error.message()).into(),
                );
            }
        };
        let (changed, reply) = Self::count(&increments, &mut sketch.write());
        // Abort is only correct when no counter changed: during a snapshot
        // the write goes to a private copy that Abort throws away, while other
        // replicas change the live value in place. An error in the reply does
        // not mean that nothing was written, since the other pairs of the
        // command are counted.
        if !changed {
            return (MochaOperation::Abort, reply);
        }

        let expire = entry.get_expire_policy();
        (
            MochaOperation::Insert {
                value: entry.value,
                expire,
            },
            reply,
        )
    }

    /// CMS.INCRBY does not create a sketch.
    fn init(self) -> (MochaOperation<MyValue>, Value) {
        (
            MochaOperation::Abort,
            ProtocolError::response(KEY_NOT_FOUND).into(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ARITY: &str = "ERR wrong number of arguments for 'cms.incrby' command";
    const UNPARSABLE: &str = "CMS: Cannot parse number";
    const INVALID: &str = "CMS: invalid increment";

    fn parse(args: &[&str]) -> Result<CmsIncrByReq, String> {
        let items = args
            .iter()
            .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
            .collect::<Vec<_>>();
        CmsIncrByReq::parse(&items).map_err(|error| error.to_string())
    }

    /// The pairs in the log entry, or the reply it holds back until the key
    /// has been looked at.
    fn increments(pairs: &[&str]) -> Result<Vec<(String, i64)>, &'static str> {
        let args = [&["CMS.INCRBY", "sketch"][..], pairs].concat();
        let request = parse(&args).unwrap_or_else(|error| panic!("{args:?}: {error}"));
        assert_eq!(request.key, "sketch");
        request
            .increments
            .map(|increments| {
                increments
                    .into_iter()
                    .map(|(item, value)| (String::from_utf8(item.to_vec()).unwrap(), value))
                    .collect()
            })
            .map_err(IncrementArgError::message)
    }

    fn pairs(pairs: &[(&str, i64)]) -> Result<Vec<(String, i64)>, &'static str> {
        Ok(pairs
            .iter()
            .map(|(item, value)| (item.to_string(), *value))
            .collect())
    }

    #[test]
    fn arguments_after_the_key_are_one_or_more_pairs() {
        for args in [
            &["CMS.INCRBY"][..],
            &["CMS.INCRBY", "k"],
            &["CMS.INCRBY", "k", "a"],
            &["CMS.INCRBY", "k", "a", "1", "b"],
            &["CMS.INCRBY", "k", "a", "1", "b", "2", "c"],
            // The count is checked before any increment is read.
            &["CMS.INCRBY", "k", "x"],
            &["CMS.INCRBY", "k", "a", "x", "b"],
        ] {
            assert_eq!(parse(args).unwrap_err(), ARITY, "{args:?}");
        }
        assert_eq!(increments(&["a", "1"]), pairs(&[("a", 1)]));
        let many = ["a", "1"].repeat(1000);
        assert_eq!(increments(&many), pairs(&[("a", 1); 1000]));
        // The command in any case.
        let request = parse(&["cms.incrby", "k", "a", "5"]).unwrap();
        assert_eq!(request.key, "k");
        assert_eq!(request.increments, Ok(vec![(Bytes::from_static(b"a"), 5)]));
    }

    #[test]
    fn pairs_are_kept_in_argument_order_with_their_repeats() {
        assert_eq!(
            increments(&["b", "2", "a", "-1", "b", "0", "", "7", "a", "3"]),
            pairs(&[("b", 2), ("a", -1), ("b", 0), ("", 7), ("a", 3)])
        );
        // An item is any bytes: a number or the text of an option is one too.
        assert_eq!(
            increments(&["5", "5", "CELL_SIZE", "8", "-1", "1"]),
            pairs(&[("5", 5), ("CELL_SIZE", 8), ("-1", 1)])
        );
        let items = [
            Value::BulkString(Some(Bytes::from_static(b"CMS.INCRBY"))),
            Value::BulkString(Some(Bytes::from_static(b"k"))),
            Value::BulkString(Some(Bytes::from_static(b"\0\xff\r\n"))),
            Value::BulkString(Some(Bytes::from_static(b"1"))),
        ];
        let request = CmsIncrByReq::parse(&items).unwrap();
        let binary = Bytes::from_static(b"\0\xff\r\n");
        assert_eq!(request.increments, Ok(vec![(binary, 1)]));
    }

    #[test]
    fn an_increment_is_a_64_bit_integer_as_redis_reads_one() {
        assert_eq!(
            increments(&["a", "9223372036854775807"]),
            pairs(&[("a", i64::MAX)])
        );
        // One above the smallest integer is the largest decrement.
        assert_eq!(
            increments(&["a", "-9223372036854775807"]),
            pairs(&[("a", i64::MIN + 1)])
        );
        assert_eq!(increments(&["a", "0"]), pairs(&[("a", 0)]));
        for increment in [
            "",
            " 1",
            "1 ",
            "1\0",
            "+1",
            "01",
            "-0",
            "1.0",
            "1e3",
            "0x10",
            "one",
            "--1",
            "-",
            // Out of range in either direction.
            "9223372036854775808",
            "-9223372036854775809",
            "99999999999999999999999",
        ] {
            assert_eq!(
                increments(&["a", increment]),
                Err(UNPARSABLE),
                "{increment:?}"
            );
            assert_eq!(
                increments(&["a", "1", "b", increment, "c", "2"]),
                Err(UNPARSABLE),
                "{increment:?}"
            );
        }
    }

    #[test]
    fn the_smallest_integer_is_not_an_increment() {
        let smallest = "-9223372036854775808";
        assert_eq!(increments(&["a", smallest]), Err(INVALID));
        assert_eq!(increments(&["a", "1", "b", smallest]), Err(INVALID));
    }

    #[test]
    fn the_first_bad_increment_decides_the_reply() {
        let smallest = "-9223372036854775808";
        assert_eq!(increments(&["a", smallest, "b", "x"]), Err(INVALID));
        assert_eq!(increments(&["a", "x", "b", smallest]), Err(UNPARSABLE));
        assert_eq!(
            increments(&["a", "1", "b", "x", "c", smallest]),
            Err(UNPARSABLE)
        );
        assert_eq!(
            increments(&["a", "1", "b", smallest, "c", "x"]),
            Err(INVALID)
        );
    }

    #[test]
    fn an_error_held_in_the_log_entry_is_the_reply_for_a_sketch_only() {
        for (error, reply) in [
            (IncrementArgError::Unparsable, UNPARSABLE),
            (IncrementArgError::Invalid, INVALID),
        ] {
            let request = CmsIncrByReq {
                key: Bytes::from_static(b"sketch"),
                increments: Err(error),
            };
            // No `ERR` in front: RedisBloom sends these as they are.
            assert_eq!(error.message(), reply);
            // A missing key is reported before the increments are.
            let (operation, sent) = request.init();
            assert!(matches!(operation, MochaOperation::Abort));
            assert_eq!(sent.encode(), b"-CMS: key does not exist\r\n");
        }
    }

    #[test]
    fn each_pair_gets_its_estimate_or_its_error_in_the_reply() {
        let entry = |item: &'static str, value| (Bytes::from_static(item.as_bytes()), value);
        let mut sketch = CountMinSketch::new(1000, 5, 1).unwrap();
        let (changed, reply) = CmsIncrByReq::count(
            &[
                entry("a", 200),
                entry("a", 100),
                entry("b", 3),
                entry("b", -4),
                entry("a", -50),
                entry("a", 0),
            ],
            &mut sketch,
        );
        assert!(changed);
        let expected = "*6\r\n:200\r\n-CMS: INCRBY overflow\r\n:3\r\n-CMS: INCRBY underflow\r\n:150\r\n:150\r\n";
        assert_eq!(String::from_utf8(reply.encode_proto(2)).unwrap(), expected);
        assert_eq!(String::from_utf8(reply.encode_proto(3)).unwrap(), expected);
        assert_eq!(sketch.count(), 153);

        // Nothing was written when every pair was refused or was zero.
        let before = sketch.clone();
        let (changed, reply) = CmsIncrByReq::count(
            &[
                entry("a", 106),
                entry("c", -1),
                entry("a", 0),
                entry("c", 0),
            ],
            &mut sketch,
        );
        assert!(!changed);
        assert_eq!(
            String::from_utf8(reply.encode()).unwrap(),
            "*4\r\n-CMS: INCRBY overflow\r\n-CMS: INCRBY underflow\r\n:150\r\n:0\r\n"
        );
        assert_eq!(sketch, before);

        // A log entry is not trusted to hold only what the parser lets
        // through: the smallest integer is a decrement no sketch can take.
        let (changed, reply) = CmsIncrByReq::count(&[entry("a", i64::MIN)], &mut sketch);
        assert!(!changed);
        assert_eq!(reply.encode(), b"*1\r\n-CMS: INCRBY underflow\r\n");
        assert_eq!(sketch, before);
    }
}
