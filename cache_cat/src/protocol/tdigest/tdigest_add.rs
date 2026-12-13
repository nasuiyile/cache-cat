use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::{EntrySnapshot, MochaOperation};
use crate::protocol::command::{Client, Command};
use crate::protocol::common::float::parse_double;
use crate::protocol::raft_command::RaftCommand;
use crate::protocol::tdigest::KEY_NOT_FOUND;
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::cas::ComputeCommand;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::tdigest::TDigest;
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::request::Operation;
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::fmt;

/// RedisBloom sends this for every sample the digest itself refuses.
const OVERFLOW: &str = "ERR T-Digest: overflow detected";

/// What is wrong with the first sample that cannot be added.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum SampleError {
    /// Not a number as Redis reads one, or NaN.
    Unparsable,
    /// An infinity.
    NotFinite,
}

impl SampleError {
    fn message(self) -> &'static str {
        match self {
            Self::Unparsable => "ERR T-Digest: error parsing val parameter",
            Self::NotFinite => "ERR T-Digest: val parameter needs to be a finite number",
        }
    }
}

/// One sample. `TDigestSketch_Add` checks each argument for both faults before
/// it looks at the next, so the first bad argument decides the reply.
fn parse_sample(arg: &Value) -> Result<f64, SampleError> {
    let value = arg
        .string_bytes_clone()
        .and_then(|bytes| parse_double(&bytes))
        .ok_or(SampleError::Unparsable)?;
    if value.is_infinite() {
        return Err(SampleError::NotFinite);
    }
    Ok(value)
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct TDigestAddReq {
    pub key: Bytes,
    /// The samples as doubles, in argument order: every replica adds the same
    /// bits, and eight bytes a sample is less than their text.
    ///
    /// `Err` holds the reply for a sample that cannot be added. RedisBloom
    /// looks at the key before it reads the samples, so the error is decided
    /// while parsing but sent only once the key turns out to hold a digest.
    pub values: Result<Vec<f64>, SampleError>,
}

impl fmt::Display for TDigestAddReq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "TDigestAddReq {{ key: {}, values: {:?} }}",
            String::from_utf8_lossy(&self.key),
            self.values,
        )
    }
}

impl TDigestAddReq {
    /// TDIGEST.ADD key value [value ...]
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        if items.len() < 3 {
            return Err(ProtocolError::WrongArgCount("tdigest.add"));
        }

        let key = items[1]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;

        let values = items[2..].iter().map(parse_sample).collect();

        Ok(Self { key, values })
    }

    /// Adds the samples in order and stops at the first one the digest
    /// refuses, as `TDigestSketch_Add` does: the samples before it stay.
    ///
    /// Returns whether the digest changed along with the reply. A refused
    /// sample can leave it changed even when it is the first, because the
    /// digest may have been compressed to make room for it.
    fn add(values: &[f64], digest: &mut TDigest) -> (bool, Value) {
        let before = (digest.observations(), digest.total_compressions());
        let reply = match values.iter().try_for_each(|value| digest.add(*value)) {
            Ok(()) => Value::ok(),
            Err(_) => ProtocolError::response(OVERFLOW).into(),
        };
        let changed = (digest.observations(), digest.total_compressions()) != before;
        (changed, reply)
    }
}

pub struct TDigestAddCommand;

impl RaftCommand for TDigestAddCommand {
    fn raft_request(&self, items: &[Value]) -> Result<Operation, ProtocolError> {
        Ok(Operation::Base(BaseOperation::TDigestAdd(
            TDigestAddReq::parse(items)?,
        )))
    }
}

#[async_trait]
impl Command for TDigestAddCommand {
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

impl ComputeCommand for TDigestAddReq {
    fn key(&self) -> &Bytes {
        &self.key
    }

    fn into_base_op(self) -> BaseOperation {
        BaseOperation::TDigestAdd(self)
    }

    fn mutate(
        self,
        entry: EntrySnapshot<MyValue>,
        _write_clock: u64,
    ) -> (MochaOperation<MyValue>, Value) {
        let ValueObject::TDigest(digest) = &entry.value.data else {
            return (MochaOperation::Abort, ProtocolError::WrongType.into());
        };
        let values = match self.values {
            Ok(values) => values,
            Err(error) => {
                return (
                    MochaOperation::Abort,
                    ProtocolError::response(error.message()).into(),
                );
            }
        };
        let (changed, reply) = Self::add(&values, &mut digest.write());
        // Abort is only correct when nothing was written: during a snapshot
        // the write goes to a private copy that Abort throws away, while other
        // replicas change the live value in place. An error reply does not
        // mean that nothing was written.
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

    /// TDIGEST.ADD does not create a digest.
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

    const ARITY: &str = "ERR wrong number of arguments for 'tdigest.add' command";
    const UNPARSABLE: &str = "ERR T-Digest: error parsing val parameter";
    const NOT_FINITE: &str = "ERR T-Digest: val parameter needs to be a finite number";

    fn parse(args: &[&str]) -> Result<TDigestAddReq, String> {
        let items = args
            .iter()
            .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
            .collect::<Vec<_>>();
        TDigestAddReq::parse(&items).map_err(|error| error.to_string())
    }

    /// The samples in the log entry, or the reply it holds back until the key
    /// has been looked at.
    fn samples(values: &[&str]) -> Result<Vec<f64>, &'static str> {
        let args = [&["TDIGEST.ADD", "t"][..], values].concat();
        let request = parse(&args).unwrap_or_else(|error| panic!("{args:?}: {error}"));
        assert_eq!(request.key, "t");
        request.values.map_err(SampleError::message)
    }

    #[test]
    fn at_least_one_sample_is_required() {
        for args in [&["TDIGEST.ADD"][..], &["TDIGEST.ADD", "t"]] {
            assert_eq!(parse(args).unwrap_err(), ARITY, "{args:?}");
        }
        assert_eq!(samples(&["1"]), Ok(vec![1.0]));
        let many = vec!["2.5"; 1000];
        assert_eq!(samples(&many), Ok(vec![2.5; 1000]));
    }

    #[test]
    fn samples_are_doubles_in_argument_order() {
        assert_eq!(
            samples(&["3", "-1.5", "3", "0", "1e3", "+.5", "-1.", "0x10", "1E-2"]),
            Ok(vec![3.0, -1.5, 3.0, 0.0, 1000.0, 0.5, -1.0, 16.0, 0.01])
        );
        // The largest and the smallest doubles are samples like any other.
        assert_eq!(
            samples(&[
                "1.7976931348623157e308",
                "-1.7976931348623157e308",
                "5e-324"
            ]),
            Ok(vec![f64::MAX, -f64::MAX, 5e-324])
        );
        // Negative zero keeps its sign in the log entry.
        let zero = samples(&["-0"]).unwrap();
        assert!(zero[0] == 0.0 && zero[0].is_sign_negative());
    }

    #[test]
    fn a_sample_redis_cannot_read_as_a_double_is_a_parse_error() {
        for value in [
            "", " 1", "1 ", "1\0", "abc", "1,5", "1e", "--1", "nan", "NaN", "-nan",
            // Out of range in either direction is not a number to Redis.
            "1e400", "-1e400", "1e-400",
        ] {
            assert_eq!(samples(&[value]), Err(UNPARSABLE), "{value:?}");
            assert_eq!(samples(&["1", value, "2"]), Err(UNPARSABLE), "{value:?}");
        }
    }

    #[test]
    fn an_infinite_sample_is_refused_as_not_finite() {
        for value in ["inf", "-inf", "+inf", "Infinity", "-INFINITY"] {
            assert_eq!(samples(&[value]), Err(NOT_FINITE), "{value:?}");
            assert_eq!(samples(&["1", "2", value]), Err(NOT_FINITE), "{value:?}");
        }
    }

    #[test]
    fn the_first_bad_sample_decides_the_reply() {
        assert_eq!(samples(&["1", "inf", "abc"]), Err(NOT_FINITE));
        assert_eq!(samples(&["1", "abc", "inf"]), Err(UNPARSABLE));
        assert_eq!(samples(&["nan", "inf"]), Err(UNPARSABLE));
        assert_eq!(samples(&["-inf", "nan"]), Err(NOT_FINITE));
    }
}
