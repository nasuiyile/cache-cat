use crate::error::{CacheCatError, ProtocolError};
use crate::mocha::{EntrySnapshot, ExpirePolicy, MochaOperation};
use crate::protocol::command::{Client, Command};
use crate::protocol::raft_command::RaftCommand;
use crate::raft::network::redis_server::RedisServer;
use crate::raft::types::core::mocha::cas::ComputeCommand;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::tdigest::{
    TDIGEST_DEFAULT_COMPRESSION, TDIGEST_MAX_COMPRESSION, TDigest,
};
use crate::raft::types::core::value_object::ValueObject;
use crate::raft::types::entry::base_operation::BaseOperation;
use crate::raft::types::entry::request::Operation;
use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;

/// The reply when the key already holds a t-digest.
const KEY_EXISTS: &str = "ERR T-Digest: key already exists";

/// RedisBloom sends this when `td_init` gives no digest, whether the
/// compression is beyond what `t-digest-c` accepts or the allocation failed.
/// Only the first can happen here.
const ALLOCATION_FAILED: &str = "ERR T-Digest: allocation failed";

/// What is wrong with the `COMPRESSION compression` arguments, in the order
/// `TDigestSketch_Create` finds it.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompressionError {
    /// Neither of the two arguments spells COMPRESSION.
    WrongKeyword,
    /// The value is not an integer.
    Unparsable,
    /// The value is zero or negative.
    NotPositive,
    /// The value is above `TDIGEST_MAX_COMPRESSION`.
    TooLarge,
}

impl CompressionError {
    fn message(self) -> &'static str {
        match self {
            Self::WrongKeyword => "ERR T-Digest: wrong keyword",
            Self::Unparsable => "ERR T-Digest: error parsing compression parameter",
            Self::NotPositive => {
                "ERR T-Digest: compression parameter needs to be a positive integer"
            }
            Self::TooLarge => ALLOCATION_FAILED,
        }
    }
}

/// The two arguments after the key. `RMUtil_ArgIndex` only tells RedisBloom
/// that one of them spells COMPRESSION, in any case; the value is read from
/// the second one wherever the name stands. So `100 COMPRESSION` has the
/// keyword and a value that does not parse.
fn resolve_compression(first: &Value, second: &Value) -> Result<u32, CompressionError> {
    let is_keyword = |arg: &Value| {
        arg.string_bytes_clone()
            .is_some_and(|arg| arg.eq_ignore_ascii_case(b"COMPRESSION"))
    };
    if !is_keyword(first) && !is_keyword(second) {
        return Err(CompressionError::WrongKeyword);
    }
    let compression = second
        .parse_canonical_i64()
        .ok_or(CompressionError::Unparsable)?;
    if compression <= 0 {
        return Err(CompressionError::NotPositive);
    }
    u32::try_from(compression)
        .ok()
        .filter(|compression| *compression <= TDIGEST_MAX_COMPRESSION)
        .ok_or(CompressionError::TooLarge)
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct TDigestCreateReq {
    pub key: Bytes,
    /// The log entry carries the resolved compression, so a replica never
    /// fills in a default of its own.
    ///
    /// `Err` holds the reply for bad arguments after the key. RedisBloom looks
    /// at the key before it reads them, so the error is decided while parsing
    /// but sent only once the key turns out to be free.
    pub compression: Result<u32, CompressionError>,
}

impl fmt::Display for TDigestCreateReq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "TDigestCreateReq {{ key: {}, compression: {:?} }}",
            String::from_utf8_lossy(&self.key),
            self.compression,
        )
    }
}

impl TDigestCreateReq {
    /// TDIGEST.CREATE key [COMPRESSION compression]
    fn parse(items: &[Value]) -> Result<Self, ProtocolError> {
        // The option is a pair: a third argument alone is refused, and so is
        // anything after the pair.
        if items.len() != 2 && items.len() != 4 {
            return Err(ProtocolError::WrongArgCount("tdigest.create"));
        }

        let key = items[1]
            .string_bytes_clone()
            .ok_or(ProtocolError::InvalidArgument("key"))?;

        let compression = match &items[2..] {
            [first, second] => resolve_compression(first, second),
            _ => Ok(TDIGEST_DEFAULT_COMPRESSION),
        };

        Ok(Self { key, compression })
    }
}

pub struct TDigestCreateCommand;

impl RaftCommand for TDigestCreateCommand {
    fn raft_request(&self, items: &[Value]) -> Result<Operation, ProtocolError> {
        Ok(Operation::Base(BaseOperation::TDigestCreate(
            TDigestCreateReq::parse(items)?,
        )))
    }
}

#[async_trait]
impl Command for TDigestCreateCommand {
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

impl ComputeCommand for TDigestCreateReq {
    fn key(&self) -> &Bytes {
        &self.key
    }

    fn into_base_op(self) -> BaseOperation {
        BaseOperation::TDigestCreate(self)
    }

    /// TDIGEST.CREATE only creates: a key that holds anything is left as it
    /// is, and that is reported before any error in the arguments.
    fn mutate(
        self,
        entry: EntrySnapshot<MyValue>,
        _write_clock: u64,
    ) -> (MochaOperation<MyValue>, Value) {
        let error = match &entry.value.data {
            ValueObject::TDigest(_) => ProtocolError::response(KEY_EXISTS),
            _ => ProtocolError::WrongType,
        };
        (MochaOperation::Abort, error.into())
    }

    fn init(self) -> (MochaOperation<MyValue>, Value) {
        let refused = |message: &'static str| {
            (
                MochaOperation::Abort,
                ProtocolError::response(message).into(),
            )
        };
        let compression = match self.compression {
            Ok(compression) => compression,
            Err(error) => return refused(error.message()),
        };
        // `parse` lets no compression through that the digest refuses, but a
        // log entry is not trusted to have come from it.
        let Ok(digest) = TDigest::new(compression) else {
            return refused(ALLOCATION_FAILED);
        };
        (
            MochaOperation::Insert {
                value: MyValue::new(ValueObject::TDigest(Arc::new(RwLock::new(digest)))),
                expire: ExpirePolicy::Persistent,
            },
            Value::ok(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ARITY: &str = "ERR wrong number of arguments for 'tdigest.create' command";

    fn parse(args: &[&str]) -> Result<TDigestCreateReq, String> {
        let items = args
            .iter()
            .map(|arg| Value::BulkString(Some(Bytes::copy_from_slice(arg.as_bytes()))))
            .collect::<Vec<_>>();
        TDigestCreateReq::parse(&items).map_err(|error| error.to_string())
    }

    /// The compression in the log entry, or the reply it holds back until the
    /// key has been looked at.
    fn compression(args: &[&str]) -> Result<u32, &'static str> {
        let request = parse(args).unwrap_or_else(|error| panic!("{args:?}: {error}"));
        assert_eq!(request.key, args[1].as_bytes());
        request.compression.map_err(CompressionError::message)
    }

    #[test]
    fn compression_defaults_to_100_and_is_resolved_into_the_log_entry() {
        assert_eq!(compression(&["TDIGEST.CREATE", "t"]), Ok(100));
        assert_eq!(
            compression(&["TDIGEST.CREATE", "t", "COMPRESSION", "250"]),
            Ok(250)
        );
        // Any case; the limits themselves are accepted.
        assert_eq!(
            compression(&["tdigest.create", "t", "Compression", "1"]),
            Ok(1)
        );
        assert_eq!(
            compression(&["TDIGEST.CREATE", "t", "compression", "357913939"]),
            Ok(357_913_939)
        );
    }

    #[test]
    fn argument_count_is_two_or_four() {
        for args in [
            &["TDIGEST.CREATE"][..],
            &["TDIGEST.CREATE", "t", "COMPRESSION"],
            &["TDIGEST.CREATE", "t", "100"],
            &["TDIGEST.CREATE", "t", "COMPRESSION", "100", "extra"],
            &[
                "TDIGEST.CREATE",
                "t",
                "COMPRESSION",
                "100",
                "COMPRESSION",
                "100",
            ],
        ] {
            assert_eq!(parse(args).unwrap_err(), ARITY, "{args:?}");
        }
    }

    #[test]
    fn one_of_the_two_arguments_must_spell_the_keyword() {
        for args in [
            &["TDIGEST.CREATE", "t", "COMPRESS", "100"][..],
            &["TDIGEST.CREATE", "t", "COMPRESSIONS", "100"],
            &["TDIGEST.CREATE", "t", "COMPRESSION ", "100"],
            &["TDIGEST.CREATE", "t", "COMPRESSION\0", "100"],
            &["TDIGEST.CREATE", "t", "", "100"],
            &["TDIGEST.CREATE", "t", "100", "200"],
            // Not even a bad value is looked at without the keyword.
            &["TDIGEST.CREATE", "t", "SIZE", "many"],
        ] {
            assert_eq!(
                compression(args),
                Err("ERR T-Digest: wrong keyword"),
                "{args:?}"
            );
        }
        // The keyword counts in the value position too, but the value is
        // still read from there.
        for args in [
            &["TDIGEST.CREATE", "t", "100", "COMPRESSION"][..],
            &["TDIGEST.CREATE", "t", "COMPRESSION", "compression"],
        ] {
            assert_eq!(
                compression(args),
                Err("ERR T-Digest: error parsing compression parameter"),
                "{args:?}"
            );
        }
        // A key that spells the keyword is not one of the two arguments.
        assert_eq!(
            compression(&["TDIGEST.CREATE", "COMPRESSION", "x", "100"]),
            Err("ERR T-Digest: wrong keyword")
        );
    }

    #[test]
    fn compression_follows_the_module_canonical_integer_rules() {
        for number in [
            "",
            "+8",
            "08",
            "-0",
            " 8",
            "8 ",
            "8\0",
            "8.0",
            "1e2",
            "eight",
            "9223372036854775808",
        ] {
            assert_eq!(
                compression(&["TDIGEST.CREATE", "t", "COMPRESSION", number]),
                Err("ERR T-Digest: error parsing compression parameter"),
                "{number:?}"
            );
        }
    }

    #[test]
    fn compression_must_be_positive_and_within_the_capacity_limit() {
        for number in ["0", "-1", "-100", "-9223372036854775808"] {
            assert_eq!(
                compression(&["TDIGEST.CREATE", "t", "COMPRESSION", number]),
                Err("ERR T-Digest: compression parameter needs to be a positive integer"),
                "{number}"
            );
        }
        // One above the limit, above a C `int`, above 32 bits.
        for number in [
            "357913940",
            "2147483648",
            "4294967396",
            "9223372036854775807",
        ] {
            assert_eq!(
                compression(&["TDIGEST.CREATE", "t", "COMPRESSION", number]),
                Err("ERR T-Digest: allocation failed"),
                "{number}"
            );
        }
    }

    #[test]
    fn a_log_entry_with_a_compression_the_digest_refuses_creates_nothing() {
        for compression in [0, TDIGEST_MAX_COMPRESSION + 1] {
            let request = TDigestCreateReq {
                key: Bytes::from_static(b"t"),
                compression: Ok(compression),
            };
            let (operation, reply) = request.init();
            assert!(matches!(operation, MochaOperation::Abort));
            assert_eq!(reply.encode(), b"-ERR T-Digest: allocation failed\r\n");
        }
    }
}
