use crate::error::ProtocolError;
use crate::mocha::EntrySnapshot;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::tdigest::TDigest;
use crate::raft::types::core::value_object::ValueObject;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub mod tdigest_add;
pub mod tdigest_cdf;
pub mod tdigest_create;
pub mod tdigest_info;
pub mod tdigest_max;
pub mod tdigest_merge;
pub mod tdigest_min;
pub mod tdigest_quantile;

/// The reply of every command that needs a digest when the key is missing
/// (`_TDigest_KeyCheck`). A key of another type is WRONGTYPE instead.
const KEY_NOT_FOUND: &str = "ERR T-Digest: key does not exist";

/// RedisBloom sends this whenever a digest refuses a sample or a centroid.
const OVERFLOW: &str = "ERR T-Digest: overflow detected";

/// What TDIGEST.CREATE replies when `td_init` gives no digest, whether the
/// compression is beyond what `t-digest-c` accepts or the allocation failed.
/// Only the first can happen here.
const ALLOCATION_FAILED: &str = "ERR T-Digest: allocation failed";

/// `_TDigest_KeyCheck` for the commands that read: the digest stored at the
/// key, or the reply for a key that is missing or holds another type.
/// RedisBloom runs this check before it looks at any other argument.
fn existing_digest(
    entry: Option<&EntrySnapshot<MyValue>>,
) -> Result<&Arc<RwLock<TDigest>>, ProtocolError> {
    match entry.map(|entry| &entry.value.data) {
        Some(ValueObject::TDigest(digest)) => Ok(digest),
        Some(_) => Err(ProtocolError::WrongType),
        None => Err(ProtocolError::response(KEY_NOT_FOUND)),
    }
}

/// Whether an argument spells an option name, in any case, as
/// `RMUtil_ArgIndex` compares them.
fn is_option(arg: &Value, name: &[u8]) -> bool {
    arg.string_bytes_clone()
        .is_some_and(|arg| arg.eq_ignore_ascii_case(name))
}

/// What is wrong with a `COMPRESSION compression` option.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompressionError {
    /// The arguments that should hold the option do not name it.
    WrongKeyword,
    /// The value is not an integer.
    Unparsable,
    /// The value is zero or negative.
    NotPositive,
    /// The value is above `TDIGEST_MAX_COMPRESSION`, where TDIGEST.CREATE
    /// refuses it.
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

/// `_TDigest_ParseCompressionParameter`: the value of a COMPRESSION option, a
/// positive integer. Whether a digest can have that compression is for the
/// command to say, each in its own words.
fn parse_compression(arg: &Value) -> Result<i64, CompressionError> {
    let compression = arg
        .parse_canonical_i64()
        .ok_or(CompressionError::Unparsable)?;
    if compression <= 0 {
        return Err(CompressionError::NotPositive);
    }
    Ok(compression)
}
