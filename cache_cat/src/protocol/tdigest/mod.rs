use crate::error::ProtocolError;
use crate::mocha::EntrySnapshot;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::structure::tdigest::TDigest;
use crate::raft::types::core::value_object::ValueObject;
use parking_lot::RwLock;
use std::sync::Arc;

pub mod tdigest_add;
pub mod tdigest_create;
pub mod tdigest_quantile;

/// The reply of every command that needs a digest when the key is missing
/// (`_TDigest_KeyCheck`). A key of another type is WRONGTYPE instead.
const KEY_NOT_FOUND: &str = "ERR T-Digest: key does not exist";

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
