pub mod tdigest_add;
pub mod tdigest_create;

/// The reply of every command that needs a digest when the key is missing
/// (`_TDigest_KeyCheck`). A key of another type is WRONGTYPE instead.
const KEY_NOT_FOUND: &str = "ERR T-Digest: key does not exist";
