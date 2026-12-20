pub mod count_min_sketch;
pub mod cuckoo_filter;
pub mod hll;
pub mod json;
mod indexed_skiplist;
pub mod scan_map;
pub mod scan_set;
pub mod sorted_set;
pub mod stream;
pub mod tdigest;

#[cfg(test)]
mod sorted_set_tests;

/// Snapshot encoding of a byte array as one byte string, for `serde(with)`.
/// The derived `Vec<u8>` encoding produces the same bytes but visits every
/// element separately, and these arrays can hold gigabytes.
mod byte_string {
    use bytes::Bytes;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(bytes)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        Bytes::deserialize(deserializer).map(Vec::from)
    }
}
