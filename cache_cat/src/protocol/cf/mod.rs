use crate::error::ProtocolError;
use crate::mocha::EntrySnapshot;
use crate::protocol::cf::error::MAX_EXPANSIONS_REACHED;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::structure::cuckoo_filter::{CUCKOO_MAX_EXPANSIONS, CuckooFilter};
use crate::raft::types::core::value_object::ValueObject;
use parking_lot::RwLock;
use std::sync::Arc;

pub mod cf_add;
pub mod cf_exists;
mod error;

/// The filter a lookup command (CF.EXISTS, CF.MEXISTS, CF.COUNT) reads.
/// RedisBloom answers these for a missing key, and for a key that holds
/// another type, as it does for a filter without the item. Neither case is an
/// error, WRONGTYPE included, and both are `None` here.
fn lookup_filter(entry: Option<&EntrySnapshot<MyValue>>) -> Option<&Arc<RwLock<CuckooFilter>>> {
    match &entry?.value.data {
        ValueObject::Cuckoo(filter) => Some(filter),
        _ => None,
    }
}

/// The guard every insert command (CF.ADD, CF.ADDNX, CF.INSERT, CF.INSERTNX)
/// runs once, before its first item: a filter that already has the maximum
/// number of sub-filters takes no more items, even into slots that are free.
fn ensure_expandable(filter: &CuckooFilter) -> Result<(), ProtocolError> {
    if filter.filter_count() >= CUCKOO_MAX_EXPANSIONS {
        return Err(ProtocolError::response(MAX_EXPANSIONS_REACHED));
    }
    Ok(())
}
