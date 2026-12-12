use crate::error::ProtocolError;
use crate::mocha::EntrySnapshot;
use crate::protocol::cf::error::MAX_EXPANSIONS_REACHED;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::structure::cuckoo_filter::{CUCKOO_MAX_EXPANSIONS, CuckooFilter};
use crate::raft::types::core::value_object::ValueObject;
use parking_lot::RwLock;
use std::sync::Arc;

pub mod cf_add;
pub mod cf_count;
pub mod cf_del;
pub mod cf_exists;
pub mod cf_info;
pub mod cf_reserve;
mod error;

/// The cuckoo filter stored at a key, for the commands that RedisBloom lets
/// treat a missing key and a key of another type alike, without WRONGTYPE.
/// Both are `None` here. The lookups (CF.EXISTS, CF.MEXISTS, CF.COUNT) answer
/// as for a filter without the item; CF.DEL replies `Not found`.
fn existing_filter(entry: Option<&EntrySnapshot<MyValue>>) -> Option<&Arc<RwLock<CuckooFilter>>> {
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
