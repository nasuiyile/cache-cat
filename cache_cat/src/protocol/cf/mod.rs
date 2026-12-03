use crate::error::ProtocolError;
use crate::protocol::cf::error::MAX_EXPANSIONS_REACHED;
use crate::raft::types::core::structure::cuckoo_filter::{CUCKOO_MAX_EXPANSIONS, CuckooFilter};

pub mod cf_add;
mod error;

/// The guard every insert command (CF.ADD, CF.ADDNX, CF.INSERT, CF.INSERTNX)
/// runs once, before its first item: a filter that already has the maximum
/// number of sub-filters takes no more items, even into slots that are free.
fn ensure_expandable(filter: &CuckooFilter) -> Result<(), ProtocolError> {
    if filter.filter_count() >= CUCKOO_MAX_EXPANSIONS {
        return Err(ProtocolError::response(MAX_EXPANSIONS_REACHED));
    }
    Ok(())
}
