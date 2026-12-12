use crate::error::ProtocolError;
use crate::raft::types::core::structure::cuckoo_filter::CuckooError;

/// RedisBloom sends these replies, like `Filter is full`, without an `ERR` prefix.
pub(super) const MAX_EXPANSIONS_REACHED: &str = "Maximum expansions reached";
pub(super) const NOT_FOUND: &str = "Not found";

/// The reply of RedisBloom's `statusStrerror` for a missing key, which CF.INFO
/// gives. CF.DEL words the same condition as `NOT_FOUND` above.
pub(super) const KEY_NOT_FOUND: &str = "ERR not found";

/// RedisBloom words the same engine failure differently while a filter is
/// created and while an item is inserted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CuckooOperation {
    Create,
    Insert,
}

pub(super) fn from_engine(error: CuckooError, operation: CuckooOperation) -> ProtocolError {
    let message = match (operation, error) {
        (CuckooOperation::Create, CuckooError::TooLarge) => {
            "ERR Insufficient memory to create filter"
        }
        (CuckooOperation::Create, _) => "ERR Could not create filter",
        (CuckooOperation::Insert, CuckooError::NoSpace) => "Filter is full",
        (CuckooOperation::Insert, _) => "ERR Insufficient memory",
    };

    ProtocolError::response(message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_engine_errors_using_operation_context() {
        let reply = |error, operation| from_engine(error, operation).to_string();
        assert_eq!(
            reply(CuckooError::TooLarge, CuckooOperation::Create),
            "ERR Insufficient memory to create filter"
        );
        assert_eq!(
            reply(CuckooError::Invalid, CuckooOperation::Create),
            "ERR Could not create filter"
        );
        assert_eq!(
            reply(CuckooError::NoSpace, CuckooOperation::Insert),
            "Filter is full"
        );
        assert_eq!(
            reply(CuckooError::TooLarge, CuckooOperation::Insert),
            "ERR Insufficient memory"
        );
    }
}
