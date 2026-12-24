//! Count-min sketch commands, with the arguments and replies of RedisBloom's
//! `rm_cms.c` (v8.12.0). RedisBloom sends its `CMS:` errors without an `ERR`
//! prefix.

use crate::error::ProtocolError;
use crate::mocha::{EntrySnapshot, ExpirePolicy, MochaOperation};
use crate::protocol::option_eq;
use crate::raft::types::core::mocha::core::MyValue;
use crate::raft::types::core::response_value::Value;
use crate::raft::types::core::structure::count_min_sketch::{
    CMS_DEFAULT_CELL_SIZE, CountMinError, CountMinSketch, is_valid_cell_size,
};
use crate::raft::types::core::value_object::ValueObject;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub mod cms_incrby;
pub mod cms_initbydim;
pub mod cms_initbyprob;
pub mod cms_merge;
pub mod cms_query;

/// The reply of a command that creates a sketch when the key holds a value.
/// RedisBloom only asks whether the key is empty, so a value of another type
/// gets this reply too, not WRONGTYPE.
const KEY_EXISTS: &str = "CMS: key already exists";

/// The reply of every command that needs a sketch when the key is missing. A
/// key of another type is WRONGTYPE instead.
const KEY_NOT_FOUND: &str = "CMS: key does not exist";

/// `GetCMSKey` for the commands that read: the sketch stored at the key, or
/// the reply for a key that is missing or holds another type.
fn existing_sketch(
    entry: Option<&EntrySnapshot<MyValue>>,
) -> Result<&Arc<RwLock<CountMinSketch>>, ProtocolError> {
    match entry.map(|entry| &entry.value.data) {
        Some(ValueObject::CountMin(sketch)) => Ok(sketch),
        Some(_) => Err(ProtocolError::WrongType),
        None => Err(ProtocolError::response(KEY_NOT_FOUND)),
    }
}

/// What is wrong with the arguments of a command that creates a sketch.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum InitError {
    /// The width is not an integer or is below 1.
    InvalidWidth,
    /// The depth is not an integer or is below 1.
    InvalidDepth,
    /// The number of counters, width times depth, does not fit a C
    /// `long long`.
    InvalidDimensions,
    /// Two arguments follow the dimensions and the first is not `CELL_SIZE`.
    UnknownArgument,
    /// The value of `CELL_SIZE` is not an integer or not a counter width.
    InvalidCellSize,
    /// `NewCMSketch` gives no sketch for these dimensions.
    InsufficientMemory,
    /// The error is not a number or not strictly between 0 and 1.
    InvalidOverestimation,
    /// The probability is not a number or not strictly between 0 and 1.
    InvalidProbability,
}

impl InitError {
    fn message(self) -> &'static str {
        match self {
            Self::InvalidWidth => "CMS: invalid width",
            Self::InvalidDepth => "CMS: invalid depth",
            Self::InvalidDimensions => "CMS: invalid init arguments",
            Self::UnknownArgument => "CMS: unknown argument",
            Self::InvalidCellSize => "CMS: CELL_SIZE must be 1, 2, 4 or 8",
            Self::InsufficientMemory => "CMS: Insufficient memory to create the key",
            Self::InvalidOverestimation => "CMS: invalid overestimation value",
            Self::InvalidProbability => "CMS: invalid prob value",
        }
    }
}

/// The shape of a new sketch, as a log entry carries it: every value is
/// resolved while parsing, so a replica never fills in a default of its own.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct SketchLayout {
    pub width: u64,
    pub depth: u64,
    /// Bytes in a counter.
    pub cell_size: u8,
}

impl SketchLayout {
    /// What `parseCreateArgs` and `CMSketch_Create` do once a command has its
    /// width and depth, in their order: the number of counters must fit a
    /// `long long`, then the arguments after the dimensions are read, and
    /// last the sketch must be one `NewCMSketch` gives.
    ///
    /// RedisBloom lets the allocator decide the last point, which depends on
    /// the memory of the node. Here the size limit of the sketch decides it,
    /// and nothing is allocated before the command is in the log.
    fn resolve(width: i64, depth: i64, option: &[Value]) -> Result<Self, InitError> {
        if width < 1 || depth < 1 || width > i64::MAX / depth {
            return Err(InitError::InvalidDimensions);
        }
        let (width, depth) = (width.unsigned_abs(), depth.unsigned_abs());
        let cell_size = parse_cell_size(option)?;
        CountMinSketch::byte_len(width, depth, cell_size)
            .map_err(|_| InitError::InsufficientMemory)?;
        Ok(Self {
            width,
            depth,
            cell_size,
        })
    }
}

/// `parseCellSize`: the arguments after the dimensions, which are none or a
/// `CELL_SIZE size` pair.
///
/// RedisBloom compares the name with `strcasecmp`, which reads the argument
/// as a C string: any case, and whatever follows a NUL byte is not looked at.
fn parse_cell_size(option: &[Value]) -> Result<u8, InitError> {
    let [name, value] = option else {
        return Ok(CMS_DEFAULT_CELL_SIZE);
    };
    let named = name
        .string_bytes_clone()
        .is_some_and(|name| option_eq(&name, b"CELL_SIZE"));
    if !named {
        return Err(InitError::UnknownArgument);
    }
    value
        .parse_canonical_i64()
        .and_then(|cell_size| u8::try_from(cell_size).ok())
        .filter(|cell_size| is_valid_cell_size(*cell_size))
        .ok_or(InitError::InvalidCellSize)
}

/// What a command that creates a sketch does to a key that holds a value: the
/// value stays, whatever its type, and no argument after the key is reported.
fn refuse_existing() -> (MochaOperation<MyValue>, Value) {
    (
        MochaOperation::Abort,
        ProtocolError::response(KEY_EXISTS).into(),
    )
}

/// What a command that creates a sketch does to a free key: the reply for
/// its bad arguments, or an empty sketch without a TTL.
fn create(layout: Result<SketchLayout, InitError>) -> (MochaOperation<MyValue>, Value) {
    let refused = |error: InitError| {
        (
            MochaOperation::Abort,
            ProtocolError::response(error.message()).into(),
        )
    };
    let layout = match layout {
        Ok(layout) => layout,
        Err(error) => return refused(error),
    };
    // `resolve` lets no layout through that the sketch refuses, but a log
    // entry is not trusted to have come from it.
    let sketch = match CountMinSketch::new(layout.width, layout.depth, layout.cell_size) {
        Ok(sketch) => sketch,
        Err(CountMinError::TooLarge) => return refused(InitError::InsufficientMemory),
        Err(CountMinError::Invalid) => return refused(InitError::InvalidDimensions),
    };
    (
        MochaOperation::Insert {
            value: MyValue::new(ValueObject::CountMin(Arc::new(RwLock::new(sketch)))),
            expire: ExpirePolicy::Persistent,
        },
        Value::ok(),
    )
}
