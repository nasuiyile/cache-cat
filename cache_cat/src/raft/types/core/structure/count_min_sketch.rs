//! Count-min sketch with the counter layout of RedisBloom's `cms.c` (v8.12.0).
//!
//! A sketch is `depth` rows of `width` counters. RedisBloom counts an item in
//! one counter of every row, chosen by a hash that is seeded with the row
//! number, and estimates it as the smallest of them.
//!
//! The dimensions, the counter width, the total count and every counter are
//! replicated state. A sketch has no layout that is local to a node and that
//! a restoring node could rebuild, so a snapshot stores it exactly as it is.

use super::byte_string;
use serde::{Deserialize, Serialize};
use std::fmt;

/// `CMS_DEFAULT_CELL_SIZE`: the counter width when a command names none.
pub const CMS_DEFAULT_CELL_SIZE: u8 = 4;

/// Largest counter array of one sketch.
///
/// RedisBloom refuses a sketch whose array it cannot allocate, and that
/// depends on the memory of the node. This limit is the same everywhere, so
/// every replica gives the same answer to the same log entry. It also keeps a
/// row within the 2^32 counters that RedisBloom's 32-bit hash can reach.
pub const CMS_MAX_BYTES: u64 = 1 << 32;

/// `CMS_IS_VALID_CELL_SIZE`: a counter is 1, 2, 4 or 8 bytes wide.
pub fn is_valid_cell_size(cell_size: u8) -> bool {
    matches!(cell_size, 1 | 2 | 4 | 8)
}

/// `CMS_DimFromProb`: the width and depth RedisBloom gives a sketch that is
/// asked for by its accuracy. `error` is how far above the true count an
/// estimate may be, as a share of the total count, and `probability` is how
/// often an estimate may exceed that. Both lie strictly between 0 and 1.
///
/// The result is the pair of `long long` values the command reads back, to be
/// checked like dimensions a client gave: a depth of 0 is among them.
///
/// The width is one division. The depth takes two logarithms, and they must
/// be the same on every node, because a script computes them on each replica.
/// They come from the `libm` crate, which does not depend on the platform.
/// RedisBloom calls the C library, whose results can differ in the last bit
/// between platforms; that only matters where the quotient of the logarithms
/// is within a rounding error of a whole number. As in RedisBloom, they are
/// single-precision logarithms of the probability narrowed to a `float`, and
/// they are divided in single precision.
pub fn dimensions_from_probability(error: f64, probability: f64) -> (i64, i64) {
    let width = (2.0 / error).ceil();
    let depth = f64::from(libm::log10f(probability as f32) / libm::log10f(0.5)).ceil();
    (stored_dimension(width), stored_dimension(depth))
}

/// What RedisBloom reads as a `long long` after it stored `value`, a `ceil`
/// result, through a `size_t`.
///
/// Up to `i64::MAX` that is the value itself. Beyond it, and for an infinity,
/// the C conversion either is undefined or gives a `size_t` that reads as a
/// negative number. On the platforms Redis runs on the outcome is always
/// below 1, so the command refuses the dimension; 0 stands for all of them.
fn stored_dimension(value: f64) -> i64 {
    // 2^63, the first value an `i64` cannot hold. A NaN fails the comparison.
    if value < 9_223_372_036_854_775_808.0 {
        value as i64
    } else {
        0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CountMinError {
    /// A dimension is zero, or the counter width is not one RedisBloom has.
    Invalid,
    /// The counter array would exceed `CMS_MAX_BYTES`.
    TooLarge,
}

/// Why the count of an item cannot be changed by an amount (`CMSStatus`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncrementError {
    /// The total count or one of the item's counters would pass its maximum.
    Overflow,
    /// The total count or one of the item's counters would go below zero.
    Underflow,
}

/// Why sketches cannot be merged into another: what `parseMergeArgs` asks of
/// each of them, and then `CMS_Merge` of their counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeError {
    /// A sketch to merge from has another width or depth.
    Dimensions,
    /// A sketch to merge from has counters of another width.
    CellSize,
    /// A weighted sum does not fit a counter or the total count, or the
    /// signed 64-bit integer it is added up in.
    Overflow,
}

/// A sketch that a merge reads and the weight its counts are multiplied by.
/// `None` is the sketch that is merged into, as it was before the merge.
pub type Weighted<'a> = (Option<&'a CountMinSketch>, i64);

/// The largest total count of a sketch. RedisBloom replies it as a signed
/// 64-bit integer.
const COUNT_MAX: u64 = i64::MAX as u64;

/// `CMS_CELL_MAX`: the largest count a counter of this width holds. An 8-byte
/// counter stops at `i64::MAX`, because an estimate is replied as a signed
/// integer too.
fn cell_max(cell_size: u8) -> u64 {
    match cell_size {
        8 => COUNT_MAX,
        cell_size => (1 << (8 * u32::from(cell_size))) - 1,
    }
}

/// `count` after it went down or up by `amount`, unless that takes it out of
/// `0..=max`.
fn moved(count: u64, amount: u64, down: bool, max: u64) -> Option<u64> {
    if down {
        count.checked_sub(amount)
    } else {
        count.checked_add(amount).filter(|count| *count <= max)
    }
}

/// A counter of `N` bytes as a number.
fn counter<const N: usize>(bytes: &[u8; N]) -> u64 {
    let mut wide = [0; 8];
    wide[..N].copy_from_slice(bytes);
    u64::from_le_bytes(wide)
}

/// `MurmurHash2`: Austin Appleby's 32-bit hash, which he placed in the public
/// domain, as RedisBloom's `deps/murmur2` has it. The item is read four bytes
/// at a time as little-endian words, which is what the C code reads on the
/// platforms Redis runs on.
///
/// The C function takes the length as an `int`. An argument is at most 512 MB
/// here, as in Redis by default, so its length always fits one.
fn murmur_hash2(data: &[u8], seed: u32) -> u32 {
    const M: u32 = 0x5bd1_e995;

    let mut hash = seed ^ data.len() as u32;
    let (words, tail) = data.as_chunks::<4>();
    for word in words {
        let mut k = u32::from_le_bytes(*word).wrapping_mul(M);
        k ^= k >> 24;
        hash = hash.wrapping_mul(M) ^ k.wrapping_mul(M);
    }
    // Up to three bytes are left; they go in as one shorter word.
    if !tail.is_empty() {
        let last = tail
            .iter()
            .rev()
            .fold(0, |word, byte| (word << 8) | u32::from(*byte));
        hash = (hash ^ last).wrapping_mul(M);
    }
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(M);
    hash ^ (hash >> 15)
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "UncheckedCountMinSketch")]
pub struct CountMinSketch {
    /// Counters in a row.
    width: u64,
    /// Rows, each with a hash of its own.
    depth: u64,
    /// The sum of every increment the sketch has taken (`counter`). It never
    /// exceeds `i64::MAX`.
    count: u64,
    /// Bytes in a counter.
    cell_size: u8,
    /// `depth` rows of `width` counters, row after row, each counter
    /// `cell_size` bytes in little-endian order: the bytes of RedisBloom's
    /// array on the platforms Redis runs on, whatever this node is.
    #[serde(with = "byte_string")]
    cells: Vec<u8>,
}

impl CountMinSketch {
    /// An empty sketch (`NewCMSketch`).
    ///
    /// Like RedisBloom, this is one allocation of the whole array, asked for
    /// already zeroed. Pages the allocator takes fresh from the system need no
    /// clearing and are occupied only as counters are written; memory it
    /// reuses is cleared first, which is one pass over the array.
    pub fn new(width: u64, depth: u64, cell_size: u8) -> Result<Self, CountMinError> {
        let bytes = Self::byte_len(width, depth, cell_size)?;
        Ok(Self {
            width,
            depth,
            count: 0,
            cell_size,
            cells: vec![0; bytes],
        })
    }

    /// The size of the counter array for these dimensions, or why no sketch
    /// can have them. Nothing is allocated, so a command can decide its reply
    /// before it reaches the log.
    pub fn byte_len(width: u64, depth: u64, cell_size: u8) -> Result<usize, CountMinError> {
        if width == 0 || depth == 0 || !is_valid_cell_size(cell_size) {
            return Err(CountMinError::Invalid);
        }
        width
            .checked_mul(depth)
            .and_then(|cells| cells.checked_mul(u64::from(cell_size)))
            .filter(|bytes| *bytes <= CMS_MAX_BYTES)
            .and_then(|bytes| usize::try_from(bytes).ok())
            .ok_or(CountMinError::TooLarge)
    }

    pub fn width(&self) -> u64 {
        self.width
    }

    pub fn depth(&self) -> u64 {
        self.depth
    }

    pub fn cell_size(&self) -> u8 {
        self.cell_size
    }

    /// The sum of every increment the sketch has taken.
    pub fn count(&self) -> u64 {
        self.count
    }

    /// `CMS_IncrBy`: changes the count of `item` by `value`, which may be
    /// negative, and returns the new estimate: the smallest of the item's
    /// counters, of which every row has one.
    ///
    /// An increment that would take the total count or any of those counters
    /// out of its range changes nothing. The total count is looked at first.
    /// The counters are then changed row after row, as RedisBloom does it, so
    /// that an increment the sketch takes hashes the item once a row; when a
    /// row refuses, the rows before it get their counts back.
    pub fn incr_by(&mut self, item: &[u8], value: i64) -> Result<u64, IncrementError> {
        let down = value < 0;
        let amount = value.unsigned_abs();
        let refused = if down {
            IncrementError::Underflow
        } else {
            IncrementError::Overflow
        };
        let count = moved(self.count, amount, down, COUNT_MAX).ok_or(refused)?;
        let cell_max = cell_max(self.cell_size);

        let mut estimate = u64::MAX;
        for row in 0..self.depth {
            let cell = self.cell_of(item, row);
            let Some(updated) = moved(self.cell(cell), amount, down, cell_max) else {
                for row in 0..row {
                    let cell = self.cell_of(item, row);
                    let changed = self.cell(cell);
                    let restored = if down {
                        changed + amount
                    } else {
                        changed - amount
                    };
                    self.set_cell(cell, restored);
                }
                return Err(refused);
            };
            self.set_cell(cell, updated);
            estimate = estimate.min(updated);
        }
        self.count = count;
        Ok(estimate)
    }

    /// `CMS_Query`: the estimate for `item`, which is the smallest of its
    /// counters, of which every row has one.
    ///
    /// Other items that share a counter with it raise that counter, so the
    /// estimate is never below what was counted for the item itself, unless
    /// decrements took back more than that. An item that was never counted
    /// reads whatever the items in its counters left there.
    pub fn query(&self, item: &[u8]) -> u64 {
        (0..self.depth).fold(u64::MAX, |estimate, row| {
            estimate.min(self.cell(self.cell_of(item, row)))
        })
    }

    /// What `parseMergeArgs` asks of a sketch before it is merged into this
    /// one: the same width and depth, and then counters of the same width.
    pub fn can_merge(&self, source: &Self) -> Result<(), MergeError> {
        if (source.width, source.depth) != (self.width, self.depth) {
            return Err(MergeError::Dimensions);
        }
        if source.cell_size != self.cell_size {
            return Err(MergeError::CellSize);
        }
        Ok(())
    }

    /// `CMS_Merge`: replaces every counter by the sum of the counters at its
    /// place in `sources`, each multiplied by the weight of its sketch, and
    /// the total count by the same sum of their total counts. What this
    /// sketch held is dropped, unless it is itself among the sources, where
    /// it may stand more than once like any other sketch.
    ///
    /// A sum is added up in a signed 64-bit integer in the order of the
    /// sources, as RedisBloom does it. On the way it may be negative, but a
    /// product or a partial sum that does not fit refuses the merge, even
    /// where a later source would bring it back. The sum itself must be a
    /// count the counter can hold. A merge that is refused changes nothing:
    /// every sum is checked before the first counter is written.
    ///
    /// That takes two passes over the counters, each reading every source,
    /// and no memory that grows with the sketch, as in RedisBloom.
    pub fn merge(&mut self, sources: &[Weighted<'_>]) -> Result<(), MergeError> {
        for (source, _) in sources {
            if let Some(source) = source {
                self.can_merge(source)?;
            }
        }
        // RedisBloom looks at the total count after the counters. Either
        // refusal is the same to a caller, and this one costs nothing.
        let count = self.merged_count(sources)?;
        match self.cell_size {
            1 => self.merge_counters::<1>(sources),
            2 => self.merge_counters::<2>(sources),
            4 => self.merge_counters::<4>(sources),
            _ => self.merge_counters::<8>(sources),
        }?;
        self.count = count;
        Ok(())
    }

    /// The total count a merge leaves.
    fn merged_count(&self, sources: &[Weighted<'_>]) -> Result<u64, MergeError> {
        let mut count = 0_i64;
        for (source, weight) in sources {
            let source = source.unwrap_or(self);
            // The product of an unsigned count and a signed weight has to
            // fit a signed 64-bit integer (`__builtin_mul_overflow`).
            let weighted = i128::from(source.count) * i128::from(*weight);
            count = i64::try_from(weighted)
                .ok()
                .and_then(|weighted| count.checked_add(weighted))
                .ok_or(MergeError::Overflow)?;
        }
        u64::try_from(count).map_err(|_| MergeError::Overflow)
    }

    /// The counters of a merge, for counters of `N` bytes: `checkOverflow`
    /// over all of them, and only then the loop of `CMS_Merge` that writes.
    ///
    /// The sources have the layout of this sketch.
    fn merge_counters<const N: usize>(
        &mut self,
        sources: &[Weighted<'_>],
    ) -> Result<(), MergeError> {
        let largest = cell_max(self.cell_size) as i64;
        let sources: Vec<(Option<&[[u8; N]]>, i64)> = sources
            .iter()
            .map(|(source, weight)| (source.map(|source| source.cells.as_chunks().0), *weight))
            .collect();
        // The count a source has at `cell`, where this sketch has `own`.
        let count = |counters: &Option<&[[u8; N]]>, cell: usize, own: i64| match counters {
            Some(counters) => counter(&counters[cell]) as i64,
            None => own,
        };

        for (cell, own) in self.cells.as_chunks::<N>().0.iter().enumerate() {
            let own = counter(own) as i64;
            let sum = sources.iter().try_fold(0_i64, |sum, (counters, weight)| {
                sum.checked_add(count(counters, cell, own).checked_mul(*weight)?)
            });
            if !sum.is_some_and(|sum| (0..=largest).contains(&sum)) {
                return Err(MergeError::Overflow);
            }
        }

        for (cell, own) in self.cells.as_chunks_mut::<N>().0.iter_mut().enumerate() {
            // Read before it is written: the sketch may be its own source.
            let before = counter(own) as i64;
            let sum = sources.iter().fold(0_i64, |sum, (counters, weight)| {
                sum.wrapping_add(count(counters, cell, before).wrapping_mul(*weight))
            });
            own.copy_from_slice(&sum.to_le_bytes()[..N]);
        }
        Ok(())
    }

    /// Where the counter of `item` in `row` is, counting the counters row
    /// after row: the hash of the item, seeded with the row number, picks the
    /// column.
    ///
    /// The size limit keeps the row number within the 32 bits of the seed,
    /// and the result within the array.
    fn cell_of(&self, item: &[u8], row: u64) -> usize {
        let column = u64::from(murmur_hash2(item, row as u32)) % self.width;
        (row * self.width + column) as usize
    }

    fn cell(&self, cell: usize) -> u64 {
        match self.cell_size {
            1 => u64::from(self.cells[cell]),
            2 => u64::from(u16::from_le_bytes(self.cells.as_chunks().0[cell])),
            4 => u64::from(u32::from_le_bytes(self.cells.as_chunks().0[cell])),
            _ => u64::from_le_bytes(self.cells.as_chunks().0[cell]),
        }
    }

    /// Stores a count that is within `cell_max` of the counter width.
    fn set_cell(&mut self, cell: usize, count: u64) {
        match self.cell_size {
            1 => self.cells[cell] = count as u8,
            2 => self.cells.as_chunks_mut().0[cell] = (count as u16).to_le_bytes(),
            4 => self.cells.as_chunks_mut().0[cell] = (count as u32).to_le_bytes(),
            _ => self.cells.as_chunks_mut().0[cell] = count.to_le_bytes(),
        }
    }

    /// Heap owned by the sketch in this process: the counter array at its
    /// allocated capacity.
    pub fn estimated_heap_usage(&self) -> usize {
        self.cells.capacity()
    }
}

/// The counters are left out: a sketch can hold gigabytes of them, and a
/// request that carries one is formatted for the log.
impl fmt::Debug for CountMinSketch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CountMinSketch")
            .field("width", &self.width)
            .field("depth", &self.depth)
            .field("cell_size", &self.cell_size)
            .field("count", &self.count)
            .finish_non_exhaustive()
    }
}

/// `CountMinSketch` as read from a snapshot, before it is checked. The fields
/// mirror `CountMinSketch` one for one.
#[derive(Deserialize)]
struct UncheckedCountMinSketch {
    width: u64,
    depth: u64,
    count: u64,
    cell_size: u8,
    #[serde(with = "byte_string")]
    cells: Vec<u8>,
}

impl TryFrom<UncheckedCountMinSketch> for CountMinSketch {
    type Error = &'static str;

    /// Counters are found by row and column without bounds to spare, so a
    /// snapshot whose array does not match its dimensions is refused here
    /// instead of panicking later while a log entry is applied.
    ///
    /// The values are checked as `CMS_ValidateLoaded` checks them: the total
    /// count and every counter must be ones a command could have left, since
    /// the room an increment has is computed from both. Only 8-byte counters
    /// can hold more than their maximum, `i64::MAX`, and only those are
    /// visited.
    fn try_from(raw: UncheckedCountMinSketch) -> Result<Self, Self::Error> {
        let bytes = CountMinSketch::byte_len(raw.width, raw.depth, raw.cell_size)
            .map_err(|_| "count-min sketch dimensions out of range")?;
        if raw.cells.len() != bytes {
            return Err("count-min sketch size does not match its dimensions");
        }
        if i64::try_from(raw.count).is_err() {
            return Err("count-min sketch total count out of range");
        }
        // The top bit of a little-endian counter is in its last byte.
        let sign_bytes = raw.cells.iter().skip(7).step_by(8);
        if raw.cell_size == 8 && sign_bytes.into_iter().any(|byte| byte & 0x80 != 0) {
            return Err("count-min sketch counter out of range");
        }
        Ok(Self {
            width: raw.width,
            depth: raw.depth,
            count: raw.count,
            cell_size: raw.cell_size,
            cells: raw.cells,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A sketch as later commands will leave it: three rows of four 2-byte
    /// counters, some of them counted in.
    fn filled() -> CountMinSketch {
        let mut sketch = CountMinSketch::new(4, 3, 2).unwrap();
        sketch.count = 9;
        for (cell, value) in [(1, 7u16), (6, 2), (11, 0xffff)] {
            sketch.cells[cell * 2..cell * 2 + 2].copy_from_slice(&value.to_le_bytes());
        }
        sketch
    }

    fn encoded(sketch: &CountMinSketch) -> Vec<u8> {
        bincode2::serialize(sketch).unwrap()
    }

    fn decoded(bytes: &[u8]) -> Result<CountMinSketch, String> {
        bincode2::deserialize(bytes).map_err(|error| error.to_string())
    }

    #[test]
    fn new_sketch_holds_one_zeroed_counter_array() {
        for (width, depth, cell_size, bytes) in [
            (2000, 7, CMS_DEFAULT_CELL_SIZE, 56_000),
            (1, 1, 1, 1),
            (3, 5, 2, 30),
            (1024, 4, 8, 32_768),
        ] {
            let sketch = CountMinSketch::new(width, depth, cell_size).unwrap();
            assert_eq!(
                (sketch.width(), sketch.depth(), sketch.cell_size()),
                (width, depth, cell_size)
            );
            assert_eq!(sketch.count(), 0);
            assert_eq!(sketch.cells.len(), bytes);
            assert!(sketch.cells.iter().all(|byte| *byte == 0));
            // The array is all the heap a sketch has, as in RedisBloom.
            assert_eq!(sketch.estimated_heap_usage(), bytes);
            assert_eq!(CountMinSketch::byte_len(width, depth, cell_size), Ok(bytes));
        }
    }

    #[test]
    fn dimensions_and_counter_width_must_describe_a_sketch() {
        for (width, depth, cell_size) in [
            (0, 5, 4),
            (5, 0, 4),
            (0, 0, 4),
            (5, 5, 0),
            (5, 5, 3),
            (5, 5, 5),
            (5, 5, 16),
            (5, 5, u8::MAX),
            // A dimension of zero is wrong before the size is looked at.
            (0, u64::MAX, 8),
        ] {
            let invalid = Err(CountMinError::Invalid);
            assert_eq!(CountMinSketch::byte_len(width, depth, cell_size), invalid);
            assert_eq!(
                CountMinSketch::new(width, depth, cell_size).err(),
                Some(CountMinError::Invalid),
                "{width} x {depth} x {cell_size}"
            );
        }
    }

    #[test]
    fn counter_array_is_limited_to_the_same_size_on_every_node() {
        assert_eq!(CMS_MAX_BYTES, 4_294_967_296);
        // The limit itself is accepted, however it is made up. Nothing is
        // allocated to find out.
        for (width, depth, cell_size) in [
            (1 << 32, 1, 1),
            (1, 1 << 32, 1),
            (1 << 16, 1 << 16, 1),
            (1 << 31, 1, 2),
            (1 << 30, 1, 4),
            (1 << 20, 1 << 10, 4),
            (1 << 29, 1, 8),
            (1 << 26, 8, 8),
        ] {
            assert_eq!(
                CountMinSketch::byte_len(width, depth, cell_size),
                usize::try_from(CMS_MAX_BYTES).map_err(|_| CountMinError::TooLarge),
                "{width} x {depth} x {cell_size}"
            );
        }
        // One counter more is refused, and so is a size beyond 64 bits.
        for (width, depth, cell_size) in [
            ((1 << 32) + 1, 1, 1),
            (1, (1 << 32) + 1, 1),
            ((1 << 16) + 1, 1 << 16, 1),
            ((1 << 31) + 1, 1, 2),
            ((1 << 30) + 1, 1, 4),
            ((1 << 29) + 1, 1, 8),
            (1 << 32, 1 << 32, 1),
            (1 << 61, 1, 8),
            (u64::MAX, 1, 1),
            (u64::MAX, u64::MAX, 8),
            (i64::MAX as u64, 1, 4),
        ] {
            let too_large = Err(CountMinError::TooLarge);
            assert_eq!(CountMinSketch::byte_len(width, depth, cell_size), too_large);
            assert_eq!(
                CountMinSketch::new(width, depth, cell_size).err(),
                Some(CountMinError::TooLarge),
                "{width} x {depth} x {cell_size}"
            );
        }
    }

    #[test]
    fn a_copy_is_equal_and_shares_nothing() {
        let sketch = filled();
        let mut copy = sketch.clone();
        assert_eq!(copy, sketch);
        assert_eq!(copy.estimated_heap_usage(), 24);
        copy.cells[0] = 1;
        assert_ne!(copy, sketch);
        assert_eq!(sketch, filled());
        // Sketches with the same counters differ by their shape and count.
        let empty = |width, depth, cell_size| CountMinSketch::new(width, depth, cell_size).unwrap();
        assert_ne!(empty(4, 3, 2), empty(3, 4, 2));
        assert_ne!(empty(4, 3, 2), empty(4, 6, 1));
        let mut counted = empty(4, 3, 2);
        counted.count = 1;
        assert_ne!(counted, empty(4, 3, 2));
    }

    #[test]
    fn snapshot_encoding_keeps_the_exact_state() {
        for sketch in [
            CountMinSketch::new(1, 1, 1).unwrap(),
            CountMinSketch::new(2000, 7, 4).unwrap(),
            CountMinSketch::new(5, 2, 8).unwrap(),
            filled(),
        ] {
            let restored = decoded(&encoded(&sketch)).unwrap();
            assert_eq!(restored, sketch);
            assert_eq!(encoded(&restored), encoded(&sketch));
        }
        // The count and the counters are part of the state, byte for byte.
        let restored = decoded(&encoded(&filled())).unwrap();
        assert_eq!(restored.count(), 9);
        assert_eq!(restored.cells, filled().cells);
        assert_eq!(restored.cells[2..4], [7, 0]);
        assert_eq!(restored.cells[22..24], [0xff, 0xff]);
    }

    #[test]
    fn snapshot_keeps_the_largest_values_a_command_can_leave() {
        let mut sketch = CountMinSketch::new(2, 2, 8).unwrap();
        sketch.count = i64::MAX as u64;
        sketch.cells[8..16].copy_from_slice(&i64::MAX.to_le_bytes());
        sketch.cells[24..32].copy_from_slice(&i64::MAX.to_le_bytes());
        assert_eq!(decoded(&encoded(&sketch)).unwrap(), sketch);

        // A narrower counter has no value above its maximum.
        for cell_size in [1, 2, 4] {
            let mut sketch = CountMinSketch::new(3, 3, cell_size).unwrap();
            sketch.cells.fill(0xff);
            assert_eq!(decoded(&encoded(&sketch)).unwrap(), sketch);
        }
    }

    #[test]
    fn snapshot_that_no_command_could_have_left_is_rejected() {
        let rejected = |change: fn(&mut CountMinSketch)| {
            let mut sketch = filled();
            change(&mut sketch);
            decoded(&encoded(&sketch)).unwrap_err()
        };
        let no_such_sketch: [fn(&mut CountMinSketch); 6] = [
            |sketch| sketch.width = 0,
            |sketch| sketch.depth = 0,
            |sketch| sketch.cell_size = 0,
            |sketch| sketch.cell_size = 3,
            |sketch| sketch.width = CMS_MAX_BYTES,
            |sketch| sketch.depth = u64::MAX,
        ];
        for change in no_such_sketch {
            assert!(rejected(change).contains("dimensions out of range"));
        }
        let wrong_size: [fn(&mut CountMinSketch); 7] = [
            |sketch| sketch.cells.push(0),
            |sketch| sketch.cells.truncate(23),
            |sketch| sketch.cells.clear(),
            |sketch| sketch.width = 5,
            |sketch| sketch.depth = 2,
            // The same bytes read as wider or narrower counters.
            |sketch| sketch.cell_size = 4,
            |sketch| sketch.cell_size = 1,
        ];
        for change in wrong_size {
            assert!(rejected(change).contains("does not match its dimensions"));
        }
        assert!(
            rejected(|sketch| sketch.count = i64::MAX as u64 + 1)
                .contains("total count out of range")
        );
        assert!(rejected(|sketch| sketch.count = u64::MAX).contains("total count out of range"));

        // Only the top bit of an 8-byte counter is beyond its maximum.
        for cell in 0..4 {
            let mut sketch = CountMinSketch::new(2, 2, 8).unwrap();
            sketch.cells[cell * 8 + 7] = 0x80;
            assert!(
                decoded(&encoded(&sketch))
                    .unwrap_err()
                    .contains("counter out of range"),
                "counter {cell}"
            );
            sketch.cells[cell * 8 + 7] = 0x7f;
            assert_eq!(decoded(&encoded(&sketch)).unwrap(), sketch);
        }
    }

    #[test]
    fn dimensions_follow_from_the_error_and_the_probability() {
        // `ceil(2 / error)` counters in `ceil(log(probability) / log(1/2))`
        // rows. The first line is the example of the RedisBloom documentation.
        for (error, probability, dimensions) in [
            (0.001, 0.01, (2000, 7)),
            (0.01, 0.01, (200, 7)),
            (0.1, 0.1, (20, 4)),
            (0.05, 0.05, (40, 5)),
            (0.3, 0.3, (7, 2)),
            (0.5, 0.5, (4, 1)),
            (0.999, 0.999, (3, 1)),
            (1e-6, 1e-6, (2_000_000, 20)),
            (1e-10, 1e-10, (20_000_000_000, 34)),
        ] {
            assert_eq!(
                dimensions_from_probability(error, probability),
                dimensions,
                "{error} {probability}"
            );
        }
        // No error below 1 gets by with two counters in a row, and a
        // probability of a half or more needs a single row.
        let next_to_one = 1.0 - f64::EPSILON / 2.0;
        assert_eq!(dimensions_from_probability(next_to_one, 0.5), (3, 1));
        assert_eq!(dimensions_from_probability(0.5, 0.75), (4, 1));
        assert_eq!(dimensions_from_probability(0.5, 0.49), (4, 2));
    }

    #[test]
    fn a_probability_that_is_a_power_of_one_half_gets_that_many_rows() {
        // The quotient of the two logarithms is a whole number here, which is
        // where a rounding error in either of them would add a row.
        for rows in 1..=149 {
            let probability = 2f64.powi(-rows);
            assert_eq!(
                dimensions_from_probability(0.5, probability),
                (4, i64::from(rows)),
                "2^-{rows}"
            );
        }
        // Just beside a power, the count of rows moves as it should.
        assert_eq!(dimensions_from_probability(0.5, 0.26).1, 2);
        assert_eq!(dimensions_from_probability(0.5, 0.25).1, 2);
        assert_eq!(dimensions_from_probability(0.5, 0.24).1, 3);
    }

    #[test]
    fn the_probability_is_narrowed_to_a_float_before_its_logarithm_is_taken() {
        // A probability that is 1 as a `float` asks for no row.
        for probability in [0.99999999, 1.0 - f64::EPSILON / 2.0] {
            assert_eq!(dimensions_from_probability(0.5, probability), (4, 0));
        }
        assert_eq!(dimensions_from_probability(0.5, 0.9999999), (4, 1));
        // One that is 0 as a `float` has an infinite logarithm, and the row
        // count RedisBloom reads back is below 1.
        for probability in [1e-46, 1e-300, f64::MIN_POSITIVE, 5e-324] {
            assert_eq!(dimensions_from_probability(0.5, probability), (4, 0));
        }
        // The smallest `float` there is, and the smallest normal one.
        assert_eq!(dimensions_from_probability(0.5, 1e-45), (4, 149));
        assert_eq!(
            dimensions_from_probability(0.5, f64::from(f32::MIN_POSITIVE)),
            (4, 126)
        );
        // Doubles that are the same `float` ask for the same rows.
        let (near, nearer) = (0.010000000001, 0.009999999999);
        assert_ne!(near, nearer);
        assert_eq!(near as f32, nearer as f32);
        assert_eq!(
            dimensions_from_probability(0.5, near),
            dimensions_from_probability(0.5, nearer)
        );
    }

    #[test]
    fn a_dimension_beyond_a_c_long_long_reads_as_zero() {
        // 2 / 2^-62 is 2^63, one more than a `long long` holds.
        let limit = 2f64.powi(-62);
        assert_eq!(dimensions_from_probability(limit, 0.5), (0, 1));
        // The next larger error gives the largest width a double can hold
        // below that.
        let within = limit * (1.0 + f64::EPSILON);
        assert_eq!(
            dimensions_from_probability(within, 0.5),
            (i64::MAX - 2047, 1)
        );
        for error in [1e-19, 1e-100, f64::MIN_POSITIVE, 5e-324] {
            assert_eq!(dimensions_from_probability(error, 0.5), (0, 1), "{error}");
        }

        assert_eq!(stored_dimension(-0.0), 0);
        assert_eq!(stored_dimension(0.0), 0);
        assert_eq!(stored_dimension(1.0), 1);
        assert_eq!(stored_dimension(2f64.powi(62)), 1 << 62);
        assert_eq!(stored_dimension(2f64.powi(63)), 0);
        assert_eq!(stored_dimension(2f64.powi(64)), 0);
        assert_eq!(stored_dimension(f64::MAX), 0);
        assert_eq!(stored_dimension(f64::INFINITY), 0);
        assert_eq!(stored_dimension(f64::NAN), 0);
    }

    /// The counters of a sketch, row after row.
    fn counters(sketch: &CountMinSketch) -> Vec<u64> {
        (0..(sketch.width * sketch.depth) as usize)
            .map(|cell| sketch.cell(cell))
            .collect()
    }

    #[test]
    fn hash_is_the_32_bit_murmur_hash_2() {
        // The test values Apache Kafka publishes for its own copy of the
        // hash, which it seeds with 0x9747b28c.
        for (data, hash) in [
            (&b"21"[..], -973932308i32),
            (b"foobar", -790332482),
            (b"a-little-bit-long-string", -985981536),
            (b"a-little-bit-longer-string", -1486304829),
            (
                b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8",
                -58897971,
            ),
            (b"abc", 479470107),
        ] {
            assert_eq!(murmur_hash2(data, 0x9747b28c) as i32, hash, "{data:?}");
        }
        // Every count of bytes after the last whole word, with the seed of
        // the first row.
        for (data, hash) in [
            (&b""[..], 0u32),
            (b"a", 2456313694),
            (b"ab", 446775395),
            (b"abc", 324500635),
            (b"abcd", 646393889),
            (b"abcde", 1594468574),
            (b"abcdef", 1271458169),
            (b"abcdefg", 4188131059),
            (b"abcdefgh", 69371878),
        ] {
            assert_eq!(murmur_hash2(data, 0), hash, "{data:?}");
        }
        // The seed is the row number, so every row has a hash of its own.
        let rows = [2414502773, 197930586, 1907694736, 66259465, 1606532027];
        for (row, hash) in (0..).zip(rows) {
            assert_eq!(murmur_hash2(b"foo", row), hash, "row {row}");
        }
        assert_eq!(murmur_hash2(b"", 1), 1540447798);
    }

    #[test]
    fn an_item_is_counted_in_one_counter_of_every_row() {
        let mut sketch = CountMinSketch::new(20, 5, 4).unwrap();
        assert_eq!(sketch.incr_by(b"foo", 3), Ok(3));
        assert_eq!(sketch.count(), 3);
        // The hash of each row, modulo the width, is the column.
        let cells = [13, 20 + 6, 40 + 16, 60 + 5, 80 + 7];
        for (cell, count) in counters(&sketch).into_iter().enumerate() {
            assert_eq!(count, if cells.contains(&cell) { 3 } else { 0 }, "{cell}");
        }
        // The same counters again, and the estimate is the smallest of them.
        assert_eq!(sketch.incr_by(b"foo", 15), Ok(18));
        assert_eq!(counters(&sketch).iter().sum::<u64>(), 5 * 18);
        assert_eq!(sketch.count(), 18);

        // Any bytes are an item, none at all included.
        let mut sketch = CountMinSketch::new(1000, 3, 4).unwrap();
        assert_eq!(sketch.incr_by(b"", 4), Ok(4));
        assert_eq!(sketch.incr_by(b"\0", 5), Ok(5));
        assert_eq!(sketch.incr_by(b"\0\0", 6), Ok(6));
        assert_eq!(sketch.incr_by(&[0xff; 9], 7), Ok(7));
        assert_eq!(sketch.incr_by(b"", 0), Ok(4));
        assert_eq!(sketch.count(), 22);
        // The empty item hashes to 0 in the first row.
        assert_eq!(sketch.cell(0), 4);
    }

    #[test]
    fn estimates_are_the_ones_redisbloom_expects_of_itself() {
        // `test_overflow` of RedisBloom's own tests: `b` and `c` share their
        // counter in both rows of this narrow sketch, `a` and `d` do not.
        let large = (1 << 31) - 1;
        let mut sketch = CountMinSketch::new(5, 2, 4).unwrap();
        let round = |sketch: &mut CountMinSketch| {
            [(b"a", large), (b"b", 10), (b"c", 7), (b"d", 5)]
                .map(|(item, value)| sketch.incr_by(item, value))
        };
        let estimates =
            |sketch: &CountMinSketch| [b"a", b"b", b"c", b"d"].map(|item| sketch.query(item));
        assert_eq!(round(&mut sketch), [Ok(2147483647), Ok(10), Ok(17), Ok(5)]);
        assert_eq!(estimates(&sketch), [2147483647, 17, 17, 5]);
        assert_eq!(round(&mut sketch), [Ok(4294967294), Ok(27), Ok(34), Ok(10)]);
        assert_eq!(estimates(&sketch), [4294967294, 34, 34, 10]);
        // A third round takes `a` past what four bytes hold. It is refused
        // and the others go through.
        let overflow = Err(IncrementError::Overflow);
        assert_eq!(round(&mut sketch), [overflow, Ok(44), Ok(51), Ok(15)]);
        assert_eq!(estimates(&sketch), [4294967294, 51, 51, 15]);
        assert_eq!(sketch.count(), 2 * (2147483647 + 22) + 22);

        // `test_smallset`: two items in a sketch of two by two counters.
        let mut sketch = CountMinSketch::new(2, 2, 4).unwrap();
        assert_eq!(sketch.incr_by(b"foo", 10), Ok(10));
        assert_eq!(sketch.incr_by(b"bar", 42), Ok(42));
        assert_eq!([sketch.query(b"foo"), sketch.query(b"bar")], [10, 42]);
        assert_eq!(sketch.incr_by(b"foo", 0), Ok(10));
        assert_eq!(sketch.incr_by(b"bar", 0), Ok(42));
        assert_eq!(sketch.count(), 52);

        // `test_incrby_query`: in a wide sketch nothing is shared, and an
        // item that was not counted reads zero.
        let mut sketch = CountMinSketch::new(1000, 5, 4).unwrap();
        assert_eq!(sketch.incr_by(b"bar", 5), Ok(5));
        assert_eq!(sketch.incr_by(b"baz", 42), Ok(42));
        let asked = [&b"foo"[..], b"bar", b"baz"].map(|item| sketch.query(item));
        assert_eq!(asked, [0, 5, 42]);
    }

    #[test]
    fn the_estimate_is_the_smallest_counter_of_an_item() {
        // With ten columns `a` has the columns 4, 4 and 1 of the three rows
        // and `i` has 4, 0 and 2: they share a counter in the first row only.
        let mut sketch = CountMinSketch::new(10, 3, 4).unwrap();
        assert_eq!(sketch.incr_by(b"a", 3), Ok(3));
        assert_eq!(sketch.incr_by(b"i", 4), Ok(4));
        let mut expected = vec![0; 30];
        expected[4] = 7;
        (expected[10 + 4], expected[20 + 1]) = (3, 3);
        (expected[10], expected[20 + 2]) = (4, 4);
        assert_eq!(counters(&sketch), expected);
        // The shared counter holds too much for either; a counter that an
        // item has to itself gives its exact count.
        assert_eq!(sketch.query(b"a"), 3);
        assert_eq!(sketch.query(b"i"), 4);
        // `h`, with the columns 0, 4 and 2, was never counted. It shares a
        // counter with `a` and one with `i`, and its third is still empty.
        assert_eq!(sketch.query(b"h"), 0);

        // `d` has the columns 0, 8 and 2, which fills that counter, and now
        // `h` reads the smallest of three counts that are not its own.
        assert_eq!(sketch.incr_by(b"d", 5), Ok(5));
        assert_eq!(sketch.query(b"h"), 3);
        assert_eq!(sketch.query(b"i"), 4);
        // `o` has every column of `d`: the sketch cannot tell the two apart.
        assert_eq!(sketch.query(b"o"), 5);
        assert_eq!(sketch.query(b"d"), 5);

        // Taking `a` out again empties the counter `h` shared with it.
        assert_eq!(sketch.incr_by(b"a", -3), Ok(0));
        assert_eq!(sketch.query(b"a"), 0);
        assert_eq!(sketch.query(b"h"), 0);
        assert_eq!(sketch.query(b"i"), 4);
        assert_eq!(sketch.count(), 9);
    }

    #[test]
    fn a_single_row_or_column_is_read_like_any_other() {
        // One column: every item has the same counters, which hold the total.
        let mut sketch = CountMinSketch::new(1, 3, 2).unwrap();
        assert_eq!(sketch.query(b"a"), 0);
        assert_eq!(sketch.incr_by(b"a", 5), Ok(5));
        assert_eq!(sketch.incr_by(b"b", 7), Ok(12));
        for item in [&b"a"[..], b"b", b"never counted", b""] {
            assert_eq!(sketch.query(item), 12, "{item:?}");
        }
        // One row: the estimate is the one counter the item has.
        let mut sketch = CountMinSketch::new(1000, 1, 8).unwrap();
        assert_eq!(sketch.incr_by(b"a", 5), Ok(5));
        assert_eq!(sketch.incr_by(b"b", 7), Ok(7));
        assert_eq!([sketch.query(b"a"), sketch.query(b"b")], [5, 7]);
        assert_eq!(sketch.query(b"never counted"), 0);
    }

    #[test]
    fn a_query_reads_what_an_increment_of_zero_replies() {
        // The estimate both give is the smallest of the item's counters,
        // whatever their width and however the counts got there.
        for cell_size in [1, 2, 4, 8] {
            let mut sketch = CountMinSketch::new(7, 4, cell_size).unwrap();
            let items: Vec<String> = (0..40).map(|item| format!("item{item}")).collect();
            let mut refused = 0;
            for (step, item) in (0..2_000_i64).zip(items.iter().cycle()) {
                let value = step * 37 % 23 - 6;
                refused += u32::from(sketch.incr_by(item.as_bytes(), value).is_err());
            }
            // Some of the decrements found less than they asked for.
            assert!(refused > 0 && refused < 1_000, "{cell_size}: {refused}");

            let counts = counters(&sketch);
            let mut estimates = std::collections::BTreeSet::new();
            for item in items.iter().map(String::as_bytes) {
                let estimate = sketch.query(item);
                let smallest = (0..4).map(|row| counts[sketch.cell_of(item, row)]).min();
                assert_eq!(Some(estimate), smallest, "{cell_size}");
                assert_eq!(sketch.clone().incr_by(item, 0), Ok(estimate), "{cell_size}");
                estimates.insert(estimate);
            }
            // Forty items in seven columns share counters, and still read
            // more than a few different counts.
            assert!(estimates.len() > 3, "{cell_size}: {estimates:?}");
        }
    }

    #[test]
    fn a_counter_holds_what_its_width_allows() {
        // A sketch of one counter counts exactly.
        for (cell_size, maximum) in [
            (1, u64::from(u8::MAX)),
            (2, u64::from(u16::MAX)),
            (4, u64::from(u32::MAX)),
            (8, i64::MAX as u64),
        ] {
            assert_eq!(cell_max(cell_size), maximum);
            let mut sketch = CountMinSketch::new(1, 1, cell_size).unwrap();
            assert_eq!(sketch.incr_by(b"a", maximum as i64), Ok(maximum));
            let full = sketch.clone();
            // Nothing more fits, for this item or any other.
            for item in [&b"a"[..], b"b", b""] {
                for value in [1, 2, maximum as i64, i64::MAX] {
                    assert_eq!(sketch.incr_by(item, value), Err(IncrementError::Overflow));
                }
            }
            assert_eq!(sketch, full);
            assert_eq!(sketch.count(), maximum);
            assert_eq!(sketch.query(b"a"), maximum);
            assert_eq!(sketch.incr_by(b"a", 0), Ok(maximum));
            // All of it can be taken out again.
            assert_eq!(sketch.incr_by(b"a", -1), Ok(maximum - 1));
            assert_eq!(sketch.incr_by(b"a", 1 - maximum as i64), Ok(0));
            assert_eq!(sketch, CountMinSketch::new(1, 1, cell_size).unwrap());

            // One step at a time ends at the same maximum.
            let mut sketch = CountMinSketch::new(3, 2, cell_size).unwrap();
            assert_eq!(sketch.incr_by(b"a", maximum as i64 - 1), Ok(maximum - 1));
            assert_eq!(sketch.incr_by(b"a", 1), Ok(maximum));
            assert_eq!(sketch.incr_by(b"a", 1), Err(IncrementError::Overflow));
            assert_eq!(sketch.query(b"a"), maximum);
        }
        // More than a counter can ever hold is refused outright.
        let mut sketch = CountMinSketch::new(20, 5, 1).unwrap();
        assert_eq!(sketch.incr_by(b"a", 256), Err(IncrementError::Overflow));
        assert_eq!(sketch, CountMinSketch::new(20, 5, 1).unwrap());
    }

    #[test]
    fn counters_are_stored_in_little_endian_order() {
        let stored = |cell_size, value| {
            let mut sketch = CountMinSketch::new(1, 2, cell_size).unwrap();
            assert_eq!(sketch.incr_by(b"a", value), Ok(value as u64));
            sketch.cells
        };
        assert_eq!(stored(1, 0x7f), [0x7f, 0x7f]);
        assert_eq!(stored(2, 0x0102), [2, 1, 2, 1]);
        assert_eq!(stored(4, 0x01020304), [4, 3, 2, 1, 4, 3, 2, 1]);
        assert_eq!(
            stored(8, 0x0102030405060708),
            [8, 7, 6, 5, 4, 3, 2, 1, 8, 7, 6, 5, 4, 3, 2, 1]
        );
        // What a snapshot restores is counted on from where it was.
        let mut sketch = decoded(&encoded(&filled())).unwrap();
        assert_eq!(counters(&sketch)[..8], [0, 7, 0, 0, 0, 0, 2, 0]);
        assert_eq!(counters(&sketch)[11], 0xffff);
        sketch.set_cell(1, 0x1234);
        assert_eq!(sketch.cells[2..4], [0x34, 0x12]);
        assert_eq!(sketch.cell(1), 0x1234);
    }

    #[test]
    fn a_negative_increment_takes_a_count_back_down() {
        let mut sketch = CountMinSketch::new(1000, 5, 4).unwrap();
        assert_eq!(sketch.incr_by(b"a", 100), Ok(100));
        assert_eq!(sketch.incr_by(b"a", -40), Ok(60));
        assert_eq!(sketch.count(), 60);
        assert_eq!(sketch.incr_by(b"a", -60), Ok(0));
        assert_eq!(sketch.count(), 0);
        assert_eq!(sketch, CountMinSketch::new(1000, 5, 4).unwrap());
        // Zero changes nothing and tells the estimate.
        assert_eq!(sketch.incr_by(b"a", 0), Ok(0));

        assert_eq!(sketch.incr_by(b"a", 10), Ok(10));
        let before = sketch.clone();
        let underflow = Err(IncrementError::Underflow);
        // One more than was added, an item that never was added, and more
        // than the whole sketch has counted.
        assert_eq!(sketch.incr_by(b"a", -11), underflow);
        assert_eq!(sketch.incr_by(b"never added", -1), underflow);
        assert_eq!(sketch.incr_by(b"a", -1_000_000), underflow);
        // `i64::MIN` has no positive counterpart; it is an amount like any
        // other that is too large.
        assert_eq!(sketch.incr_by(b"a", i64::MIN), underflow);
        assert_eq!(sketch.incr_by(b"a", i64::MIN + 1), underflow);
        assert_eq!(sketch, before);
        // A refusal does not stop what comes after it.
        assert_eq!(sketch.incr_by(b"b", 3), Ok(3));
        assert_eq!(sketch.incr_by(b"a", -4), Ok(6));
        assert_eq!(sketch.count(), 9);
    }

    #[test]
    fn the_total_count_stops_at_the_largest_signed_integer() {
        // `test_total_count_overflow`: the counter of another item is empty,
        // but the sketch as a whole has no room left.
        let mut sketch = CountMinSketch::new(100, 1, 8).unwrap();
        assert_eq!(sketch.incr_by(b"a", i64::MAX), Ok(i64::MAX as u64));
        let other = (0..1000)
            .map(|number| format!("x{number}").into_bytes())
            .find(|item| sketch.incr_by(item, 0) == Ok(0))
            .unwrap();
        let before = sketch.clone();
        assert_eq!(sketch.incr_by(&other, 1), Err(IncrementError::Overflow));
        assert_eq!(
            sketch.incr_by(&other, i64::MAX),
            Err(IncrementError::Overflow)
        );
        assert_eq!(sketch, before);
        assert_eq!(sketch.count(), i64::MAX as u64);
        // Every row adds up to the total count, so a sketch of narrower
        // counters does not get near that limit.
        let mut sketch = CountMinSketch::new(4, 2, 1).unwrap();
        for item in [&b"a"[..], b"b", b"c", b"d", b"e", b"f"] {
            assert!(sketch.incr_by(item, 40).is_ok());
        }
        assert_eq!(sketch.count(), 240);
        for row in counters(&sketch).chunks(4) {
            assert_eq!(row.iter().sum::<u64>(), 240);
        }
    }

    #[test]
    fn a_refused_increment_leaves_every_counter_as_it_was() {
        // `test_incrby_rejection_undoes_partial_writes`: four rows of two
        // 1-byte counters, where `a` meets `filler` in one of the rows.
        let mut sketch = CountMinSketch::new(2, 4, 1).unwrap();
        assert_eq!(sketch.incr_by(b"filler", 200), Ok(200));
        let before = sketch.clone();
        assert_eq!(sketch.incr_by(b"a", 100), Err(IncrementError::Overflow));
        assert_eq!(sketch, before);
        assert_eq!(sketch.incr_by(b"filler", 1), Ok(201));

        // The same when a later row refuses, after the rows before it have
        // been changed. One item shares only its last counter with `filler`,
        // another only its first.
        let empty = CountMinSketch::new(2, 4, 1).unwrap();
        let shared_rows = |item: &[u8]| {
            [0, 1, 2, 3].map(|row| empty.cell_of(item, row) == empty.cell_of(b"filler", row))
        };
        let find = |rows: [bool; 4]| {
            (0..10_000)
                .map(|number| format!("item{number}").into_bytes())
                .find(|item| shared_rows(item) == rows)
                .unwrap()
        };
        // Three rows take the increment before the last one is too full.
        let last = find([false, false, false, true]);
        // The first row has enough for the decrement; the second has nothing.
        let first = find([true, false, false, false]);
        for (item, value, error) in [
            (last, 100, IncrementError::Overflow),
            (first, -1, IncrementError::Underflow),
        ] {
            let mut sketch = empty.clone();
            assert_eq!(sketch.incr_by(b"filler", 200), Ok(200));
            let before = sketch.clone();
            assert_eq!(sketch.incr_by(&item, value), Err(error));
            assert_eq!(sketch, before);
        }
    }

    #[test]
    fn debug_output_leaves_the_counters_out() {
        let sketch = CountMinSketch::new(2000, 7, 4).unwrap();
        assert_eq!(
            format!("{sketch:?}"),
            "CountMinSketch { width: 2000, depth: 7, cell_size: 4, count: 0, .. }"
        );
    }

    /// The sketch that counting these items in an empty one leaves.
    fn counted(width: u64, depth: u64, cell_size: u8, items: &[(&str, i64)]) -> CountMinSketch {
        let mut sketch = CountMinSketch::new(width, depth, cell_size).unwrap();
        for (item, value) in items {
            sketch.incr_by(item.as_bytes(), *value).unwrap();
        }
        sketch
    }

    /// A sketch with these counters, row after row, and this total count.
    fn holding(
        width: u64,
        depth: u64,
        cell_size: u8,
        counts: &[u64],
        count: u64,
    ) -> CountMinSketch {
        let mut sketch = CountMinSketch::new(width, depth, cell_size).unwrap();
        assert_eq!(counts.len() as u64, width * depth);
        for (cell, value) in counts.iter().enumerate() {
            sketch.set_cell(cell, *value);
        }
        sketch.count = count;
        sketch
    }

    #[test]
    fn a_merge_leaves_the_weighted_sum_of_its_sources() {
        // `test_merge_cell_size` of RedisBloom's own tests.
        let a = counted(20, 5, 2, &[("x", 10)]);
        let b = counted(20, 5, 2, &[("x", 7)]);
        let mut merged = CountMinSketch::new(20, 5, 2).unwrap();
        assert_eq!(merged.merge(&[(Some(&a), 1), (Some(&b), 1)]), Ok(()));
        assert_eq!((merged.query(b"x"), merged.count()), (17, 17));
        assert_eq!(merged, counted(20, 5, 2, &[("x", 17)]));
        assert_eq!(merged.merge(&[(Some(&a), 1000), (Some(&b), 1)]), Ok(()));
        assert_eq!((merged.query(b"x"), merged.count()), (10_007, 10_007));
        // Ten thousand times ten is more than two bytes hold.
        let before = merged.clone();
        let refused = Err(MergeError::Overflow);
        assert_eq!(merged.merge(&[(Some(&a), 10_000), (Some(&b), 1)]), refused);
        assert_eq!(merged, before);

        // A merge is as good as counting every item again, as often as the
        // weight of its sketch says.
        let a = counted(8, 3, 4, &[("x", 10), ("y", 1), ("z", 4)]);
        let b = counted(8, 3, 4, &[("y", 6), ("w", 2)]);
        let mut merged = CountMinSketch::new(8, 3, 4).unwrap();
        assert_eq!(merged.merge(&[(Some(&a), 2), (Some(&b), 3)]), Ok(()));
        let again = [("x", 20), ("y", 2), ("z", 8), ("y", 18), ("w", 6)];
        assert_eq!(merged, counted(8, 3, 4, &again));
        assert_eq!(merged.count(), 2 * 15 + 3 * 8);
        // A negative weight takes a sketch out of one that holds it.
        let both = merged.clone();
        assert_eq!(merged.merge(&[(Some(&both), 1), (Some(&b), -3)]), Ok(()));
        assert_eq!(merged, counted(8, 3, 4, &[("x", 20), ("y", 2), ("z", 8)]));
        // The sources are only read.
        assert_eq!(a, counted(8, 3, 4, &[("x", 10), ("y", 1), ("z", 4)]));
        assert_eq!(b, counted(8, 3, 4, &[("y", 6), ("w", 2)]));
    }

    #[test]
    fn what_the_destination_held_is_dropped_unless_it_is_a_source() {
        let a = counted(8, 3, 4, &[("x", 10)]);
        let mut merged = counted(8, 3, 4, &[("old", 99), ("x", 1)]);
        assert_eq!(merged.merge(&[(Some(&a), 1)]), Ok(()));
        assert_eq!(merged, a);
        // A weight of zero leaves nothing of its sketch, and no source at
        // all leaves nothing.
        assert_eq!(merged.merge(&[(Some(&a), 0)]), Ok(()));
        assert_eq!(merged, CountMinSketch::new(8, 3, 4).unwrap());
        let mut merged = a.clone();
        assert_eq!(merged.merge(&[]), Ok(()));
        assert_eq!(merged, CountMinSketch::new(8, 3, 4).unwrap());
    }

    #[test]
    fn a_sketch_is_merged_into_itself_where_it_is() {
        // The steps of RedisBloom's `test_merge_success_large`, in a smaller
        // sketch: the destination is its own first source.
        let names = |prefix: &str| (0..100).map(|n| format!("{prefix}{n}")).collect::<Vec<_>>();
        let (foo, bar) = (names("foo"), names("bar"));
        let of = |items: &[String], value| {
            let items: Vec<(&str, i64)> = items.iter().map(|item| (item.as_str(), value)).collect();
            counted(300, 5, 4, &items)
        };
        let mut merged = of(&foo, 1);
        let same = of(&foo, 1);
        let other = of(&bar, 1);
        let array = merged.cells.as_ptr();

        assert_eq!(merged.merge(&[(None, 1), (Some(&same), -1)]), Ok(()));
        assert_eq!(merged, CountMinSketch::new(300, 5, 4).unwrap());
        assert_eq!(merged.merge(&[(None, 1), (Some(&same), 2)]), Ok(()));
        assert_eq!((merged.clone(), merged.count()), (of(&foo, 2), 200));
        assert_eq!(merged.merge(&[(None, 1), (Some(&same), -1)]), Ok(()));
        assert_eq!((merged.clone(), merged.count()), (of(&foo, 1), 100));

        // Add the other sketch ten times, then take it out two at a time.
        for round in 1..=10 {
            assert_eq!(merged.merge(&[(None, 1), (Some(&other), 1)]), Ok(()));
            assert_eq!(merged.count(), 100 + round * 100);
        }
        let mut expected = of(&foo, 1);
        for item in &bar {
            expected.incr_by(item.as_bytes(), 10).unwrap();
        }
        assert_eq!(merged, expected);
        for round in 1..=5 {
            assert_eq!(merged.merge(&[(Some(&other), -2), (None, 1)]), Ok(()));
            assert_eq!(merged.count(), 1_100 - round * 200);
        }
        assert_eq!(merged, of(&foo, 1));
        // Nothing of it is left to take out.
        let refused = Err(MergeError::Overflow);
        assert_eq!(merged.merge(&[(None, 1), (Some(&other), -1)]), refused);
        assert_eq!(merged.merge(&[(Some(&other), -1), (None, 1)]), refused);
        assert_eq!(merged, of(&foo, 1));

        // It may be named more than once, and need not come first. Each time
        // it is read as it was before the merge.
        assert_eq!(merged.merge(&[(None, 1), (None, 1)]), Ok(()));
        assert_eq!(merged, of(&foo, 2));
        assert_eq!(
            merged.merge(&[(Some(&same), 1), (None, 3), (None, -1)]),
            Ok(())
        );
        assert_eq!(merged, of(&foo, 5));
        assert_eq!(merged.merge(&[(None, 4), (None, -4)]), Ok(()));
        assert_eq!(merged, CountMinSketch::new(300, 5, 4).unwrap());

        // No merge moved the counters or touched the sources.
        assert_eq!(merged.cells.as_ptr(), array);
        assert_eq!((same, other), (of(&foo, 1), of(&bar, 1)));
    }

    #[test]
    fn a_merge_whose_sum_does_not_fit_is_refused_and_changes_nothing() {
        let refused = Err(MergeError::Overflow);
        // `test_merge_overflow_large_cell`: four billion fits four bytes,
        // twice that does not, and nothing may go below zero.
        let other = counted(2, 2, 4, &[("foo", 4_000_000_000)]);
        let mut merged = other.clone();
        for weights in [(1, -2), (-2, -2), (-2, 1), (2, 0), (0, 2), (-1, -1)] {
            let sources = [(None, weights.0), (Some(&other), weights.1)];
            assert_eq!(merged.merge(&sources), refused, "{weights:?}");
            assert_eq!(merged, other, "{weights:?}");
        }

        // `test_merge_overflow_large_weight`.
        let other = counted(2, 2, 4, &[("foo", 4)]);
        let mut merged = other.clone();
        for weights in [
            (i64::MAX, -4_000_000_000),
            (8_000_000_000, -4_000_000_000),
            (-8_000_000_000, 4_000_000_000),
            (-800_000_000_000, 8_000_000_000),
            (-1, -1),
            (-5, -4),
        ] {
            let sources = [(None, weights.0), (Some(&other), weights.1)];
            assert_eq!(merged.merge(&sources), refused, "{weights:?}");
            assert_eq!(merged, other, "{weights:?}");
        }
        // Huge weights are fine as long as every step fits.
        let sources = [
            (None, -922_337_203_685_477_500),
            (Some(&other), 922_337_203_685_477_502),
        ];
        assert_eq!(merged.merge(&sources), Ok(()));
        assert_eq!(merged, counted(2, 2, 4, &[("foo", 8)]));

        // Every counter is checked before the first is written: here only
        // the last one has no room.
        let source = holding(3, 2, 1, &[1, 2, 3, 4, 5, 128], 15);
        let mut merged = holding(3, 2, 1, &[9, 9, 9, 9, 9, 9], 27);
        let before = merged.clone();
        assert_eq!(merged.merge(&[(Some(&source), 2)]), refused);
        assert_eq!(merged, before);
        assert_eq!(merged.merge(&[(None, 1), (Some(&source), 1)]), Ok(()));
        assert_eq!(merged, holding(3, 2, 1, &[10, 11, 12, 13, 14, 137], 42));
    }

    #[test]
    fn a_counter_may_be_filled_to_its_maximum_by_a_merge() {
        for cell_size in [1, 2, 4, 8] {
            let largest = cell_max(cell_size);
            let most = counted(1, 1, cell_size, &[("a", largest as i64 - 1)]);
            let one = counted(1, 1, cell_size, &[("a", 1)]);
            let mut merged = CountMinSketch::new(1, 1, cell_size).unwrap();
            assert_eq!(merged.merge(&[(Some(&most), 1), (Some(&one), 1)]), Ok(()));
            assert_eq!((merged.query(b"a"), merged.count()), (largest, largest));
            // One more is too much, and so is one below zero.
            let full = merged.clone();
            for sources in [
                [(None, 1), (Some(&one), 1)],
                [(Some(&one), -1), (Some(&one), 0)],
            ] {
                assert_eq!(merged.merge(&sources), Err(MergeError::Overflow));
                assert_eq!(merged, full);
            }
            assert_eq!(merged.merge(&[(None, 1), (Some(&most), -1)]), Ok(()));
            assert_eq!(merged, one);
        }
    }

    #[test]
    fn a_sum_is_added_up_in_the_order_of_the_sources() {
        let refused = Err(MergeError::Overflow);
        // A quarter of the range of a signed 64-bit integer in one counter.
        let quarter = counted(1, 1, 8, &[("a", 1 << 62)]);
        let one = counted(1, 1, 8, &[("a", 1)]);
        let mut merged = CountMinSketch::new(1, 1, 8).unwrap();
        // Two quarters do not fit, even though the third source takes one
        // back; in another order the same sources merge.
        let sources = [
            (Some(&quarter), 1),
            (Some(&quarter), 1),
            (Some(&quarter), -1),
        ];
        assert_eq!(merged.merge(&sources), refused);
        assert_eq!(merged, CountMinSketch::new(1, 1, 8).unwrap());
        let sources = [
            (Some(&quarter), 1),
            (Some(&quarter), -1),
            (Some(&quarter), 1),
        ];
        assert_eq!(merged.merge(&sources), Ok(()));
        assert_eq!(merged, quarter);

        // A product that does not fit refuses the merge by itself.
        let sources = [(Some(&quarter), 2), (Some(&quarter), -1)];
        assert_eq!(merged.merge(&sources), refused);
        // On the way a sum may be as negative as an integer gets.
        let sources = [
            (Some(&one), i64::MIN),
            (Some(&one), i64::MAX),
            (Some(&one), 2),
        ];
        assert_eq!(merged.merge(&sources), Ok(()));
        assert_eq!(merged, one);
        let sources = [(Some(&one), i64::MIN), (Some(&one), -1)];
        assert_eq!(merged.merge(&sources), refused);
        assert_eq!(merged, one);
    }

    #[test]
    fn the_total_count_of_a_merge_has_to_fit_as_well() {
        // Two items with counters of their own: three times each of them
        // fits a counter, three times their total does not fit the count.
        let source = counted(1000, 1, 8, &[("a", 1 << 61), ("b", 1 << 61)]);
        assert_eq!([source.query(b"a"), source.query(b"b")], [1 << 61; 2]);
        let mut merged = CountMinSketch::new(1000, 1, 8).unwrap();
        assert_eq!(
            merged.merge(&[(Some(&source), 3)]),
            Err(MergeError::Overflow)
        );
        assert_eq!(merged, CountMinSketch::new(1000, 1, 8).unwrap());
        assert_eq!(
            merged.merge(&[(Some(&source), 1), (Some(&source), 1)]),
            Err(MergeError::Overflow)
        );
        // The largest count there is can be merged, and taken out again.
        let full = counted(1000, 1, 8, &[("a", i64::MAX)]);
        assert_eq!(merged.merge(&[(Some(&full), 1)]), Ok(()));
        assert_eq!(merged.count(), i64::MAX as u64);
        assert_eq!(merged.merge(&[(None, 1), (Some(&full), -1)]), Ok(()));
        assert_eq!(merged, CountMinSketch::new(1000, 1, 8).unwrap());
    }

    #[test]
    fn only_sketches_of_one_layout_are_merged() {
        let sketch = CountMinSketch::new(4, 5, 2).unwrap();
        assert_eq!(sketch.can_merge(&sketch.clone()), Ok(()));
        // The same number of counters is not the same dimensions.
        for (width, depth) in [(5, 4), (4, 6), (3, 5), (20, 1), (2, 10)] {
            let other = CountMinSketch::new(width, depth, 2).unwrap();
            assert_eq!(sketch.can_merge(&other), Err(MergeError::Dimensions));
        }
        for cell_size in [1, 4, 8] {
            let other = CountMinSketch::new(4, 5, cell_size).unwrap();
            assert_eq!(sketch.can_merge(&other), Err(MergeError::CellSize));
            // The dimensions are looked at first.
            let other = CountMinSketch::new(5, 4, cell_size).unwrap();
            assert_eq!(sketch.can_merge(&other), Err(MergeError::Dimensions));
        }

        // A merge reads no sketch it has not asked this of, wherever the
        // sketch stands among the sources.
        let fine = counted(4, 5, 2, &[("a", 3)]);
        let narrow = counted(4, 5, 1, &[("a", 3)]);
        let turned = counted(5, 4, 2, &[("a", 3)]);
        let mut merged = counted(4, 5, 2, &[("kept", 1)]);
        for (source, error) in [
            (&narrow, MergeError::CellSize),
            (&turned, MergeError::Dimensions),
        ] {
            assert_eq!(merged.merge(&[(Some(source), 1)]), Err(error));
            assert_eq!(
                merged.merge(&[(Some(&fine), 1), (None, 1), (Some(source), 0)]),
                Err(error)
            );
            assert_eq!(merged, counted(4, 5, 2, &[("kept", 1)]));
        }
    }
}
