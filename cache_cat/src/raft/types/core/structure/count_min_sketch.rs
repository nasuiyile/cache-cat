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

    #[test]
    fn debug_output_leaves_the_counters_out() {
        let sketch = CountMinSketch::new(2000, 7, 4).unwrap();
        assert_eq!(
            format!("{sketch:?}"),
            "CountMinSketch { width: 2000, depth: 7, cell_size: 4, count: 0, .. }"
        );
    }
}
