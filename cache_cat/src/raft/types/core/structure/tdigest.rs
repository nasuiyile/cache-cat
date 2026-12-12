//! T-digest with the node layout of `t-digest-c`, the library behind the
//! TDIGEST commands of RedisBloom (v8.12.0).
//!
//! A digest summarizes its samples as centroids, each a mean and the number of
//! samples it stands for. They sit in two parallel arrays. The first
//! `merged_nodes` are the centroids the last compression left, in ascending
//! order of mean. Samples added since then follow them one node each, in the
//! order they arrived, until the next compression sorts and merges everything.
//!
//! All of this is replicated state, the unmerged tail and the compression
//! counter included: when a digest is compressed decides which centroids it
//! ends up with. A digest therefore changes only through the log, and a
//! snapshot stores it exactly as it is.

use serde::{Deserialize, Serialize};

/// `TD_DEFAULT_COMPRESSION`: what TDIGEST.CREATE uses when no compression is
/// given.
pub const TDIGEST_DEFAULT_COMPRESSION: u32 = 100;

/// `cap_from_compression`: a digest holds up to `6 * compression + 10` nodes.
const CAPACITY_PER_COMPRESSION: u32 = 6;
const CAPACITY_BASE: u32 = 10;

/// The largest compression a digest can have: `t-digest-c` refuses one whose
/// node capacity does not fit a C `int`.
///
/// RedisBloom also refuses a digest whose node arrays it cannot allocate, and
/// that depends on the memory of the node. Here a digest is created without
/// node arrays, so this constant is the whole limit and every replica gives
/// the same answer.
pub const TDIGEST_MAX_COMPRESSION: u32 =
    (i32::MAX as u32 - CAPACITY_BASE) / CAPACITY_PER_COMPRESSION;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TDigestError {
    /// The compression is zero or above `TDIGEST_MAX_COMPRESSION`.
    InvalidCompression,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "UncheckedTDigest")]
pub struct TDigest {
    /// How finely the digest resolves its samples: a higher value keeps more
    /// and smaller centroids.
    compression: u32,
    /// Smallest and largest sample. An empty digest holds `f64::MAX` and
    /// `-f64::MAX`, as `td_reset` leaves them.
    min: f64,
    max: f64,
    /// Nodes at the front that the last compression produced. The rest of the
    /// arrays is the unmerged tail.
    merged_nodes: u32,
    /// Compressions since the digest was created or reset.
    total_compressions: u64,
    /// Samples the merged centroids stand for, and samples in the tail.
    merged_weight: i64,
    unmerged_weight: i64,
    /// Mean and weight of every node in use. Both arrays have the same length,
    /// which never exceeds `capacity()`.
    means: Vec<f64>,
    weights: Vec<i64>,
}

impl TDigest {
    /// An empty digest (`td_init`).
    ///
    /// `t-digest-c` allocates both node arrays in full here. This digest
    /// starts without any and lets them grow as samples arrive, so one that
    /// holds few samples stays small. How much is allocated is local to a
    /// node; the capacity that commands observe follows from the compression.
    pub fn new(compression: u32) -> Result<Self, TDigestError> {
        if !(1..=TDIGEST_MAX_COMPRESSION).contains(&compression) {
            return Err(TDigestError::InvalidCompression);
        }
        Ok(Self {
            compression,
            min: f64::MAX,
            max: -f64::MAX,
            merged_nodes: 0,
            total_compressions: 0,
            merged_weight: 0,
            unmerged_weight: 0,
            means: Vec::new(),
            weights: Vec::new(),
        })
    }

    pub fn compression(&self) -> u32 {
        self.compression
    }

    /// The number of nodes the digest can hold.
    pub fn capacity(&self) -> u32 {
        capacity_for(self.compression)
    }

    /// Nodes in use, merged centroids and unmerged tail together.
    pub fn node_count(&self) -> usize {
        self.means.len()
    }

    /// Samples the digest stands for (`td_size`).
    pub fn observations(&self) -> i64 {
        self.merged_weight + self.unmerged_weight
    }

    /// Heap owned by the digest in this process: both node arrays at their
    /// allocated capacity.
    pub fn estimated_heap_usage(&self) -> usize {
        let means = self.means.capacity().saturating_mul(size_of::<f64>());
        let weights = self.weights.capacity().saturating_mul(size_of::<i64>());
        means.saturating_add(weights)
    }
}

/// Cannot overflow for a compression up to `TDIGEST_MAX_COMPRESSION`.
fn capacity_for(compression: u32) -> u32 {
    CAPACITY_PER_COMPRESSION * compression + CAPACITY_BASE
}

/// `TDigest` as read from a snapshot, before its node counts are checked. The
/// fields mirror `TDigest` one for one.
#[derive(Deserialize)]
struct UncheckedTDigest {
    compression: u32,
    min: f64,
    max: f64,
    merged_nodes: u32,
    total_compressions: u64,
    merged_weight: i64,
    unmerged_weight: i64,
    means: Vec<f64>,
    weights: Vec<i64>,
}

impl TryFrom<UncheckedTDigest> for TDigest {
    type Error = &'static str;

    /// The node arrays are indexed by these counts, so a snapshot in which
    /// they disagree is refused here instead of panicking later while a log
    /// entry is applied.
    ///
    /// Means and weights themselves are taken as they are. Merging centroids
    /// is floating-point arithmetic on whatever samples the digest was given,
    /// and no value it can produce may keep a node from restoring its state.
    fn try_from(raw: UncheckedTDigest) -> Result<Self, Self::Error> {
        if !(1..=TDIGEST_MAX_COMPRESSION).contains(&raw.compression) {
            return Err("t-digest compression out of range");
        }
        if raw.means.len() != raw.weights.len() {
            return Err("t-digest node arrays differ in length");
        }
        let nodes = u64::try_from(raw.means.len()).map_err(|_| "t-digest has too many nodes")?;
        if nodes > u64::from(capacity_for(raw.compression)) {
            return Err("t-digest holds more nodes than its capacity");
        }
        if u64::from(raw.merged_nodes) > nodes {
            return Err("t-digest counts more merged nodes than it holds");
        }
        Ok(Self {
            compression: raw.compression,
            min: raw.min,
            max: raw.max,
            merged_nodes: raw.merged_nodes,
            total_compressions: raw.total_compressions,
            merged_weight: raw.merged_weight,
            unmerged_weight: raw.unmerged_weight,
            means: raw.means,
            weights: raw.weights,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A digest as later commands will leave it: two merged centroids and one
    /// sample waiting in the tail.
    fn filled() -> TDigest {
        TDigest {
            compression: 100,
            min: -2.5,
            max: 40.0,
            merged_nodes: 2,
            total_compressions: 3,
            merged_weight: 7,
            unmerged_weight: 1,
            means: vec![-1.25, 8.0, 40.0],
            weights: vec![3, 4, 1],
        }
    }

    fn encoded(digest: &TDigest) -> Vec<u8> {
        bincode2::serialize(digest).unwrap()
    }

    fn decoded(bytes: &[u8]) -> Result<TDigest, String> {
        bincode2::deserialize(bytes).map_err(|error| error.to_string())
    }

    #[test]
    fn new_digest_is_empty_and_owns_no_heap() {
        let digest = TDigest::new(TDIGEST_DEFAULT_COMPRESSION).unwrap();
        assert_eq!(digest.compression(), 100);
        assert_eq!(digest.capacity(), 610);
        assert_eq!((digest.node_count(), digest.observations()), (0, 0));
        assert_eq!((digest.min, digest.max), (f64::MAX, -f64::MAX));
        assert_eq!((digest.merged_nodes, digest.total_compressions), (0, 0));
        // t-digest-c would hold 610 nodes of 16 bytes from the start.
        assert_eq!(digest.estimated_heap_usage(), 0);
    }

    #[test]
    fn compression_is_limited_by_the_node_capacity_of_t_digest_c() {
        assert_eq!(TDIGEST_MAX_COMPRESSION, 357_913_939);
        assert_eq!(TDigest::new(1).unwrap().capacity(), 16);
        // The largest capacity is the last one that fits a C `int`.
        let largest = TDigest::new(TDIGEST_MAX_COMPRESSION).unwrap();
        assert_eq!(largest.capacity(), 2_147_483_644);
        assert!(i64::from(largest.capacity()) + 6 > i64::from(i32::MAX));
        assert_eq!(largest.estimated_heap_usage(), 0);

        for compression in [0, TDIGEST_MAX_COMPRESSION + 1, u32::MAX] {
            assert_eq!(
                TDigest::new(compression),
                Err(TDigestError::InvalidCompression),
                "{compression}"
            );
        }
    }

    #[test]
    fn heap_usage_counts_allocated_capacity_which_is_local() {
        let mut digest = filled();
        assert_eq!(digest.estimated_heap_usage(), 3 * 16);
        // Spare capacity is local: a replica that grew the arrays in place
        // has some, one that copied the digest during a snapshot has none.
        digest.means.reserve_exact(61);
        digest.weights.reserve_exact(61);
        assert_eq!(digest.estimated_heap_usage(), 64 * 16);
        assert_eq!(digest, filled());
        assert_eq!(digest.clone().estimated_heap_usage(), 3 * 16);
    }

    #[test]
    fn snapshot_encoding_keeps_the_exact_state() {
        for digest in [
            TDigest::new(1).unwrap(),
            TDigest::new(500).unwrap(),
            filled(),
        ] {
            let restored = decoded(&encoded(&digest)).unwrap();
            assert_eq!(restored, digest);
            assert_eq!(encoded(&restored), encoded(&digest));
        }
        // The unmerged tail and the counters are part of the state.
        let restored = decoded(&encoded(&filled())).unwrap();
        assert_eq!((restored.node_count(), restored.observations()), (3, 8));
        assert_eq!((restored.merged_nodes, restored.total_compressions), (2, 3));
    }

    #[test]
    fn snapshot_keeps_means_that_are_not_ordinary_numbers() {
        // Nothing a merge can compute may make a digest impossible to restore.
        let mut digest = filled();
        digest.means = vec![f64::NEG_INFINITY, -0.0, f64::NAN];
        digest.min = f64::NEG_INFINITY;
        let restored = decoded(&encoded(&digest)).unwrap();
        let bits = |digest: &TDigest| {
            digest
                .means
                .iter()
                .map(|mean| mean.to_bits())
                .collect::<Vec<_>>()
        };
        assert_eq!(bits(&restored), bits(&digest));
        assert_eq!(restored.min, f64::NEG_INFINITY);
    }

    #[test]
    fn snapshot_with_inconsistent_node_counts_is_rejected() {
        let rejected = |change: fn(&mut TDigest)| {
            let mut digest = filled();
            change(&mut digest);
            decoded(&encoded(&digest)).unwrap_err()
        };
        assert!(rejected(|digest| digest.compression = 0).contains("compression out of range"));
        assert!(
            rejected(|digest| digest.compression = TDIGEST_MAX_COMPRESSION + 1)
                .contains("compression out of range")
        );
        assert!(rejected(|digest| digest.weights.push(1)).contains("differ in length"));
        assert!(rejected(|digest| digest.means.clear()).contains("differ in length"));
        assert!(rejected(|digest| digest.merged_nodes = 4).contains("more merged nodes"));
        // Compression 1 has room for 16 nodes.
        assert!(
            rejected(|digest| {
                digest.compression = 1;
                digest.means = vec![0.0; 17];
                digest.weights = vec![1; 17];
            })
            .contains("more nodes than its capacity")
        );

        // A full digest and one whose nodes are all merged are fine.
        let mut full = filled();
        full.compression = 1;
        full.means = vec![0.0; 16];
        full.weights = vec![1; 16];
        full.merged_nodes = 16;
        assert_eq!(decoded(&encoded(&full)).unwrap(), full);
    }
}
