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
//!
//! The same samples must build the same digest on every replica and during
//! snapshot replay. A compression therefore sorts with a port of the
//! `t-digest-c` sorter, since nodes of equal mean merge differently depending
//! on the order a sorter leaves them in, and takes its one logarithm from the
//! `libm` crate rather than from the platform. Everything else is IEEE
//! arithmetic in the order of the C source.

use serde::{Deserialize, Serialize};
use std::f64::consts::PI;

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
    /// A sample that is NaN or infinite. Such a mean has no place in the
    /// order of the nodes.
    NotFinite,
    /// The digest cannot count another sample, or a compression left no free
    /// node.
    Overflow,
}

/// The arrays of a digest that takes its first sample start with room for
/// this many nodes: the capacity of the smallest digest.
const FIRST_NODE_ALLOCATION: usize = (CAPACITY_PER_COMPRESSION + CAPACITY_BASE) as usize;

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
        // `add` keeps the sum within range. Wrapping only matters for a
        // snapshot that was tampered with, which must not panic either.
        self.merged_weight.wrapping_add(self.unmerged_weight)
    }

    /// Compressions since the digest was created or reset.
    pub fn total_compressions(&self) -> u64 {
        self.total_compressions
    }

    /// Adds one sample (`td_add` with weight 1).
    ///
    /// The sample joins the unmerged tail. Once the tail reaches the last free
    /// node, the next sample compresses the digest before it joins, so a
    /// compression is paid for by the samples that filled the tail.
    ///
    /// An error means the sample was not added. The digest may have been
    /// compressed on the way all the same, which `total_compressions` shows.
    pub fn add(&mut self, value: f64) -> Result<(), TDigestError> {
        self.add_node(value, 1)
    }

    fn add_node(&mut self, mean: f64, weight: i64) -> Result<(), TDigestError> {
        if !mean.is_finite() {
            return Err(TDigestError::NotFinite);
        }
        let capacity = self.capacity() as usize;
        // `should_td_compress`
        if self.means.len() >= capacity - 1 {
            self.compress();
        }
        if self.means.len() >= capacity {
            return Err(TDigestError::Overflow);
        }
        let unmerged_weight = self
            .unmerged_weight
            .checked_add(weight)
            .filter(|unmerged| unmerged.checked_add(self.merged_weight).is_some())
            .ok_or(TDigestError::Overflow)?;
        // `t-digest-c` goes on to test `2π·W·ln W` of the new weight `W` for
        // infinity. No 64-bit weight comes near that, so the test, and the
        // logarithm it costs every sample, is left out.

        if mean < self.min {
            self.min = mean;
        }
        if mean > self.max {
            self.max = mean;
        }
        self.reserve_node(capacity);
        self.means.push(mean);
        self.weights.push(weight);
        self.unmerged_weight = unmerged_weight;
        Ok(())
    }

    /// Room for one more node. The arrays double until they reach the capacity
    /// of the digest and are never allocated beyond it, so a digest takes at
    /// most the memory `t-digest-c` gives it from the start.
    fn reserve_node(&mut self, capacity: usize) {
        fn grow<T>(nodes: &mut Vec<T>, capacity: usize) {
            if nodes.len() < nodes.capacity() {
                return;
            }
            let target = nodes
                .len()
                .saturating_mul(2)
                .clamp(FIRST_NODE_ALLOCATION, capacity);
            nodes.reserve_exact(target - nodes.len());
        }
        grow(&mut self.means, capacity);
        grow(&mut self.weights, capacity);
    }

    /// Sorts all nodes by mean and merges neighbours into centroids as far as
    /// the compression allows (`td_compress`). Without an unmerged tail there
    /// is nothing to do.
    ///
    /// `t-digest-c` can abandon a compression when `2π·W·ln W` of the total
    /// weight `W`, or the compression divided by it, is infinite. Neither
    /// happens for a 64-bit weight above 1, so a compression here always
    /// completes.
    fn compress(&mut self) {
        if self.means.len() == self.merged_nodes as usize {
            return;
        }
        NodeSorter {
            means: &mut self.means,
            weights: &mut self.weights,
        }
        .sort();
        let total_weight = self.merged_weight as f64 + self.unmerged_weight as f64;
        // A single sample has nothing to merge with.
        if total_weight > 1.0 {
            let centroids = merge_sorted(
                &mut self.means,
                &mut self.weights,
                f64::from(self.compression),
                total_weight,
            );
            self.means.truncate(centroids);
            self.weights.truncate(centroids);
        }
        // At most `capacity()`, which fits.
        self.merged_nodes = self.means.len() as u32;
        // The merged weight goes through a double as in the C source. Above
        // 2^53 samples it is rounded, and from then on it need not equal the
        // sum of the node weights. The cast saturates where C leaves the
        // conversion undefined.
        self.merged_weight = total_weight as i64;
        self.unmerged_weight = 0;
        self.total_compressions = self.total_compressions.wrapping_add(1);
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

/// The merge pass of `td_compress` over nodes sorted by mean. Each node joins
/// the centroid before it while the result stays small enough for its place
/// in the distribution: the bound is tight at both ends, where single samples
/// must stay apart, and loose in the middle. Returns how many centroids are
/// left at the front of the arrays; what follows them is stale.
///
/// The operations and their order are those of the C source. A different but
/// algebraically equal form would round differently and build other centroids.
fn merge_sorted(
    means: &mut [f64],
    weights: &mut [i64],
    compression: f64,
    total_weight: f64,
) -> usize {
    // The platform's `ln` may differ in the last bit from one libc to the
    // next, which is enough to move a merge decision.
    let normalizer = compression / (2.0 * PI * total_weight * libm::log(total_weight));
    let mut current = 0;
    let mut weight_so_far = 0.0;
    for next in 1..means.len() {
        let proposed_weight = weights[current] as f64 + weights[next] as f64;
        let z = proposed_weight * normalizer;
        // The share of the samples before the centroid, and up to its end if
        // it took the next node in.
        let q0 = weight_so_far / total_weight;
        let q2 = (weight_so_far + proposed_weight) / total_weight;
        if z <= q0 * (1.0 - q0) && z <= q2 * (1.0 - q2) {
            // The sum stays within range while `add` guards the total; see
            // `observations` for why it wraps.
            weights[current] = weights[current].wrapping_add(weights[next]);
            let delta = means[next] - means[current];
            means[current] += (delta * weights[next] as f64) / weights[current] as f64;
        } else {
            weight_so_far += weights[current] as f64;
            current += 1;
            weights[current] = weights[next];
            means[current] = means[next];
        }
    }
    current + 1
}

/// `td_qsort`: an introsort over the two node arrays, ordered by mean with the
/// weights moved in step.
///
/// The sort is not stable, and nodes of equal mean but different weight merge
/// differently depending on where it leaves them. A digest must therefore be
/// sorted by exactly these steps on every node and in every version. The
/// standard library promises no particular order of equal elements, so this
/// follows the C source comparison by comparison instead.
///
/// Indices are signed as in the C source: a partition that leaves nothing on
/// one side continues with an upper bound one below the lower.
struct NodeSorter<'a> {
    means: &'a mut [f64],
    weights: &'a mut [i64],
}

/// `TD_INSORT_THRESHOLD`: ranges up to this long are finished by insertion.
const INSERTION_SORT_RANGE: isize = 16;

impl NodeSorter<'_> {
    fn sort(&mut self) {
        // At most `capacity()` nodes, which fits.
        let nodes = self.means.len() as isize;
        if nodes < 2 {
            return;
        }
        // Twice the binary logarithm of the node count. A range that is still
        // not sorted at that depth is handed to heapsort.
        let mut depth_limit = 0;
        let mut remaining = nodes;
        while remaining > 1 {
            depth_limit += 2;
            remaining >>= 1;
        }
        self.introsort(0, nodes - 1, depth_limit);
    }

    #[inline]
    fn mean(&self, at: isize) -> f64 {
        self.means[at as usize]
    }

    #[inline]
    fn swap(&mut self, a: isize, b: isize) {
        self.means.swap(a as usize, b as usize);
        self.weights.swap(a as usize, b as usize);
    }

    /// Sorts the inclusive range `lo..=hi` (`td_introsort`): three-way
    /// partitioning around the median of three, recursing into the smaller
    /// side and looping on the larger.
    fn introsort(&mut self, mut lo: isize, mut hi: isize, mut depth_limit: u32) {
        while hi - lo > INSERTION_SORT_RANGE {
            if depth_limit == 0 {
                self.heap_sort(lo, hi);
                return;
            }
            depth_limit -= 1;
            let mid = lo + (hi - lo) / 2;
            let pivot = self.median_of_three(lo, mid, hi);
            // While scanning: `lo..lt` is below the pivot, `lt..at` equals
            // it, and everything after `gt` is above it.
            let mut lt = lo;
            let mut at = lo;
            let mut gt = hi;
            while at <= gt {
                let mean = self.mean(at);
                if mean < pivot {
                    self.swap(at, lt);
                    lt += 1;
                    at += 1;
                } else if pivot < mean {
                    self.swap(at, gt);
                    gt -= 1;
                } else {
                    at += 1;
                }
            }
            let below = lt - lo;
            let above = hi - gt;
            if below < above {
                if below > 1 {
                    self.introsort(lo, lt - 1, depth_limit);
                }
                lo = gt + 1;
            } else {
                if above > 1 {
                    self.introsort(gt + 1, hi, depth_limit);
                }
                hi = lt - 1;
            }
        }
        self.insertion_sort(lo, hi);
    }

    /// Orders the three nodes among themselves and returns the middle mean
    /// (`td_median3`).
    fn median_of_three(&mut self, lo: isize, mid: isize, hi: isize) -> f64 {
        if self.mean(mid) < self.mean(lo) {
            self.swap(lo, mid);
        }
        if self.mean(hi) < self.mean(lo) {
            self.swap(lo, hi);
        }
        if self.mean(hi) < self.mean(mid) {
            self.swap(mid, hi);
        }
        self.mean(mid)
    }

    /// `td_insertion_sort` of the inclusive range `lo..=hi`.
    fn insertion_sort(&mut self, lo: isize, hi: isize) {
        for at in lo + 1..=hi {
            let mean = self.means[at as usize];
            let weight = self.weights[at as usize];
            let mut slot = at - 1;
            while slot >= lo && mean < self.mean(slot) {
                self.means[(slot + 1) as usize] = self.means[slot as usize];
                self.weights[(slot + 1) as usize] = self.weights[slot as usize];
                slot -= 1;
            }
            self.means[(slot + 1) as usize] = mean;
            self.weights[(slot + 1) as usize] = weight;
        }
    }

    /// `td_heap_sort` of the inclusive range `lo..=hi`, the fallback that
    /// bounds the work for an input built to defeat the pivot.
    fn heap_sort(&mut self, lo: isize, hi: isize) {
        let nodes = hi - lo + 1;
        for root in (0..nodes / 2).rev() {
            self.sift_down(lo, root, nodes);
        }
        for end in (1..nodes).rev() {
            self.swap(lo, lo + end);
            self.sift_down(lo, 0, end);
        }
    }

    /// `td_sift_down`: restores the max-heap of `nodes` nodes that starts at
    /// `lo`, from heap index `at` down.
    fn sift_down(&mut self, lo: isize, mut at: isize, nodes: isize) {
        while at < nodes / 2 {
            let mut child = 2 * at + 1;
            if child + 1 < nodes && self.mean(lo + child) < self.mean(lo + child + 1) {
                child += 1;
            }
            // Not `>=`: a NaN mean compares false either way, and the C
            // source stops here for it.
            if !(self.mean(lo + at) < self.mean(lo + child)) {
                break;
            }
            self.swap(lo + at, lo + child);
            at = child;
        }
    }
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

    /// xorshift64. The reference model draws the same samples from it.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }

        fn unit(&mut self) -> f64 {
            (self.next() >> 11) as f64 / (1u64 << 53) as f64
        }
    }

    fn sample(kind: &str, rng: &mut Rng, at: usize, count: usize) -> f64 {
        match kind {
            "uniform" => rng.unit() * 1000.0 - 500.0,
            "ties" => (rng.next() % 50) as f64,
            "mixed" => {
                if rng.next() % 4 == 0 {
                    (rng.next() % 10) as f64
                } else {
                    rng.unit() * 10.0
                }
            }
            "extreme" => {
                let magnitude = rng.unit() * 1.7e308;
                if rng.next() & 1 == 1 {
                    -magnitude
                } else {
                    magnitude
                }
            }
            "ascending" => at as f64,
            "descending" => (count - at) as f64,
            "constant" => 42.0,
            "sawtooth" => (at % 97) as f64,
            _ => panic!("{kind}"),
        }
    }

    fn filled_with(kind: &str, compression: u32, count: usize) -> TDigest {
        let seed = 0x9E37_79B9_7F4A_7C15 ^ (u64::from(compression) * 0x100_0000_01B3);
        let mut rng = Rng(seed ^ kind.len() as u64);
        let mut digest = TDigest::new(compression).unwrap();
        for at in 0..count {
            digest.add(sample(kind, &mut rng, at, count)).unwrap();
        }
        digest
    }

    /// FNV-1a over the whole state. Every NaN counts as the same value: its
    /// sign and payload depend on the CPU that produced it.
    fn checksum(digest: &TDigest) -> u64 {
        let bits = |value: f64| {
            if value.is_nan() {
                0x7FF8_0000_0000_0000
            } else {
                value.to_bits()
            }
        };
        let mut words = vec![
            u64::from(digest.compression),
            u64::from(digest.merged_nodes),
            digest.total_compressions,
            digest.merged_weight as u64,
            digest.unmerged_weight as u64,
            bits(digest.min),
            bits(digest.max),
            digest.means.len() as u64,
        ];
        words.extend(digest.means.iter().map(|mean| bits(*mean)));
        words.extend(digest.weights.iter().map(|weight| *weight as u64));
        let mut hash: u64 = 0xCBF2_9CE4_8422_2325;
        for byte in words.iter().flat_map(|word| word.to_le_bytes()) {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x100_0000_01B3);
        }
        hash
    }

    /// What `t-digest-c` builds from the same samples: a checksum of the whole
    /// digest, then its merged nodes, all nodes and compressions.
    ///
    /// The numbers come from a transliteration of `td_add`, `td_compress` and
    /// `td_qsort` into another language, written from the C source and run on
    /// these scenarios. They cover means that tie, sorted and constant input,
    /// the heapsort fallback and samples large enough to overflow a mean. A
    /// change to the sorter, to the merge arithmetic or to the logarithm shows
    /// up here as a different digest.
    #[test]
    fn digests_match_a_reference_model_of_t_digest_c() {
        let expected: [(&str, u32, usize, u64, u32, usize, u64); 32] = [
            ("uniform", 1, 3_000, 0x0064_6cc1_6330_e957, 7, 11, 345),
            ("uniform", 5, 5_000, 0xceef_1cc0_beac_fb0d, 9, 20, 170),
            ("uniform", 100, 30_000, 0xc44f_7d66_68b7_0653, 60, 84, 54),
            (
                "uniform",
                1000,
                60_000,
                0x76bd_e825_3a28_f723,
                356,
                3198,
                10,
            ),
            ("ties", 1, 3_000, 0x04ec_9067_97ed_0a38, 7, 8, 340),
            ("ties", 5, 5_000, 0xa073_2d3e_4b30_6c63, 10, 19, 166),
            ("ties", 100, 30_000, 0xadf0_d420_e317_8e53, 48, 170, 53),
            ("ties", 1000, 60_000, 0x8852_cc07_20df_e59c, 292, 2999, 10),
            ("mixed", 1, 3_000, 0xd5fe_e4de_ebe1_1f7b, 7, 15, 340),
            ("mixed", 5, 5_000, 0xf8d4_d8a4_5033_98bc, 12, 17, 173),
            ("mixed", 100, 30_000, 0x0bbe_cc08_0a5a_5966, 58, 73, 54),
            ("mixed", 1000, 60_000, 0xbaef_ad57_0b02_4b14, 347, 3141, 10),
            ("extreme", 1, 3_000, 0xd73a_52fb_7a1a_e600, 6, 11, 315),
            ("extreme", 5, 5_000, 0xd14d_be3b_24d6_22d5, 8, 24, 156),
            ("extreme", 100, 30_000, 0xb3d1_5ce8_775d_4ba8, 58, 578, 53),
            (
                "extreme",
                1000,
                60_000,
                0xa826_87c3_e02f_57df,
                349,
                3154,
                10,
            ),
            ("ascending", 1, 3_000, 0xed14_a126_c1b1_008a, 7, 8, 349),
            ("ascending", 5, 5_000, 0x70b8_d693_8ab4_62e3, 11, 12, 170),
            ("ascending", 100, 30_000, 0xd615_fae6_d599_57f3, 55, 511, 53),
            (
                "ascending",
                1000,
                60_000,
                0x8cdd_1f29_9bb5_c9a7,
                350,
                3195,
                10,
            ),
            ("descending", 1, 3_000, 0x235f_2251_3f43_ecac, 7, 12, 341),
            ("descending", 5, 5_000, 0xb44d_f29b_e089_f8f7, 10, 21, 172),
            (
                "descending",
                100,
                30_000,
                0xfd38_88c1_a4f9_8aea,
                56,
                507,
                53,
            ),
            (
                "descending",
                1000,
                60_000,
                0xe2fd_8b1e_82b5_581b,
                350,
                3198,
                10,
            ),
            ("constant", 1, 3_000, 0x9722_6850_01d3_47b2, 7, 8, 349),
            ("constant", 5, 5_000, 0x5a57_d1ec_7135_c805, 11, 12, 170),
            ("constant", 100, 30_000, 0xe591_1e1b_8fc8_f337, 55, 511, 53),
            (
                "constant",
                1000,
                60_000,
                0xb1e7_4023_3121_97b7,
                350,
                3195,
                10,
            ),
            ("sawtooth", 1, 3_000, 0xaf73_89cc_9414_3fe2, 7, 9, 344),
            ("sawtooth", 5, 5_000, 0x9bb0_85aa_d547_18e5, 9, 32, 166),
            ("sawtooth", 100, 30_000, 0xcde9_0823_b8de_cd2a, 50, 259, 53),
            (
                "sawtooth",
                1000,
                60_000,
                0x0d99_b714_dbd5_cc78,
                303,
                2963,
                10,
            ),
        ];
        for (kind, compression, count, sum, merged, nodes, compressions) in expected {
            let digest = filled_with(kind, compression, count);
            let scenario = format!("{kind}, compression {compression}");
            assert_eq!(digest.merged_nodes, merged, "{scenario}");
            assert_eq!(digest.node_count(), nodes, "{scenario}");
            assert_eq!(digest.total_compressions(), compressions, "{scenario}");
            assert_eq!(checksum(&digest), sum, "{scenario}");
        }
    }

    #[test]
    fn samples_join_the_tail_in_arrival_order() {
        let mut digest = TDigest::new(100).unwrap();
        for value in [3.0, -1.5, 3.0, 0.0] {
            digest.add(value).unwrap();
        }
        assert_eq!(digest.means, [3.0, -1.5, 3.0, 0.0]);
        assert_eq!(digest.weights, [1, 1, 1, 1]);
        assert_eq!((digest.min, digest.max), (-1.5, 3.0));
        assert_eq!((digest.merged_nodes, digest.total_compressions()), (0, 0));
        assert_eq!((digest.merged_weight, digest.unmerged_weight), (0, 4));
        assert_eq!((digest.node_count(), digest.observations()), (4, 4));
    }

    #[test]
    fn the_sample_that_finds_one_free_node_compresses_first() {
        // Compression 1 has room for 16 nodes.
        let mut digest = TDigest::new(1).unwrap();
        for value in 1..=15 {
            digest.add(f64::from(value)).unwrap();
        }
        assert_eq!((digest.node_count(), digest.total_compressions()), (15, 0));

        // The 16th sample merges the 15 before it and then joins the tail.
        // The samples at both ends stay on their own; the middle is one
        // centroid.
        digest.add(16.0).unwrap();
        assert_eq!(digest.means, [1.0, 8.0, 15.0, 16.0]);
        assert_eq!(digest.weights, [1, 13, 1, 1]);
        assert_eq!((digest.merged_nodes, digest.total_compressions()), (3, 1));
        assert_eq!((digest.merged_weight, digest.unmerged_weight), (15, 1));
        assert_eq!((digest.min, digest.max), (1.0, 16.0));

        // The next compression takes the old centroids and the tail together.
        for value in 17..=30 {
            digest.add(f64::from(value)).unwrap();
        }
        assert_eq!(digest.means, [1.0, 11.0, 23.5, 27.0, 28.0, 29.0, 30.0]);
        assert_eq!(digest.weights, [1, 19, 6, 1, 1, 1, 1]);
        assert_eq!((digest.merged_nodes, digest.total_compressions()), (4, 2));
        assert_eq!((digest.merged_weight, digest.unmerged_weight), (27, 3));
        assert_eq!(digest.observations(), 30);
    }

    #[test]
    fn a_compression_keeps_every_sample_and_orders_the_centroids() {
        let mut digest = filled_with("uniform", 100, 10_000);
        assert!(digest.total_compressions() > 10);
        digest.compress();
        assert_eq!(digest.merged_nodes as usize, digest.node_count());
        assert_eq!(digest.weights.iter().sum::<i64>(), 10_000);
        assert_eq!((digest.merged_weight, digest.unmerged_weight), (10_000, 0));
        assert_eq!(digest.observations(), 10_000);
        assert!(digest.means.windows(2).all(|pair| pair[0] <= pair[1]));
        // The extremes are kept exactly, and the outermost centroids are them.
        assert!((-500.0..-499.0).contains(&digest.min), "{}", digest.min);
        assert!((499.0..500.0).contains(&digest.max), "{}", digest.max);
        assert_eq!(digest.means.first(), Some(&digest.min));
        assert_eq!(digest.means.last(), Some(&digest.max));
        assert_eq!((digest.weights[0], *digest.weights.last().unwrap()), (1, 1));

        // Without a tail there is nothing to compress.
        let compressed = digest.clone();
        digest.compress();
        assert_eq!(digest, compressed);
    }

    #[test]
    fn equal_means_end_up_where_the_c_sorter_leaves_them() {
        let sorted = |means: &[f64]| {
            let mut means = means.to_vec();
            let mut weights: Vec<i64> = (1..=means.len() as i64).collect();
            NodeSorter {
                means: &mut means,
                weights: &mut weights,
            }
            .sort();
            (means, weights)
        };

        // Up to 17 nodes are sorted by insertion, which keeps equal means in
        // their order.
        let small: Vec<f64> = (0..12).map(|at| [2.0, 1.0][at % 2]).collect();
        let (means, weights) = sorted(&small);
        assert_eq!(means, [[1.0; 6], [2.0; 6]].concat());
        assert_eq!(weights, [2, 4, 6, 8, 10, 12, 1, 3, 5, 7, 9, 11]);

        // Beyond that the partitioning moves them around. Any order of the
        // weights within one mean would be sorted; only this one is the
        // digest that Redis builds.
        let larger: Vec<f64> = (0..24).map(|at| [7.0, 3.0, 5.0][at % 3]).collect();
        let (means, weights) = sorted(&larger);
        assert_eq!(means, [[3.0; 8], [5.0; 8], [7.0; 8]].concat());
        assert_eq!(
            weights,
            [
                2, 23, 5, 8, 20, 11, 14, 17, 9, 3, 6, 24, 18, 21, 15, 12, 16, 19, 13, 10, 22, 7, 1,
                4
            ]
        );
    }

    #[test]
    fn every_sorting_path_orders_the_nodes_and_keeps_pairs_together() {
        let mut rng = Rng(7);
        for nodes in [0, 1, 2, 16, 17, 18, 100, 1000] {
            // The weight of a node records its mean, so a pair that was torn
            // apart shows.
            let means: Vec<f64> = (0..nodes).map(|_| (rng.next() % 64) as f64).collect();
            let weights: Vec<i64> = means.iter().map(|mean| *mean as i64 + 1).collect();
            let mut expected = means.clone();
            expected.sort_by(f64::total_cmp);

            let paths: [fn(&mut NodeSorter); 3] = [
                |sorter| sorter.sort(),
                // Without any depth left, the range goes straight to heapsort.
                |sorter| sorter.introsort(0, sorter.means.len() as isize - 1, 0),
                |sorter| sorter.heap_sort(0, sorter.means.len() as isize - 1),
            ];
            for (path, sort) in paths.into_iter().enumerate() {
                let (mut means, mut weights) = (means.clone(), weights.clone());
                sort(&mut NodeSorter {
                    means: &mut means,
                    weights: &mut weights,
                });
                assert_eq!(means, expected, "{nodes} nodes, path {path}");
                assert!(
                    means
                        .iter()
                        .zip(&weights)
                        .all(|(mean, weight)| *mean as i64 + 1 == *weight),
                    "{nodes} nodes, path {path}"
                );
            }
        }
    }

    #[test]
    fn a_refused_sample_is_not_added() {
        let mut digest = filled();
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(digest.add(value), Err(TDigestError::NotFinite));
        }
        assert_eq!(digest, filled());

        // The digest counts up to `i64::MAX` samples and not one more.
        digest.merged_weight = i64::MAX - 2;
        assert_eq!(digest.add(1.0), Ok(()));
        assert_eq!(digest.observations(), i64::MAX);
        let full = digest.clone();
        assert_eq!(digest.add(1.0), Err(TDigestError::Overflow));
        assert_eq!(digest, full);

        let mut tail_only = filled();
        tail_only.unmerged_weight = i64::MAX;
        assert_eq!(tail_only.add(1.0), Err(TDigestError::Overflow));
        assert_eq!(tail_only.unmerged_weight, i64::MAX);
        assert_eq!(tail_only.node_count(), 3);
    }

    #[test]
    fn a_refused_sample_may_still_have_compressed_the_digest() {
        // 15 of 16 nodes in use, so the next sample compresses first, and a
        // digest that already counts `i64::MAX` samples.
        let mut digest = TDigest::new(1).unwrap();
        for value in 1..=15 {
            digest.add(f64::from(value)).unwrap();
        }
        digest.weights[7] = i64::MAX - 14;
        digest.unmerged_weight = i64::MAX;
        let before = digest.clone();

        assert_eq!(digest.add(16.0), Err(TDigestError::Overflow));
        // No sample was added, but the digest is not what it was.
        assert_eq!(digest.observations(), before.observations());
        assert_eq!((digest.min, digest.max), (1.0, 15.0));
        assert_eq!(digest.total_compressions(), 1);
        assert_eq!(digest.merged_nodes as usize, digest.node_count());
        assert!(digest.node_count() < 15);
        assert_ne!(digest, before);

        // Nothing is left to compress, so refusing again changes nothing.
        let compressed = digest.clone();
        assert_eq!(digest.add(16.0), Err(TDigestError::Overflow));
        assert_eq!(digest, compressed);
    }

    #[test]
    fn node_arrays_double_up_to_the_capacity_and_no_further() {
        let mut digest = TDigest::new(100).unwrap();
        let mut allocated = Vec::new();
        for value in 0..5_000 {
            digest.add(f64::from(value)).unwrap();
            let nodes = digest.means.capacity();
            assert_eq!(digest.weights.capacity(), nodes);
            if allocated.last() != Some(&nodes) {
                allocated.push(nodes);
            }
        }
        // 16 bytes a node: never more than the 9,760 bytes t-digest-c takes
        // for this compression from the start.
        assert_eq!(allocated, [16, 32, 64, 128, 256, 512, 610]);
        assert_eq!(digest.estimated_heap_usage(), 9_760);

        // The smallest digest gets all its nodes at once.
        let mut smallest = TDigest::new(1).unwrap();
        for value in 0..100 {
            smallest.add(f64::from(value)).unwrap();
            assert_eq!(smallest.means.capacity(), 16);
        }
    }

    #[test]
    fn the_same_samples_build_the_same_digest_whatever_was_allocated() {
        for kind in ["uniform", "ties", "extreme"] {
            let whole = filled_with(kind, 100, 5_000);

            // A replica that copied the digest half way, as a write during a
            // snapshot does, and one that restored it from a snapshot.
            let seed = 0x9E37_79B9_7F4A_7C15 ^ (100 * 0x100_0000_01B3);
            let mut rng = Rng(seed ^ kind.len() as u64);
            let mut copied = TDigest::new(100).unwrap();
            let mut restored = TDigest::new(100).unwrap();
            for at in 0..5_000 {
                if at == 2_345 {
                    copied = copied.clone();
                    assert_eq!(copied.means.capacity(), copied.node_count());
                    restored = decoded(&encoded(&restored)).unwrap();
                }
                let value = sample(kind, &mut rng, at, 5_000);
                copied.add(value).unwrap();
                restored.add(value).unwrap();
            }
            for replica in [&copied, &restored] {
                assert_eq!(checksum(replica), checksum(&whole), "{kind}");
                assert_eq!(encoded(replica), encoded(&whole), "{kind}");
            }
        }
    }
}
