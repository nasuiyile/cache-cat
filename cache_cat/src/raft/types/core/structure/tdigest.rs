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
//! snapshot replay, and the digest Redis builds from them. A compression
//! therefore orders its nodes exactly as the `t-digest-c` sorter does, since
//! nodes of equal mean merge differently depending on the order a sorter
//! leaves them in, and takes its one logarithm from the `libm` crate rather
//! than from the platform. Everything else is IEEE arithmetic in the order of
//! the C source.
//!
//! A query needs every sample merged. `t-digest-c` compresses the digest it
//! reads for that, which would change replicated state outside the log. Here
//! a query leaves the digest as it is and reads the centroids a compression
//! would produce from a copy, kept beside the digest until the next write.

use serde::{Deserialize, Serialize};
use std::f64::consts::PI;
use std::fmt;
use std::sync::OnceLock;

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
    /// A sample that is NaN or infinite, or a centroid whose mean has become
    /// so. Such a mean has no place in the order of the nodes.
    NotFinite,
    /// The digest cannot count another sample, or a compression left no free
    /// node.
    Overflow,
}

/// The arrays of a digest that takes its first sample start with room for
/// this many nodes: the capacity of the smallest digest.
const FIRST_NODE_ALLOCATION: usize = (CAPACITY_PER_COMPRESSION + CAPACITY_BASE) as usize;

/// What RedisBloom counts for a digest apart from its nodes: the
/// `td_histogram_t` of `t-digest-c` on a 64-bit platform.
const REDIS_DIGEST_BYTES: u64 = 80;
/// And for every node of the capacity: a mean and a weight of eight bytes
/// each.
const REDIS_NODE_BYTES: u64 = 16;

/// The numbers TDIGEST.INFO reports, in its order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TDigestInfo {
    pub compression: u32,
    /// Nodes the digest can hold.
    pub capacity: u32,
    /// Centroids the last compression left, and nodes added since.
    pub merged_nodes: u32,
    pub unmerged_nodes: u32,
    /// Samples the merged centroids stand for, and samples in the tail.
    pub merged_weight: i64,
    pub unmerged_weight: i64,
    /// Both weights together.
    pub observations: i64,
    /// Compressions since the digest was created or reset.
    pub total_compressions: u64,
    /// Bytes the digest occupies in RedisBloom (`TDigestMemUsage`), where
    /// both node arrays are allocated in full from the start.
    pub memory_usage: u64,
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
    /// The centroids queries read while there is an unmerged tail. Not part of
    /// the state: every method that changes the digest clears it.
    #[serde(skip)]
    view: ViewCache,
}

/// What a compression would make of a digest with an unmerged tail: the
/// centroids and the weight they stand for.
///
/// `t-digest-c` gets these by compressing the digest whenever it is queried.
/// Here the first query after a write builds them from a copy of the nodes,
/// at the cost of that same compression, and later queries reuse them until
/// the next write. The digest itself is left alone, so what a replica holds
/// never depends on the queries it happened to serve.
struct MergedView {
    means: Vec<f64>,
    weights: Vec<i64>,
    weight: i64,
}

/// The view of a digest, built on first use. It is local to a node: a copy of
/// the digest starts without one, two digests are equal whatever they have
/// cached, and a snapshot does not contain it.
#[derive(Default)]
struct ViewCache(OnceLock<Box<MergedView>>);

impl ViewCache {
    fn clear(&mut self) {
        self.0.take();
    }

    fn heap_usage(&self) -> usize {
        self.0.get().map_or(0, |view| {
            let nodes = view
                .means
                .capacity()
                .saturating_add(view.weights.capacity());
            nodes
                .saturating_mul(size_of::<f64>())
                .saturating_add(size_of::<MergedView>())
        })
    }
}

impl Clone for ViewCache {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl PartialEq for ViewCache {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl fmt::Debug for ViewCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.0.get().is_some() {
            "built"
        } else {
            "none"
        })
    }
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
            view: ViewCache::default(),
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

    /// The smallest sample (`td_min` as TDIGEST.MIN reads it), or NaN while
    /// the digest holds no samples.
    ///
    /// It is kept as values arrive, so reading it needs no merged centroids
    /// and builds none. It is exact for a digest built by `merge` too: a
    /// compression never merges the first centroid into the one after it, so
    /// the smallest sample of a digest is among the centroids another digest
    /// takes in from it.
    pub fn min(&self) -> f64 {
        self.extreme(self.min)
    }

    /// The largest sample (`td_max` as TDIGEST.MAX reads it), or NaN while the
    /// digest holds no samples.
    ///
    /// Like the smallest it is kept as values arrive and read as it is. It
    /// comes through a `merge` exactly as well: a compression leaves the last
    /// node a centroid of its own. That rests on the weights adding up
    /// exactly, which a double does up to 2^53 samples.
    pub fn max(&self) -> f64 {
        self.extreme(self.max)
    }

    /// An extreme as commands report it. Without samples the field holds what
    /// `td_reset` leaves there, which is not a sample.
    fn extreme(&self, stored: f64) -> f64 {
        if self.observations() > 0 {
            stored
        } else {
            f64::NAN
        }
    }

    /// The numbers TDIGEST.INFO reports. Each follows from replicated state
    /// alone, so replicas agree on all of them.
    ///
    /// They describe the digest as the log made it. RedisBloom reads its
    /// digest for them as it is too, but there the queries before have
    /// compressed it: after one, Redis reports no unmerged nodes and one
    /// more compression, where this still reports the tail.
    ///
    /// The memory is the number RedisBloom reports for a digest of this
    /// compression. What this node has allocated is local, and less while
    /// the arrays are still growing; `estimated_heap_usage` has that.
    pub fn info(&self) -> TDigestInfo {
        let capacity = self.capacity();
        TDigestInfo {
            compression: self.compression,
            capacity,
            merged_nodes: self.merged_nodes,
            // At most `capacity()`, which fits.
            unmerged_nodes: (self.means.len() - self.merged_nodes as usize) as u32,
            merged_weight: self.merged_weight,
            unmerged_weight: self.unmerged_weight,
            observations: self.observations(),
            total_compressions: self.total_compressions,
            memory_usage: REDIS_DIGEST_BYTES + REDIS_NODE_BYTES * u64::from(capacity),
        }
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

    /// Adds everything `from` stands for (`td_merge`): each of its centroids
    /// becomes a node of this digest, with its weight, in ascending order of
    /// mean. This digest is compressed first if it has a tail.
    ///
    /// `t-digest-c` compresses `from` as well. Here `from` is left as it is
    /// and read the way a query reads it, through the centroids a compression
    /// would leave. Those are kept beside `from`, so merging a digest again
    /// before it is next written to costs only the pass over them.
    ///
    /// An error stops at the centroid that was refused, and the ones before
    /// it stay added.
    pub fn merge(&mut self, from: &TDigest) -> Result<(), TDigestError> {
        self.compress();
        let centroids = from.centroids();
        for (mean, weight) in centroids.means.iter().zip(centroids.weights) {
            self.add_node(*mean, *weight)?;
        }
        Ok(())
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

        self.view.clear();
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
        if !self.has_tail() {
            return;
        }
        self.view.clear();
        self.merged_weight = compress_nodes(
            &mut self.means,
            &mut self.weights,
            self.compression,
            self.merged_weight,
            self.unmerged_weight,
        );
        // At most `capacity()`, which fits.
        self.merged_nodes = self.means.len() as u32;
        self.unmerged_weight = 0;
        self.total_compressions = self.total_compressions.wrapping_add(1);
    }

    fn has_tail(&self) -> bool {
        self.means.len() != self.merged_nodes as usize
    }

    /// For each fraction of the samples, an estimate of the value they stay
    /// at or below, in the order asked (`td_quantiles` as TDIGEST.QUANTILE
    /// calls it). An empty digest answers NaN.
    ///
    /// The digest is not changed. With an unmerged tail the first call builds
    /// the centroids a compression would leave, which costs what that
    /// compression costs, and calls until the next write reuse them.
    ///
    /// Each run of fractions that does not descend is answered by one pass
    /// over the centroids, so fractions in ascending order cost one pass in
    /// all, and fractions in descending order one pass each.
    pub fn quantiles(&self, quantiles: &[f64]) -> Vec<f64> {
        let centroids = self.centroids();
        let mut values = Vec::with_capacity(quantiles.len());
        let mut rest = quantiles;
        while !rest.is_empty() {
            let ascending = rest.windows(2).take_while(|pair| pair[0] <= pair[1]);
            let (run, later) = rest.split_at(1 + ascending.count());
            centroids.quantiles(run, &mut values);
            rest = later;
        }
        values
    }

    /// For each value, an estimate of the share of the samples below it, with
    /// half of the samples equal to it, in the order asked (`td_cdf` as
    /// TDIGEST.CDF calls it, once for every value). An empty digest answers
    /// NaN.
    ///
    /// Like `quantiles` it leaves the digest as it is and reads the centroids
    /// a compression would leave, which the first query after a write builds
    /// and the ones until the next write reuse. Every value then costs one
    /// pass over the centroids up to where it lies.
    pub fn cdf(&self, values: &[f64]) -> Vec<f64> {
        let centroids = self.centroids();
        values.iter().map(|value| centroids.cdf(*value)).collect()
    }

    /// The centroids a query reads: the nodes themselves when all of them are
    /// merged, the view otherwise.
    fn centroids(&self) -> Centroids<'_> {
        let (means, weights, weight) = if self.has_tail() {
            let view = self.view.0.get_or_init(|| Box::new(self.merged_view()));
            (&view.means, &view.weights, view.weight)
        } else {
            (&self.means, &self.weights, self.merged_weight)
        };
        Centroids {
            means,
            weights,
            weight,
            min: self.min,
            max: self.max,
        }
    }

    /// Compresses a copy of the nodes by the steps `compress` takes, so the
    /// view is what the digest itself would become.
    fn merged_view(&self) -> MergedView {
        let mut means = self.means.clone();
        let mut weights = self.weights.clone();
        let weight = compress_nodes(
            &mut means,
            &mut weights,
            self.compression,
            self.merged_weight,
            self.unmerged_weight,
        );
        // The copy had room for the tail; the centroids need a fraction of it.
        means.shrink_to_fit();
        weights.shrink_to_fit();
        MergedView {
            means,
            weights,
            weight,
        }
    }

    /// Heap owned by the digest in this process: both node arrays at their
    /// allocated capacity, and the view if queries have built one.
    pub fn estimated_heap_usage(&self) -> usize {
        let means = self.means.capacity().saturating_mul(size_of::<f64>());
        let weights = self.weights.capacity().saturating_mul(size_of::<i64>());
        means
            .saturating_add(weights)
            .saturating_add(self.view.heap_usage())
    }
}

/// `td_compress` on the nodes alone: sorts them by mean, merges neighbours as
/// far as the compression allows, and returns the weight the centroids stand
/// for.
fn compress_nodes(
    means: &mut Vec<f64>,
    weights: &mut Vec<i64>,
    compression: u32,
    merged_weight: i64,
    unmerged_weight: i64,
) -> i64 {
    sort_nodes(means, weights);
    let total_weight = merged_weight as f64 + unmerged_weight as f64;
    // A single sample has nothing to merge with.
    if total_weight > 1.0 {
        let centroids = merge_sorted(means, weights, f64::from(compression), total_weight);
        means.truncate(centroids);
        weights.truncate(centroids);
    }
    // The weight goes through a double as in the C source. Above 2^53 samples
    // it is rounded, and from then on it need not equal the sum of the node
    // weights. The cast saturates where C leaves the conversion undefined.
    total_weight as i64
}

/// The merged centroids of a digest as a query reads them, with its extremes.
struct Centroids<'a> {
    means: &'a [f64],
    weights: &'a [i64],
    /// Samples the centroids stand for (`merged_weight` once nothing is left
    /// in the tail).
    weight: i64,
    min: f64,
    max: f64,
}

impl Centroids<'_> {
    /// `td_quantiles` for fractions that do not descend. The pass over the
    /// centroids resumes where the fraction before left off.
    fn quantiles(&self, quantiles: &[f64], values: &mut Vec<f64>) {
        match self.means {
            [] => values.extend(quantiles.iter().map(|_| f64::NAN)),
            // With one centroid, every fraction of the samples lies at it.
            [only] => values.extend(quantiles.iter().map(|quantile| {
                if *quantile < 0.0 || *quantile > 1.0 {
                    f64::NAN
                } else {
                    *only
                }
            })),
            _ => {
                let left_weight = self.weights[0] as f64;
                let mut weight_so_far = left_weight / 2.0;
                let mut node = 0;
                for quantile in quantiles {
                    // The position among the samples if they were sorted.
                    let index = quantile * self.weight as f64;
                    values.push(self.value_at(index, left_weight, &mut weight_so_far, &mut node));
                }
            }
        }
    }

    /// `td_internal_iterate_centroids_to_index`: the value at a position
    /// among the sorted samples, for at least two centroids. `weight_so_far`
    /// is the weight up to the middle of centroid `node`; both move forward
    /// to the pair of centroids the position lies between.
    ///
    /// A centroid of weight 1 is a sample at exactly its mean, so there is no
    /// interpolating within half a sample of it. The smallest and the largest
    /// sample are known exactly as well, which the outermost centroids use.
    fn value_at(
        &self,
        index: f64,
        left_weight: f64,
        weight_so_far: &mut f64,
        node: &mut usize,
    ) -> f64 {
        let last = self.means.len() - 1;
        let weight = self.weight as f64;
        if left_weight > 1.0 && index < left_weight / 2.0 {
            return self.min
                + (index - 1.0) / (left_weight / 2.0 - 1.0) * (self.means[0] - self.min);
        }
        if index > self.weight.wrapping_sub(1) as f64 {
            return self.max;
        }
        let right_weight = self.weights[last] as f64;
        let right_mean = self.means[last];
        if right_weight > 1.0 && weight - index <= right_weight / 2.0 {
            return self.max
                - (weight - index - 1.0) / (right_weight / 2.0 - 1.0) * (self.max - right_mean);
        }

        while *node < last {
            let node_weight = self.weights[*node] as f64;
            let next_weight = self.weights[*node + 1] as f64;
            let node_mean = self.means[*node];
            let next_mean = self.means[*node + 1];
            // The weight between the middles of the two centroids.
            let between = (node_weight + next_weight) / 2.0;
            if *weight_so_far + between > index {
                let mut left_unit = 0.0;
                if node_weight == 1.0 {
                    if index - *weight_so_far < 0.5 {
                        return node_mean;
                    }
                    left_unit = 0.5;
                }
                let mut right_unit = 0.0;
                if next_weight == 1.0 {
                    if *weight_so_far + between - index <= 0.5 {
                        return next_mean;
                    }
                    right_unit = 0.5;
                }
                let to_node = index - *weight_so_far - left_unit;
                let to_next = *weight_so_far + between - index - right_unit;
                return weighted_average(node_mean, to_next, next_mean, to_node);
            }
            *weight_so_far += between;
            *node += 1;
        }

        // Past the middle of the last centroid: towards the largest sample.
        let beyond = index - weight - right_weight / 2.0;
        weighted_average(right_mean, beyond, self.max, right_weight / 2.0 - beyond)
    }

    /// `td_cdf`: the share of the samples below a value, with half of the
    /// samples equal to it.
    ///
    /// The samples of a centroid are taken to lie half below its mean and
    /// half above, spread evenly as far as the middle of the next centroid.
    /// A centroid of weight 1 is a sample at exactly its mean, so nothing of
    /// it is spread. The smallest and the largest sample are known exactly as
    /// well, which the outermost centroids use.
    fn cdf(&self, value: f64) -> f64 {
        let (Some(&left_mean), Some(&right_mean)) = (self.means.first(), self.means.last()) else {
            return f64::NAN;
        };
        if value < self.min {
            return 0.0;
        }
        if value > self.max {
            return 1.0;
        }
        let last = self.means.len() - 1;
        if last == 0 {
            // One centroid is one sample, which both extremes are: half of
            // it counts. The other arm is what the C source has for extremes
            // that lie apart; no value between them takes it.
            let width = self.max - self.min;
            return if value - self.min <= width {
                0.5
            } else {
                (value - self.min) / width
            };
        }
        let weight = self.weight as f64;

        // Below the mean of the first centroid. One of its samples is the
        // smallest; the rest of its lower half lies between there and the
        // mean.
        if value < left_mean {
            let width = left_mean - self.min;
            if width > 0.0 {
                if value == self.min {
                    return 0.5 / weight;
                }
                let left_weight = self.weights[0] as f64;
                return (1.0 + (value - self.min) / width * (left_weight / 2.0 - 1.0)) / weight;
            }
            return 0.0;
        }
        // Above the mean of the last centroid, the same from the other end.
        if value > right_mean {
            let width = self.max - right_mean;
            if width > 0.0 {
                if value == self.max {
                    return 1.0 - 0.5 / weight;
                }
                let right_weight = self.weights[last] as f64;
                let above =
                    (1.0 + (self.max - value) / width * (right_weight / 2.0 - 1.0)) / weight;
                return 1.0 - above;
            }
            return 1.0;
        }

        // From here the value is at the mean of one or more centroids or
        // between the means of two neighbours. `weight_so_far` is the weight
        // of the centroids before `at`.
        let mut weight_so_far = 0.0;
        for at in 0..last {
            let mean = self.means[at];
            if mean == value {
                // Centroids at the value count as one, half of it below.
                let mut at_value = 0.0;
                for (node_mean, node_weight) in self.means[at..].iter().zip(&self.weights[at..]) {
                    if *node_mean != value {
                        break;
                    }
                    at_value += *node_weight as f64;
                }
                return (weight_so_far + at_value / 2.0) / weight;
            }
            let next_mean = self.means[at + 1];
            if mean <= value && value < next_mean {
                let node_weight = self.weights[at] as f64;
                let next_weight = self.weights[at + 1] as f64;
                // The weight between the middles of the two centroids.
                let between = (node_weight + next_weight) / 2.0;
                if next_mean - mean > 0.0 {
                    // The half of a single sample is not between the means:
                    // on the left it lies below the value, on the right not.
                    let mut left_unit = 0.0;
                    let mut right_unit = 0.0;
                    if node_weight == 1.0 {
                        if next_weight == 1.0 {
                            return (weight_so_far + 1.0) / weight;
                        }
                        left_unit = 0.5;
                    } else if next_weight == 1.0 {
                        right_unit = 0.5;
                    }
                    let spread = between - left_unit - right_unit;
                    let below = weight_so_far + node_weight / 2.0 + left_unit;
                    return (below + spread * (value - mean) / (next_mean - mean)) / weight;
                }
                // The C source's caution against two means too close to
                // interpolate between.
                return (weight_so_far + between) / weight;
            }
            weight_so_far += self.weights[at] as f64;
        }
        // The value is the mean of the last centroid alone, which is the
        // largest sample.
        1.0 - 0.5 / weight
    }
}

/// `weighted_average` of `t-digest-c`: the mean of two values by their
/// weights, kept between the two. The comparisons are written as the C macros
/// have them, which decides what a NaN turns into.
fn weighted_average(x1: f64, w1: f64, x2: f64, w2: f64) -> f64 {
    let (x1, w1, x2, w2) = if x1 <= x2 {
        (x1, w1, x2, w2)
    } else {
        (x2, w2, x1, w1)
    };
    let mean = (x1 * w1 + x2 * w2) / (w1 + w2);
    let capped = if mean < x2 { mean } else { x2 };
    if x1 > capped { x1 } else { capped }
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

/// Orders the nodes by mean exactly as `td_qsort` does.
///
/// Where `td_qsort` leaves nodes of equal mean depends on the steps it takes,
/// and that order matters to the merge that follows whenever such nodes
/// differ. When they do not, every correct sort gives the same arrays. So the
/// nodes are first sorted the fast way; if no two nodes of equal mean differ
/// in any bit, that is the answer. Otherwise the arrays, untouched until
/// then, go through the port of `td_qsort` below. Both ways end in the same
/// arrays, so which one ran is a matter of speed alone.
///
/// Samples with many distinct values take the fast way. Its sort avoids the
/// unpredictable branches of the C sorter, which dominate a compression.
fn sort_nodes(means: &mut [f64], weights: &mut [i64]) {
    let fast = FAST_SORT_NODES.contains(&means.len()) && sort_if_unambiguous(means, weights);
    if !fast {
        NodeSorter { means, weights }.sort();
    }
}

/// Node counts the fast sort is tried for. Below, `td_qsort` is an insertion
/// sort or close to one, and copying the nodes costs more than it saves.
/// Above, the copy of the nodes that the fast sort works on would itself be
/// large; the C sorter works in place.
const FAST_SORT_NODES: std::ops::RangeInclusive<usize> = 24..=1 << 16;

/// Sorts the nodes if the result cannot depend on the sorting algorithm, and
/// says whether it did. Otherwise the arrays are left as they were.
///
/// The result is independent of the algorithm when all nodes of equal mean
/// are the same in every bit, weight included: then sorted arrays can differ
/// only by exchanging identical nodes. Zero and negative zero are equal means
/// with different bits. A NaN mean has no order at all, so it rules the fast
/// way out as well.
fn sort_if_unambiguous(means: &mut [f64], weights: &mut [i64]) -> bool {
    let mut nodes: Vec<(f64, i64)> = means.iter().copied().zip(weights.iter().copied()).collect();
    nodes.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    let unambiguous = nodes.windows(2).all(|pair| {
        let ((mean, weight), (next_mean, next_weight)) = (pair[0], pair[1]);
        mean < next_mean
            || (mean.to_bits() == next_mean.to_bits() && weight == next_weight && !mean.is_nan())
    });
    if unambiguous {
        for (at, (mean, weight)) in nodes.into_iter().enumerate() {
            means[at] = mean;
            weights[at] = weight;
        }
    }
    unambiguous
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
            view: ViewCache::default(),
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
            view: ViewCache::default(),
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

    /// Fractions out of order, with repeats, both ends and values next to
    /// them: several ascending runs for one query.
    const ASKED: [f64; 21] = [
        0.5,
        0.0,
        0.001,
        0.01,
        0.1,
        0.25,
        0.5,
        0.5,
        0.75,
        0.9,
        0.99,
        0.999,
        1.0,
        0.3,
        0.2,
        0.2,
        0.95,
        1.0,
        0.0,
        1e-9,
        0.999999999,
    ];

    /// The bits of query results, with every NaN counted as the same value.
    fn bits(values: &[f64]) -> Vec<u64> {
        let canonical = |value: &f64| {
            if value.is_nan() {
                0x7FF8_0000_0000_0000
            } else {
                value.to_bits()
            }
        };
        values.iter().map(canonical).collect()
    }

    fn checksum_of(values: &[f64]) -> u64 {
        let mut hash: u64 = 0xCBF2_9CE4_8422_2325;
        for byte in bits(values).iter().flat_map(|word| word.to_le_bytes()) {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x100_0000_01B3);
        }
        hash
    }

    /// What `t-digest-c` answers for `ASKED` on the digests of
    /// `digests_match_a_reference_model_of_t_digest_c`, from the same
    /// transliteration: `td_quantiles`, called once per ascending run as
    /// TDIGEST.QUANTILE does. That model compresses the digest it reads; the
    /// digests here keep their tail and must answer the same.
    #[test]
    fn quantiles_match_a_reference_model_of_t_digest_c() {
        let expected: [(&str, u32, usize, u64); 32] = [
            ("uniform", 1, 3_000, 0x3e73_1975_fbc2_f80b),
            ("uniform", 5, 5_000, 0x184d_882d_152f_7b0f),
            ("uniform", 100, 30_000, 0x32cb_46c9_72be_c4d1),
            ("uniform", 1000, 60_000, 0xc986_977a_c05b_996d),
            ("ties", 1, 3_000, 0x606d_b88f_8be9_8955),
            ("ties", 5, 5_000, 0x8a8e_585d_cc32_8cc2),
            ("ties", 100, 30_000, 0xa20c_0fbe_d660_0838),
            ("ties", 1000, 60_000, 0x6b70_2241_3e46_2c3c),
            ("mixed", 1, 3_000, 0xdf6d_6f0d_eed3_1026),
            ("mixed", 5, 5_000, 0x3ad6_031e_7dbd_3712),
            ("mixed", 100, 30_000, 0x8edc_be4a_5868_5e0f),
            ("mixed", 1000, 60_000, 0xc2d9_99d5_1ed5_c9d2),
            ("extreme", 1, 3_000, 0xb645_4650_4e92_1911),
            ("extreme", 5, 5_000, 0xf3ef_3706_0913_2269),
            ("extreme", 100, 30_000, 0xc19e_3918_4e11_6017),
            ("extreme", 1000, 60_000, 0x06a4_5648_f7ae_8f0b),
            ("ascending", 1, 3_000, 0xbc19_07e2_6c9e_f41f),
            ("ascending", 5, 5_000, 0xa4f3_5264_bda9_c408),
            ("ascending", 100, 30_000, 0x3b93_caed_ad4c_441b),
            ("ascending", 1000, 60_000, 0x2914_4435_7099_361f),
            ("descending", 1, 3_000, 0x4ac7_dbd3_c377_a378),
            ("descending", 5, 5_000, 0x4a71_46e7_0824_8061),
            ("descending", 100, 30_000, 0x7cc3_46ea_0f0d_ef3d),
            ("descending", 1000, 60_000, 0x242f_226a_7446_324a),
            ("constant", 1, 3_000, 0x3d9c_918f_e16f_f1b8),
            ("constant", 5, 5_000, 0x3d9c_918f_e16f_f1b8),
            ("constant", 100, 30_000, 0x3d9c_918f_e16f_f1b8),
            ("constant", 1000, 60_000, 0x3d9c_918f_e16f_f1b8),
            ("sawtooth", 1, 3_000, 0x99ad_3642_e7ab_8199),
            ("sawtooth", 5, 5_000, 0x4834_9a9b_ab08_7dd6),
            ("sawtooth", 100, 30_000, 0x500f_37b0_06f1_d147),
            ("sawtooth", 1000, 60_000, 0x86ca_c4fb_5b4f_8cbc),
        ];
        for (kind, compression, count, sum) in expected {
            let digest = filled_with(kind, compression, count);
            let before = encoded(&digest);
            assert_eq!(
                checksum_of(&digest.quantiles(&ASKED)),
                sum,
                "{kind}, compression {compression}"
            );
            assert_eq!(
                encoded(&digest),
                before,
                "{kind}, compression {compression}"
            );
        }
    }

    fn digest_of(compression: u32, samples: &[f64]) -> TDigest {
        let mut digest = TDigest::new(compression).unwrap();
        for sample in samples {
            digest.add(*sample).unwrap();
        }
        digest
    }

    #[test]
    fn quantiles_of_the_example_in_the_redis_documentation() {
        // TDIGEST.CREATE t COMPRESSION 1000, TDIGEST.ADD t 1 2 2 3 3 3 4 4 4 4
        // 5 5 5 5 5, then TDIGEST.QUANTILE t 0 0.1 ... 1 as redis.io shows it.
        let samples = [
            1.0, 2.0, 2.0, 3.0, 3.0, 3.0, 4.0, 4.0, 4.0, 4.0, 5.0, 5.0, 5.0, 5.0, 5.0,
        ];
        let digest = digest_of(1000, &samples);
        assert_eq!(
            digest.quantiles(&[0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0]),
            [1.0, 2.0, 3.0, 3.0, 4.0, 4.0, 4.0, 5.0, 5.0, 5.0, 5.0]
        );
    }

    #[test]
    fn quantiles_of_the_digest_in_the_redisbloom_tests() {
        // `test_tdigest_quantile`: compression 500 and x * 0.01 for x in
        // 1..=9999. It expects the extremes exactly and 1, 50, 95 and 99 to
        // within 0.01; the exact values are those of the reference model.
        let samples: Vec<f64> = (1..10_000).map(|x| f64::from(x) * 0.01).collect();
        let digest = digest_of(500, &samples);
        assert_eq!(
            digest.quantiles(&[0.0, 1.0, 0.01, 0.5, 0.95, 0.99]),
            [
                0.01,
                99.99000000000001,
                1.0049000000000001,
                50.000000000000085,
                94.99549999999988,
                98.99509999999998
            ]
        );
        assert_eq!((digest.min, digest.max), (0.01, 99.99000000000001));
        // The fractions come back in the order asked, not sorted.
        assert_eq!(
            digest.quantiles(&[0.95, 0.99, 0.01, 0.5]),
            [
                94.99549999999988,
                98.99509999999998,
                1.0049000000000001,
                50.000000000000085
            ]
        );
    }

    #[test]
    fn quantiles_of_digests_with_few_samples() {
        // An empty digest has no value to give.
        let empty = TDigest::new(100).unwrap();
        assert!(
            empty
                .quantiles(&[0.0, 0.5, 1.0])
                .iter()
                .all(|value| value.is_nan())
        );
        assert_eq!(empty.quantiles(&[]), [0.0; 0]);
        assert!(empty.view.0.get().is_none());

        // One sample is every quantile (RedisBloom issue 870 replied NaN).
        let single = digest_of(100, &[123.0]);
        assert_eq!(single.quantiles(&[0.0, 0.5, 0.9, 1.0]), [123.0; 4]);

        // Single samples are not interpolated between: a fraction lands on
        // one of them.
        let two = digest_of(100, &[123.0, -7.0]);
        assert_eq!(
            two.quantiles(&[0.0, 0.25, 0.5, 0.75, 1.0]),
            [-7.0, -7.0, 123.0, 123.0, 123.0]
        );
        let four = digest_of(100, &[40.0, 10.0, 30.0, 20.0]);
        assert_eq!(
            four.quantiles(&[0.0, 0.1, 0.25, 0.3, 0.5, 0.6, 0.75, 0.9, 1.0]),
            [10.0, 10.0, 20.0, 20.0, 30.0, 30.0, 40.0, 40.0, 40.0]
        );
    }

    #[test]
    fn a_query_leaves_the_digest_as_it_is() {
        let mut queried = filled_with("mixed", 100, 4_000);
        let untouched = queried.clone();
        assert!(queried.has_tail());
        let (nodes, compressions) = (queried.node_count(), queried.total_compressions());

        let median = queried.quantiles(&[0.5]);
        assert_eq!(queried.quantiles(&[0.5]), median);
        // Still the same nodes, tail and counters, bit for bit.
        assert!(queried.has_tail());
        assert_eq!(queried.node_count(), nodes);
        assert_eq!(queried.total_compressions(), compressions);
        assert_eq!(encoded(&queried), encoded(&untouched));

        // The answer is the one `t-digest-c` gives, which compresses first.
        let mut compressed = untouched.clone();
        compressed.compress();
        assert!(!compressed.has_tail());
        assert_eq!(bits(&compressed.quantiles(&[0.5])), bits(&median));
        assert_ne!(encoded(&compressed), encoded(&untouched));

        // So a replica that served queries and one that did not go on to
        // build the same digest from the same samples.
        let mut silent = untouched;
        let mut rng = Rng(99);
        for round in 0..3_000 {
            let value = rng.unit() * 10.0;
            queried.add(value).unwrap();
            silent.add(value).unwrap();
            if round % 7 == 0 {
                queried.quantiles(&ASKED);
            }
        }
        assert!(queried.total_compressions() > compressions + 3);
        assert_eq!(encoded(&queried), encoded(&silent));
    }

    #[test]
    fn queries_between_two_writes_share_one_view() {
        let mut digest = filled_with("uniform", 100, 4_000);
        assert!(digest.has_tail());
        assert!(digest.view.0.get().is_none());
        let nodes = digest.estimated_heap_usage();

        // The first query builds the view; the following ones read it.
        let answers = digest.quantiles(&ASKED);
        let view = digest.view.0.get().unwrap();
        let built: *const MergedView = &**view;
        assert_eq!(digest.quantiles(&ASKED), answers);
        assert!(std::ptr::eq(&**digest.view.0.get().unwrap(), built));

        // It holds the merged centroids only, fewer than the nodes, in arrays
        // just large enough, and MEMORY USAGE counts them.
        let centroids = view.means.len();
        assert!(centroids < digest.node_count(), "{centroids}");
        assert_eq!(view.weights.len(), centroids);
        assert_eq!(view.means.capacity(), centroids);
        assert_eq!(view.weights.capacity(), centroids);
        assert_eq!(view.weights.iter().sum::<i64>(), 4_000);
        assert_eq!(view.weight, 4_000);
        assert_eq!(
            digest.estimated_heap_usage(),
            nodes + size_of::<MergedView>() + centroids * 16
        );

        // The view is local: it does not make digests differ, a copy starts
        // without one and a snapshot does not carry it.
        let copy = digest.clone();
        assert!(copy.view.0.get().is_none());
        assert_eq!(copy, digest);
        assert_eq!(encoded(&copy), encoded(&digest));
        assert_eq!(copy.estimated_heap_usage(), copy.node_count() * 16);
        assert_eq!(bits(&copy.quantiles(&ASKED)), bits(&answers));

        // A write drops it, and the next query answers for the new samples.
        digest.add(1e9).unwrap();
        assert!(digest.view.0.get().is_none());
        assert_eq!(digest.quantiles(&[1.0]), [1e9]);
        assert_ne!(bits(&digest.quantiles(&ASKED)), bits(&answers));

        // A refused sample changed nothing, so the view stays.
        assert_eq!(digest.add(f64::NAN), Err(TDigestError::NotFinite));
        assert!(digest.view.0.get().is_some());

        // Without a tail the nodes are the centroids and no view is built.
        digest.compress();
        assert!(digest.view.0.get().is_none());
        let merged = digest.quantiles(&ASKED);
        assert!(digest.view.0.get().is_none());
        assert_eq!(digest.estimated_heap_usage(), digest.means.capacity() * 16);
        assert_eq!(merged.len(), ASKED.len());
    }

    #[test]
    fn queries_and_writes_in_any_order_answer_like_a_digest_never_queried() {
        for (kind, compression) in [("ties", 1), ("mixed", 5), ("uniform", 100), ("extreme", 5)] {
            let seed = 0x9E37_79B9_7F4A_7C15 ^ (u64::from(compression) * 0x100_0000_01B3);
            let mut rng = Rng(seed ^ kind.len() as u64);
            let mut pattern = Rng(compression.into());
            let mut queried = TDigest::new(compression).unwrap();
            let mut samples = Vec::new();
            for at in 0..600 {
                let value = sample(kind, &mut rng, at, 600);
                samples.push(value);
                queried.add(value).unwrap();
                // Sometimes no query between two writes, sometimes several.
                for _ in 0..pattern.next() % 3 {
                    let fresh = digest_of(compression, &samples);
                    assert_eq!(
                        bits(&queried.quantiles(&ASKED)),
                        bits(&fresh.quantiles(&ASKED)),
                        "{kind} after {} samples",
                        samples.len()
                    );
                }
            }
            assert_eq!(
                encoded(&queried),
                encoded(&digest_of(compression, &samples)),
                "{kind}"
            );
        }
    }

    #[test]
    fn every_ascending_run_of_fractions_is_answered_on_its_own() {
        let digest = filled_with("sawtooth", 100, 5_000);
        let alone: Vec<f64> = ASKED
            .iter()
            .flat_map(|quantile| digest.quantiles(&[*quantile]))
            .collect();
        assert_eq!(bits(&digest.quantiles(&ASKED)), bits(&alone));

        let mut ascending = ASKED;
        ascending.sort_by(f64::total_cmp);
        let mut descending = ascending;
        descending.reverse();
        let up = digest.quantiles(&ascending);
        let mut down = digest.quantiles(&descending);
        down.reverse();
        assert_eq!(bits(&up), bits(&down));
        assert!(up.windows(2).all(|pair| pair[0] <= pair[1]));
        assert_eq!((up[0], up[up.len() - 1]), (digest.min, digest.max));
    }

    /// Sorts the nodes the fast way and by the port of the C sorter, checks
    /// that `sort_nodes` gives what the port gives, and says whether the fast
    /// way was taken.
    fn fast_sort_agrees(means: &[f64], weights: &[i64]) -> bool {
        let node_bits = |means: &[f64], weights: &[i64]| -> Vec<(u64, i64)> {
            let means = means.iter().map(|mean| mean.to_bits());
            means.zip(weights.iter().copied()).collect()
        };
        let (mut exact_means, mut exact_weights) = (means.to_vec(), weights.to_vec());
        NodeSorter {
            means: &mut exact_means,
            weights: &mut exact_weights,
        }
        .sort();
        let exact = node_bits(&exact_means, &exact_weights);

        let (mut fast_means, mut fast_weights) = (means.to_vec(), weights.to_vec());
        let taken = sort_if_unambiguous(&mut fast_means, &mut fast_weights);
        let fast = node_bits(&fast_means, &fast_weights);
        if taken {
            assert_eq!(fast, exact, "{means:?} {weights:?}");
        } else {
            // Refused: the arrays are as they were, for the port to sort.
            assert_eq!(fast, node_bits(means, weights));
        }

        let (mut sorted_means, mut sorted_weights) = (means.to_vec(), weights.to_vec());
        sort_nodes(&mut sorted_means, &mut sorted_weights);
        assert_eq!(node_bits(&sorted_means, &sorted_weights), exact);
        taken
    }

    #[test]
    fn the_fast_sort_is_taken_only_where_it_cannot_change_the_result() {
        let ones = [1_i64; 40];
        let descending: Vec<f64> = (0..40).rev().map(f64::from).collect();
        // Distinct means, and infinities among them: one possible order.
        assert!(fast_sort_agrees(&descending, &ones));
        let mut with_infinities = descending.clone();
        with_infinities[3] = f64::INFINITY;
        with_infinities[17] = f64::NEG_INFINITY;
        assert!(fast_sort_agrees(&with_infinities, &ones));

        // Equal means are fine as long as their nodes are the same.
        let pairs: Vec<f64> = (0..40).map(|at| f64::from(at % 5)).collect();
        assert!(fast_sort_agrees(&pairs, &ones));
        let weights_by_mean: Vec<i64> = (0..40).map(|at| at % 5 + 1).collect();
        assert!(fast_sort_agrees(&pairs, &weights_by_mean));

        // Equal means with different weights: the order the C sorter leaves
        // them in is the only right one.
        let mut one_heavier = ones;
        one_heavier[11] = 2;
        assert!(!fast_sort_agrees(&pairs, &one_heavier));
        // Zero and negative zero are equal means and different nodes.
        let mut zeros = descending.clone();
        zeros[5] = 0.0;
        zeros[6] = -0.0;
        zeros[39] = 100.0;
        assert!(!fast_sort_agrees(&zeros, &ones));
        zeros[6] = 0.0;
        assert!(fast_sort_agrees(&zeros, &ones));
        // A NaN has no place in any order, alone or repeated.
        let mut with_nan = descending.clone();
        with_nan[20] = f64::NAN;
        assert!(!fast_sort_agrees(&with_nan, &ones));
        assert!(!fast_sort_agrees(&[f64::NAN; 40], &ones));
        assert!(!fast_sort_agrees(&[-f64::NAN; 40], &ones));

        // Outside the range of node counts the fast sort is not tried, and
        // `sort_nodes` is the port alone.
        for nodes in [0, 1, 2, 23, 24, 25] {
            let means: Vec<f64> = (0..nodes).rev().map(f64::from).collect();
            let mut sorted = means.clone();
            let mut weights: Vec<i64> = (0..nodes).map(i64::from).collect();
            sort_nodes(&mut sorted, &mut weights);
            assert!(sorted.windows(2).all(|pair| pair[0] < pair[1]), "{nodes}");
            assert!(weights.windows(2).all(|pair| pair[0] > pair[1]), "{nodes}");
        }

        // Random nodes of every kind at once: few or many distinct means,
        // equal or different weights, zeros of both signs.
        let mut rng = Rng(2027);
        let (mut taken, mut refused) = (0, 0);
        for round in 0..2_000 {
            let nodes = 24 + (rng.next() % 300) as usize;
            let distinct = [3, 40, 1_000_000][round % 3];
            let heavy = [0, 1, 50][round / 3 % 3];
            let means: Vec<f64> = (0..nodes)
                .map(|_| {
                    let mean = (rng.next() % distinct) as f64 - 1.0;
                    if mean == 0.0 && rng.next() % 2 == 0 {
                        -0.0
                    } else {
                        mean
                    }
                })
                .collect();
            let weights: Vec<i64> = (0..nodes)
                .map(|_| if rng.next() % 100 < heavy { 2 } else { 1 })
                .collect();
            if fast_sort_agrees(&means, &weights) {
                taken += 1;
            } else {
                refused += 1;
            }
        }
        assert!(
            taken > 100 && refused > 100,
            "{taken} taken, {refused} refused"
        );
    }

    /// What TDIGEST.MERGE builds once its keys and options are settled: a new
    /// digest that takes the existing destination first, unless it is
    /// overridden, and then every source in order. `None` when a source is
    /// refused. Without a compression, the destination keeps its own, and a
    /// new or overridden one takes the largest among the sources.
    fn merged(
        existing: Option<&TDigest>,
        sources: &[&TDigest],
        compression: Option<u32>,
        replace: bool,
    ) -> Option<TDigest> {
        let existing = existing.filter(|_| !replace);
        let compression = compression.unwrap_or_else(|| match existing {
            Some(existing) => existing.compression,
            None => sources
                .iter()
                .map(|source| source.compression)
                .max()
                .unwrap(),
        });
        let mut digest = TDigest::new(compression).unwrap();
        if let Some(existing) = existing {
            let _ = digest.merge(existing);
        }
        for source in sources {
            digest.merge(source).ok()?;
        }
        Some(digest)
    }

    /// The destinations `t-digest-c` builds, from the same transliteration:
    /// `td_merge` as TDIGEST.MERGE calls it. Checksums of the digest and of
    /// its answers for `ASKED`, then compression, merged nodes, all nodes,
    /// compressions and samples.
    ///
    /// That model compresses every digest it merges from, as Redis does. The
    /// sources here keep their tails and must give the same destination.
    #[test]
    fn merges_match_a_reference_model_of_t_digest_c() {
        let fresh = filled_with;
        let constant = fresh("constant", 1, 3_000);
        let sawtooth = fresh("sawtooth", 100, 30_000);
        let one = digest_of(100, &[7.5]);
        let empty = |compression| TDigest::new(compression).unwrap();
        let built = [
            // Several sources into a new digest.
            merged(
                None,
                &[
                    &fresh("uniform", 100, 30_000),
                    &fresh("ties", 100, 30_000),
                    &fresh("mixed", 5, 5_000),
                ],
                None,
                false,
            ),
            // A far smaller compression than the sources have: the
            // destination compresses again and again as it takes them in.
            merged(
                None,
                &[&fresh("uniform", 1000, 60_000), &sawtooth],
                Some(5),
                false,
            ),
            // The same digest three times, then two more.
            merged(
                None,
                &[
                    &constant,
                    &constant,
                    &constant,
                    &fresh("ascending", 5, 5_000),
                    &fresh("descending", 100, 30_000),
                ],
                Some(1000),
                false,
            ),
            // Into an existing digest, which keeps its compression and is
            // merged first.
            merged(
                Some(&fresh("mixed", 5, 5_000)),
                &[&fresh("uniform", 100, 30_000), &fresh("ties", 1, 3_000)],
                None,
                false,
            ),
            // Overridden: nothing of the old destination is left.
            merged(
                Some(&fresh("mixed", 5, 5_000)),
                &[&fresh("uniform", 100, 30_000), &fresh("ties", 1, 3_000)],
                None,
                true,
            ),
            // The destination among its own sources.
            merged(
                Some(&sawtooth),
                &[&sawtooth, &fresh("ties", 5, 5_000), &sawtooth],
                None,
                false,
            ),
            // Sources that are empty or hold one sample.
            merged(None, &[&empty(100), &one, &empty(300), &one], None, false),
            merged(None, &[&empty(100), &empty(50)], None, false),
        ];
        let expected: [(&str, u64, u64, u32, u32, usize, u64, i64); 8] = [
            (
                "three",
                0x12d0_01ad_b321_e002,
                0x1e7e_855e_355e_f3d8,
                100,
                61,
                73,
                2,
                65_000,
            ),
            (
                "coarse",
                0x104f_ac4f_fc08_ca50,
                0x7e71_29b9_61d3_4e95,
                5,
                12,
                31,
                13,
                90_000,
            ),
            (
                "repeat",
                0x278f_c267_ba4c_3d9b,
                0x57c8_03ed_e3a6_d258,
                1000,
                23,
                78,
                4,
                44_000,
            ),
            (
                "existing",
                0x5732_e018_9580_7ab5,
                0x0150_93fc_1d13_b831,
                5,
                11,
                18,
                4,
                38_000,
            ),
            (
                "override",
                0x51a7_c3a6_457d_cc09,
                0xacf5_413a_4240_2c26,
                100,
                60,
                67,
                1,
                33_000,
            ),
            (
                "self",
                0x4b3b_64f9_d932_ff94,
                0xc128_9435_8254_1a0e,
                100,
                38,
                84,
                3,
                95_000,
            ),
            (
                "small",
                0x306a_c913_c069_b7ac,
                0x4121_e194_ea7c_3adb,
                300,
                1,
                2,
                1,
                2,
            ),
            (
                "empty",
                0x47a3_7322_1acb_03b1,
                0xa272_b65f_ab8c_0b20,
                100,
                0,
                0,
                0,
                0,
            ),
        ];
        for (digest, expected) in built.into_iter().zip(expected) {
            let (name, sum, answers, compression, merged_nodes, nodes, compressions, samples) =
                expected;
            let digest = digest.unwrap();
            assert_eq!(digest.compression(), compression, "{name}");
            assert_eq!(digest.merged_nodes, merged_nodes, "{name}");
            assert_eq!(digest.node_count(), nodes, "{name}");
            assert_eq!(digest.total_compressions(), compressions, "{name}");
            assert_eq!(digest.observations(), samples, "{name}");
            assert_eq!(checksum(&digest), sum, "{name}");
            assert_eq!(checksum_of(&digest.quantiles(&ASKED)), answers, "{name}");
        }
        // The sources are as they were, tails included.
        assert!(sawtooth.has_tail() && constant.has_tail());
        assert_eq!(encoded(&sawtooth), encoded(&fresh("sawtooth", 100, 30_000)));
        assert_eq!(encoded(&constant), encoded(&fresh("constant", 1, 3_000)));
    }

    #[test]
    fn merging_the_example_in_the_redis_documentation() {
        // TDIGEST.ADD m1 10 20, TDIGEST.ADD m2 30 40, TDIGEST.MERGE m 2 m1 m2.
        // redis.io reads it back with TDIGEST.BYRANK m 0 1 2 3: 10 20 30 40.
        let (m1, m2) = (digest_of(100, &[10.0, 20.0]), digest_of(100, &[30.0, 40.0]));
        let digest = merged(None, &[&m1, &m2], None, false).unwrap();
        assert_eq!(digest.means, [10.0, 20.0, 30.0, 40.0]);
        assert_eq!(digest.weights, [1, 1, 1, 1]);
        assert_eq!((digest.min, digest.max), (10.0, 40.0));
        // Taking the second source in compressed what the first had left.
        assert_eq!((digest.merged_nodes, digest.total_compressions()), (2, 1));
        assert_eq!((digest.merged_weight, digest.unmerged_weight), (2, 2));
        assert_eq!(
            digest.quantiles(&[0.0, 0.25, 0.5, 0.75, 1.0]),
            [10.0, 20.0, 30.0, 40.0, 40.0]
        );
    }

    #[test]
    fn merging_the_digest_of_the_redisbloom_percentile_test() {
        // `test_tdigest_merge_percentile`: the digest of the quantile test
        // merged into a new one of the same compression answers as it did.
        let samples: Vec<f64> = (1..10_000).map(|x| f64::from(x) * 0.01).collect();
        let source = digest_of(500, &samples);
        let digest = merged(None, &[&source], Some(500), false).unwrap();
        let asked = [0.0, 1.0, 0.01, 0.5, 0.95, 0.99];
        assert_eq!(
            digest.quantiles(&asked),
            [
                0.01,
                99.99000000000001,
                1.0049000000000001,
                50.000000000000085,
                94.99549999999988,
                98.99509999999998
            ]
        );
        assert_eq!(digest.quantiles(&asked), source.quantiles(&asked));
        assert_eq!(digest.observations(), 9_999);
    }

    #[test]
    fn a_centroid_that_is_not_finite_is_refused_where_it_stands() {
        // Samples near the largest doubles overflow the means of some
        // centroids. `td_merge` gives up at the first of them and leaves what
        // it had added before.
        let expected = [
            (1, 3_000, true, 0x0084_5326_448b_cc51, 1, 1),
            (5, 5_000, true, 0x127d_03db_3a92_60d3, 3, 29),
            (100, 30_000, false, 0x2b05_533e_298a_ce5f, 58, 30_000),
        ];
        for (compression, count, refused, sum, nodes, samples) in expected {
            let source = filled_with("extreme", compression, count);
            let before = encoded(&source);
            let mut digest = TDigest::new(100).unwrap();
            let result = digest.merge(&source);
            assert_eq!(
                result,
                if refused {
                    Err(TDigestError::NotFinite)
                } else {
                    Ok(())
                },
                "compression {compression}"
            );
            assert_eq!(checksum(&digest), sum, "compression {compression}");
            assert_eq!(digest.node_count(), nodes, "compression {compression}");
            assert_eq!(digest.observations(), samples, "compression {compression}");
            assert_eq!(encoded(&source), before);
        }
    }

    #[test]
    fn merging_stops_when_the_samples_can_no_longer_be_counted() {
        // `test_negative_tdigest_merge_crashes_recursive`: merge z 5 x y x y
        // x, then z into itself five times over, again and again. Every round
        // multiplies the samples by six until they exceed `i64::MAX`.
        let x = digest_of(1000, &(1..=20).map(f64::from).collect::<Vec<_>>());
        let y = digest_of(1000, &(101..=120).map(f64::from).collect::<Vec<_>>());
        let mut z: Option<TDigest> = None;
        let mut rounds = 0;
        let last = loop {
            let grown = merged(z.as_ref(), &[&x, &y, &x, &y, &x], None, false).unwrap();
            match merged(Some(&grown), &[&grown; 5], None, false) {
                Some(sixfold) => z = Some(sixfold),
                None => break grown,
            }
            rounds += 1;
        };
        // The reference model gives up in the same round, on this digest.
        // (Redis has compressed it by then: a merge compresses its sources
        // even when it fails, and the weight of this one loses its last 20
        // samples to rounding on the way. Here the failed merge leaves it.)
        assert_eq!(rounds, 21);
        assert_eq!(last.observations(), 2_632_434_076_845_342_740);
        assert!(last.observations().checked_mul(6).is_none());
        assert_eq!(checksum(&last), 0x2ab5_e382_e905_4762);
        assert_eq!(checksum_of(&last.quantiles(&ASKED)), 0x59c2_a207_8aa3_e889);
        assert_eq!((last.min, last.max), (1.0, 120.0));

        // The merge that fails has taken some of the centroids already.
        let mut partial = TDigest::new(1000).unwrap();
        partial.merge(&last).unwrap();
        for _ in 0..2 {
            partial.merge(&last).unwrap();
        }
        assert_eq!(partial.merge(&last), Err(TDigestError::Overflow));
        assert!(partial.observations() > last.observations() * 3);
    }

    #[test]
    fn merging_leaves_the_source_as_it_is_and_reuses_its_centroids() {
        let mut source = filled_with("mixed", 100, 4_000);
        let untouched = source.clone();
        assert!(source.has_tail() && source.view.0.get().is_none());

        // The first merge builds the centroids of the source beside it.
        let mut first = TDigest::new(100).unwrap();
        first.merge(&source).unwrap();
        let view: *const MergedView = &**source.view.0.get().unwrap();
        assert_eq!(encoded(&source), encoded(&untouched));
        assert!(source.has_tail());
        assert_eq!(source.total_compressions(), untouched.total_compressions());

        // Merging it again, or asking it, reads those same centroids.
        let mut second = TDigest::new(100).unwrap();
        second.merge(&source).unwrap();
        source.quantiles(&ASKED);
        assert!(std::ptr::eq(&**source.view.0.get().unwrap(), view));
        assert_eq!(encoded(&second), encoded(&first));

        // What was merged is the source as a compression would leave it, node
        // for node, waiting in the tail of the destination.
        let mut compressed = untouched.clone();
        compressed.compress();
        assert_eq!(first.means, compressed.means);
        assert_eq!(first.weights, compressed.weights);
        assert_eq!((first.merged_nodes, first.total_compressions()), (0, 0));
        assert_eq!((first.min, first.max), (compressed.min, compressed.max));
        assert_eq!(first.observations(), 4_000);

        // A write to the source drops the centroids; the next merge sees the
        // new sample.
        source.add(1e9).unwrap();
        assert!(source.view.0.get().is_none());
        let mut third = TDigest::new(100).unwrap();
        third.merge(&source).unwrap();
        assert_eq!((third.max, third.observations()), (1e9, 4_001));

        // A destination with a tail of its own is compressed before it takes
        // anything in, and loses the centroids queries had built for it.
        first.quantiles(&ASKED);
        assert!(first.view.0.get().is_some());
        first.merge(&untouched).unwrap();
        assert!(first.view.0.get().is_none());
        assert_eq!(first.total_compressions(), 1);
        assert_eq!(first.observations(), 8_000);
    }

    /// Samples of one kind from a seed, with the smallest and the largest of
    /// them.
    fn samples_and_extremes(kind: &str, seed: u64, count: usize) -> (Vec<f64>, f64, f64) {
        let mut rng = Rng(seed);
        let samples: Vec<f64> = (0..count)
            .map(|at| sample(kind, &mut rng, at, count))
            .collect();
        let smallest = samples.iter().copied().fold(f64::INFINITY, f64::min);
        let largest = samples.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        (samples, smallest, largest)
    }

    /// What TDIGEST.MIN and TDIGEST.MAX answer, by their bits.
    fn extremes(digest: &TDigest) -> Vec<u64> {
        bits(&[digest.min(), digest.max()])
    }

    #[test]
    fn the_extremes_are_the_smallest_and_largest_sample_and_nan_without_one() {
        let mut digest = TDigest::new(100).unwrap();
        // What an empty digest stores in their place is never the answer.
        assert_eq!((digest.min, digest.max), (f64::MAX, -f64::MAX));
        assert!(digest.min().is_nan() && digest.max().is_nan());

        for (sample, smallest, largest) in [
            (5.0, 5.0, 5.0),
            (7.5, 5.0, 7.5),
            (-3.25, -3.25, 7.5),
            (-3.25, -3.25, 7.5),
            (7.5, -3.25, 7.5),
            (1e300, -3.25, 1e300),
            (-1e300, -1e300, 1e300),
        ] {
            digest.add(sample).unwrap();
            let extremes = (digest.min(), digest.max());
            assert_eq!(extremes, (smallest, largest), "after {sample}");
        }

        // A sample the digest refuses leaves them where they were.
        for refused in [f64::NEG_INFINITY, f64::NAN, f64::INFINITY] {
            assert_eq!(digest.add(refused), Err(TDigestError::NotFinite));
            assert_eq!((digest.min(), digest.max()), (-1e300, 1e300));
        }

        // The values an empty digest stores there are samples like any other.
        for only in [f64::MAX, -f64::MAX] {
            let digest = digest_of(100, &[only]);
            assert_eq!((digest.min(), digest.max()), (only, only));
        }
        let widest = digest_of(100, &[f64::MAX, -f64::MAX]);
        assert_eq!((widest.min(), widest.max()), (-f64::MAX, f64::MAX));

        // Of two zeros the one that came first stays: `td_add` replaces an
        // extreme only by a value that compares beyond it.
        for (zeros, negative) in [([0.0, -0.0], false), ([-0.0, 0.0], true)] {
            let digest = digest_of(100, &zeros);
            for extreme in [digest.min(), digest.max()] {
                assert_eq!(extreme, 0.0);
                assert_eq!(extreme.is_sign_negative(), negative, "{zeros:?}");
            }
        }
    }

    #[test]
    fn reading_an_extreme_builds_no_centroids_and_changes_nothing() {
        let kinds = [
            "uniform",
            "ties",
            "mixed",
            "extreme",
            "ascending",
            "descending",
            "sawtooth",
        ];
        for (seed, kind) in (1..).zip(kinds) {
            // Compressions on the way move the samples between centroids; the
            // extremes are kept beside them.
            let (samples, smallest, largest) = samples_and_extremes(kind, seed, 5_000);
            let expected = bits(&[smallest, largest]);
            let digest = digest_of(25, &samples);
            assert!(digest.has_tail() && digest.total_compressions() > 20);
            let before = encoded(&digest);
            let heap = digest.estimated_heap_usage();

            assert_eq!(extremes(&digest), expected, "{kind}");
            assert!(digest.view.0.get().is_none(), "{kind}");
            assert_eq!(digest.estimated_heap_usage(), heap, "{kind}");
            assert_eq!(encoded(&digest), before, "{kind}");

            // A query for the lowest and the highest quantile agrees, and the
            // centroids it builds make no difference to the extremes.
            assert_eq!(bits(&digest.quantiles(&[0.0, 1.0])), expected, "{kind}");
            assert!(digest.view.0.get().is_some(), "{kind}");
            assert_eq!(extremes(&digest), expected, "{kind}");
        }
    }

    #[test]
    fn the_extremes_stay_exact_through_merges() {
        // A merge takes in centroids, not samples. The smallest and the
        // largest sample are always centroids of their own, however coarse
        // the digests are and however often what was merged is merged again.
        let (mut smallest, mut largest) = (f64::INFINITY, f64::NEG_INFINITY);
        let mut merged = TDigest::new(3).unwrap();
        for round in 0..60 {
            let (samples, least, most) =
                samples_and_extremes("uniform", 0x5EED + round as u64, 150 + round * 41);
            (smallest, largest) = (smallest.min(least), largest.max(most));
            let source = digest_of([1, 2, 5, 100][round % 4], &samples);
            assert_eq!(extremes(&source), bits(&[least, most]), "round {round}");

            // As TDIGEST.MERGE builds its destination: a new digest takes in
            // the one it replaces and then the source.
            let mut next = TDigest::new([1, 7, 50][round % 3]).unwrap();
            next.merge(&merged).unwrap();
            next.merge(&source).unwrap();
            merged = next;
            let expected = bits(&[smallest, largest]);
            assert_eq!(extremes(&merged), expected, "round {round}");
        }
        assert_eq!(
            merged.observations(),
            (0..60).map(|r| 150 + r * 41).sum::<i64>()
        );
        // Far fewer centroids than samples went into the last digest.
        assert!(merged.node_count() < 100);

        // A digest that merged only empty ones has no extremes either.
        let mut empty = TDigest::new(100).unwrap();
        empty.merge(&TDigest::new(5).unwrap()).unwrap();
        assert!(empty.min().is_nan() && empty.max().is_nan());
    }

    /// Values for every kind of sample at once: below, at and above what each
    /// kind holds, whole numbers that centroids sit on, values between them,
    /// both zeros and both infinities. Out of order, with repeats.
    const VALUES: [f64; 45] = [
        24.5,
        f64::NEG_INFINITY,
        -1e300,
        -600.0,
        -500.0,
        -499.5,
        -250.5,
        -1.0,
        -0.0,
        0.0,
        5e-324,
        0.5,
        1.0,
        1.5,
        2.0,
        2.5,
        7.0,
        9.999,
        10.0,
        24.0,
        24.5,
        41.99,
        42.0,
        42.01,
        48.0,
        48.5,
        49.0,
        50.0,
        96.0,
        97.0,
        250.25,
        499.9,
        1000.0,
        2999.0,
        3000.0,
        4999.5,
        29999.0,
        30000.0,
        59999.0,
        60000.0,
        1e300,
        1.7e308,
        f64::INFINITY,
        3.0,
        0.25,
    ];

    /// What `t-digest-c` answers for `VALUES`, both extremes of the digest
    /// and the value half way between them, on the digests of
    /// `digests_match_a_reference_model_of_t_digest_c`. From the same
    /// transliteration: `td_cdf`, called once for every value as TDIGEST.CDF
    /// does. That model compresses the digest it reads; the digests here keep
    /// their tail and must answer the same.
    ///
    /// The samples near the largest doubles are part of it. Between two
    /// centroids that far apart the interpolation overflows, and the answer
    /// is an infinity or NaN there as it is in Redis.
    #[test]
    fn cdfs_match_a_reference_model_of_t_digest_c() {
        let expected: [(&str, u32, usize, u64); 32] = [
            ("uniform", 1, 3_000, 0x126f_3cf5_95de_abcf),
            ("uniform", 5, 5_000, 0x563a_e163_75d1_a15c),
            ("uniform", 100, 30_000, 0x43b5_291e_2c2c_dd8a),
            ("uniform", 1000, 60_000, 0xb363_494e_c741_909d),
            ("ties", 1, 3_000, 0xdcd0_c5e2_d5cd_2723),
            ("ties", 5, 5_000, 0xcd66_bd3f_9cda_56a3),
            ("ties", 100, 30_000, 0x65ef_fe2e_80d8_4721),
            ("ties", 1000, 60_000, 0x3654_e667_1d2d_4535),
            ("mixed", 1, 3_000, 0x7056_90dd_2693_81e7),
            ("mixed", 5, 5_000, 0x7005_3d82_da90_f492),
            ("mixed", 100, 30_000, 0x9efd_1b35_1ddc_d16b),
            ("mixed", 1000, 60_000, 0x2340_9eb7_ee89_4b41),
            ("extreme", 1, 3_000, 0x90b6_57c5_821a_232c),
            ("extreme", 5, 5_000, 0x9a76_ebb9_0015_70cf),
            ("extreme", 100, 30_000, 0x3c93_eb87_9a9b_021a),
            ("extreme", 1000, 60_000, 0xa0b2_b0cb_6053_5ce6),
            ("ascending", 1, 3_000, 0xee6a_e4c0_7b5c_be46),
            ("ascending", 5, 5_000, 0x4c2a_c442_bc73_138c),
            ("ascending", 100, 30_000, 0xac05_5a23_525c_2b76),
            ("ascending", 1000, 60_000, 0xa171_036c_a79f_a2d7),
            ("descending", 1, 3_000, 0xd9d5_c26c_d85b_c4f3),
            ("descending", 5, 5_000, 0xb6ca_0b2a_ea63_c00f),
            ("descending", 100, 30_000, 0x7587_fbed_9b9a_2164),
            ("descending", 1000, 60_000, 0x9335_6f9e_77e4_4f75),
            ("constant", 1, 3_000, 0x00ab_2a74_404b_e565),
            ("constant", 5, 5_000, 0x00ab_2a74_404b_e565),
            ("constant", 100, 30_000, 0x00ab_2a74_404b_e565),
            ("constant", 1000, 60_000, 0x00ab_2a74_404b_e565),
            ("sawtooth", 1, 3_000, 0x4990_96c0_ce61_c6e6),
            ("sawtooth", 5, 5_000, 0x30cb_6e99_767a_853c),
            ("sawtooth", 100, 30_000, 0xb214_ea1d_fdb6_c6db),
            ("sawtooth", 1000, 60_000, 0x98a9_11a5_35d1_e3ce),
        ];
        for (kind, compression, count, sum) in expected {
            let digest = filled_with(kind, compression, count);
            let before = encoded(&digest);
            let mut asked = VALUES.to_vec();
            asked.extend([digest.min, digest.max, (digest.min + digest.max) / 2.0]);
            assert_eq!(
                checksum_of(&digest.cdf(&asked)),
                sum,
                "{kind}, compression {compression}"
            );
            assert_eq!(
                encoded(&digest),
                before,
                "{kind}, compression {compression}"
            );
        }
        // The overflow the comment above speaks of.
        let extreme = filled_with("extreme", 100, 30_000);
        assert_eq!(extreme.cdf(&[24.5]), [f64::INFINITY]);
    }

    #[test]
    fn cdf_of_the_example_in_the_redis_documentation() {
        // TDIGEST.CREATE t COMPRESSION 1000, TDIGEST.ADD t 1 2 2 3 3 3 4 4 4 4
        // 5 5 5 5 5, then TDIGEST.CDF t 0 1 2 3 4 5 6 as redis.io shows it:
        // below 3 lie the three samples under it and half of the three at it.
        let samples = [
            1.0, 2.0, 2.0, 3.0, 3.0, 3.0, 4.0, 4.0, 4.0, 4.0, 5.0, 5.0, 5.0, 5.0, 5.0,
        ];
        let digest = digest_of(1000, &samples);
        assert_eq!(
            digest.cdf(&[0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0]),
            [
                0.0,
                0.03333333333333333,
                0.13333333333333333,
                0.3,
                0.5333333333333333,
                0.8333333333333334,
                1.0
            ]
        );
        // Between two samples nothing is interpolated: all of the lower one
        // and none of the upper one is below.
        assert_eq!(
            digest.cdf(&[0.5, 1.5, 2.5, 3.5, 4.5, 5.5]),
            [0.0, 0.06666666666666667, 0.2, 0.4, 0.6666666666666666, 1.0]
        );
    }

    #[test]
    fn cdf_of_the_digests_in_the_redisbloom_tests() {
        // `test_tdigest_cdf`: compression 500 and 1..=99. It expects 1 at
        // about 0.01 and 99 at about 0.99, in the order asked.
        let samples: Vec<f64> = (1..100).map(f64::from).collect();
        let digest = digest_of(500, &samples);
        assert_eq!(
            digest.cdf(&[1.0, 99.0, 50.0, 0.0, 100.0, 1.5, 98.5]),
            [
                0.005050505050505051,
                0.9949494949494949,
                0.5,
                0.0,
                1.0,
                0.010101010101010102,
                0.98989898989899
            ]
        );
        assert_eq!(
            digest.cdf(&[99.0, 1.0]),
            [0.9949494949494949, 0.005050505050505051]
        );

        // `test_tdigest_single_observation` (RedisBloom issue 870 replied
        // NaN): half of the one sample is below it.
        let single = digest_of(100, &[123.0]);
        assert_eq!(single.cdf(&[100.0, 123.0, 200.0]), [0.0, 0.5, 1.0]);

        // The digest of `test_tdigest_quantile`, whose 9,999 samples share
        // 179 centroids: values between two of them are interpolated.
        let samples: Vec<f64> = (1..10_000).map(|x| f64::from(x) * 0.01).collect();
        let digest = digest_of(500, &samples);
        assert_eq!(
            digest.cdf(&[
                0.01,
                0.005,
                1.0,
                50.0,
                95.0,
                99.0,
                99.99000000000001,
                99.985,
                100.0,
                33.333
            ]),
            [
                5.000500050005001e-05,
                0.0,
                0.009950995099509951,
                0.49999999999999917,
                0.9500450045004514,
                0.9900490049004902,
                0.9999499949995,
                0.9998999899989999,
                1.0,
                0.33331333133313173
            ]
        );
    }

    #[test]
    fn cdf_of_digests_with_few_samples() {
        // An empty digest has no fraction to give, whatever is asked, and
        // builds nothing to find that out.
        let empty = TDigest::new(100).unwrap();
        let fractions = empty.cdf(&[0.0, f64::NEG_INFINITY, f64::INFINITY]);
        assert!(fractions.iter().all(|fraction| fraction.is_nan()));
        assert_eq!(fractions.len(), 3);
        assert_eq!(empty.cdf(&[]), [0.0; 0]);
        assert!(empty.view.0.get().is_none());

        let two = digest_of(100, &[123.0, -7.0]);
        assert_eq!(
            two.cdf(&[-8.0, -7.0, 0.0, 122.9, 123.0, 124.0]),
            [0.0, 0.25, 0.5, 0.5, 0.75, 1.0]
        );
        let four = digest_of(100, &[40.0, 10.0, 30.0, 20.0]);
        assert_eq!(
            four.cdf(&[5.0, 10.0, 15.0, 20.0, 25.0, 30.0, 35.0, 40.0, 45.0]),
            [0.0, 0.125, 0.25, 0.375, 0.5, 0.625, 0.75, 0.875, 1.0]
        );
        // Samples of one value are centroids at one mean and count as one.
        let same = digest_of(100, &[7.0, 7.0, 7.0]);
        assert_eq!(same.cdf(&[6.0, 7.0, 8.0]), [0.0, 0.5, 1.0]);
        // Zero and negative zero are the same value.
        let zeros = digest_of(100, &[0.0, -0.0, 5.0]);
        assert_eq!(
            zeros.cdf(&[-0.0, 0.0, 5.0, -1.0]),
            [
                0.3333333333333333,
                0.3333333333333333,
                0.8333333333333334,
                0.0
            ]
        );
    }

    #[test]
    fn cdf_is_exact_while_every_sample_is_a_centroid_of_its_own() {
        // Up to about 240 samples at compression 1000 no two of them merge,
        // and the estimate is the definition itself: the samples below the
        // value and half of those equal to it.
        for (seed, kind) in (1..).zip(["ties", "mixed", "uniform", "sawtooth", "constant"]) {
            for count in [1, 2, 3, 50, 200] {
                let (samples, least, most) = samples_and_extremes(kind, seed, count);
                let digest = digest_of(1000, &samples);
                let mut asked = samples.clone();
                asked.extend(samples.iter().map(|sample| sample + 0.5));
                asked.extend([least - 1.0, most + 1.0]);
                for (value, fraction) in asked.iter().zip(digest.cdf(&asked)) {
                    let below = samples.iter().filter(|sample| *sample < value).count();
                    let equal = samples.iter().filter(|sample| *sample == value).count();
                    let exact = (below as f64 + equal as f64 / 2.0) / count as f64;
                    assert!(
                        (fraction - exact).abs() < 1e-12,
                        "{kind}, {count} samples, {value}: {fraction} for {exact}"
                    );
                }
            }
        }
    }

    #[test]
    fn cdf_rises_with_the_value_and_undoes_a_quantile() {
        for kind in ["uniform", "ties", "mixed", "ascending", "sawtooth"] {
            let digest = filled_with(kind, 100, 30_000);
            let mut asked = VALUES.to_vec();
            asked.extend([digest.min, digest.max]);
            asked.sort_by(f64::total_cmp);
            let fractions = digest.cdf(&asked);
            assert!(
                fractions.windows(2).all(|pair| pair[0] <= pair[1]),
                "{kind}: {fractions:?}"
            );
            assert_eq!((fractions[0], fractions[fractions.len() - 1]), (0.0, 1.0));
            // Half of the samples at the smallest value lie below it, and half
            // of those at the largest above it.
            let ends = digest.cdf(&[digest.min, digest.max]);
            assert!(ends[0] > 0.0 && ends[0] < 0.02, "{kind}: {ends:?}");
            assert!(ends[1] < 1.0 && ends[1] > 0.98, "{kind}: {ends:?}");
        }

        // Where the samples do not repeat, the two estimates undo each other:
        // the value at a fraction has that fraction of the samples below it.
        let digest = filled_with("uniform", 100, 30_000);
        let asked: Vec<f64> = (1..100).map(|percent| f64::from(percent) / 100.0).collect();
        let back = digest.cdf(&digest.quantiles(&asked));
        for (fraction, back) in asked.iter().zip(back) {
            assert!(
                (fraction - back).abs() < 1e-9,
                "{fraction} came back {back}"
            );
        }
    }

    /// A digest whose nodes are all merged, in a state given node by node.
    fn merged_digest(min: f64, max: f64, means: &[f64], weights: &[i64]) -> TDigest {
        TDigest {
            compression: 100,
            min,
            max,
            merged_nodes: means.len() as u32,
            total_compressions: 1,
            merged_weight: weights.iter().sum(),
            unmerged_weight: 0,
            means: means.to_vec(),
            weights: weights.to_vec(),
            view: ViewCache::default(),
        }
    }

    #[test]
    fn cdf_of_outermost_centroids_that_stand_for_several_samples() {
        // Samples added one at a time leave the smallest and the largest a
        // centroid of their own, so the first and the last centroid of such a
        // digest have weight 1. `td_cdf` also answers for outermost centroids
        // that are heavier, and a snapshot may hold what it likes. The
        // numbers are those of the reference model for this digest: 19
        // samples from 1 to 21.
        let digest = merged_digest(
            1.0,
            21.0,
            &[3.0, 8.0, 8.0, 12.0, 15.0, 19.0],
            &[4, 6, 2, 1, 1, 5],
        );
        let expected = [
            (0.5, 0.0),
            // The smallest sample itself: half of it.
            (1.0, 0.02631578947368421),
            // Between it and the mean of the first centroid.
            (1.5, 0.06578947368421052),
            (2.0, 0.07894736842105263),
            (2.999, 0.10523684210526316),
            (3.0, 0.10526315789473684),
            // Between two centroids of several samples.
            (5.0, 0.21052631578947367),
            // Two centroids at one mean.
            (8.0, 0.42105263157894735),
            // A single sample to the right, then at it, then between two of
            // them, then one to the left.
            (10.0, 0.6052631578947368),
            (12.0, 0.6578947368421053),
            (13.5, 0.6842105263157895),
            (15.0, 0.7105263157894737),
            (17.0, 0.8026315789473685),
            // The mean of the last centroid is taken for the largest sample,
            // so here the answer is above the ones that follow it.
            (19.0, 0.9736842105263158),
            // Between the mean of the last centroid and the largest sample.
            (19.5, 0.8881578947368421),
            (20.0, 0.9078947368421053),
            (21.0, 0.9736842105263158),
            (22.0, 1.0),
        ];
        let (asked, fractions): (Vec<f64>, Vec<f64>) = expected.into_iter().unzip();
        assert_eq!(digest.cdf(&asked), fractions);

        // One centroid for several samples, and a run of equal means that
        // reaches the end of the centroids.
        let lone = merged_digest(2.0, 6.0, &[4.0], &[8]);
        assert_eq!(
            lone.cdf(&[1.0, 2.0, 3.0, 4.0, 6.0, 7.0]),
            [0.0, 0.5, 0.5, 0.5, 0.5, 1.0]
        );
        let run = merged_digest(1.0, 9.0, &[1.0, 9.0, 9.0], &[1, 3, 2]);
        assert_eq!(
            run.cdf(&[1.0, 5.0, 9.0, 0.0, 10.0]),
            [
                0.08333333333333333,
                0.2916666666666667,
                0.5833333333333334,
                0.0,
                1.0
            ]
        );
    }

    #[test]
    fn cdf_answers_as_t_digest_c_does_for_a_digest_no_command_builds() {
        // Restoring a snapshot does not judge means and weights, so a query
        // must get through whatever they are. What it answers is what the
        // arithmetic of the C source gives.
        let nan = f64::NAN;
        let (low, high) = (f64::NEG_INFINITY, f64::INFINITY);
        let weightless = merged_digest(1.0, 9.0, &[1.0, 5.0, 9.0], &[0, 0, 0]);
        assert_eq!(
            bits(&weightless.cdf(&[1.0, 3.0, 5.0, 9.0, 0.0, 10.0])),
            bits(&[nan, nan, nan, low, 0.0, 1.0])
        );
        let odd = merged_digest(
            -1e308,
            1e308,
            &[-1e308, nan, 3.0, high, 1e308],
            &[1, 2, 3, 2, 1],
        );
        assert_eq!(
            bits(&odd.cdf(&[-1e308, 0.0, 3.0, 4.0, 1e308, low, high])),
            bits(&[
                0.05555555555555555,
                0.9444444444444444,
                0.5,
                0.5,
                nan,
                0.0,
                1.0
            ])
        );
        let infinite = merged_digest(low, high, &[low, 0.0, high], &[2, 2, 2]);
        assert_eq!(
            bits(&infinite.cdf(&[low, -1.0, 0.0, 1.0, high])),
            bits(&[0.16666666666666666, nan, 0.5, 0.5, 0.9166666666666666])
        );
    }

    #[test]
    fn a_cdf_leaves_the_digest_as_it_is_and_shares_the_view_of_other_queries() {
        let mut digest = filled_with("mixed", 100, 4_000);
        let untouched = digest.clone();
        assert!(digest.has_tail() && digest.view.0.get().is_none());

        // The first query builds the centroids, whichever command it is, and
        // the others read them.
        let fractions = digest.cdf(&VALUES);
        let view: *const MergedView = &**digest.view.0.get().unwrap();
        assert_eq!(bits(&digest.cdf(&VALUES)), bits(&fractions));
        digest.quantiles(&ASKED);
        assert!(std::ptr::eq(&**digest.view.0.get().unwrap(), view));
        assert_eq!(encoded(&digest), encoded(&untouched));
        assert!(digest.has_tail());

        // The answer is the one `t-digest-c` gives, which compresses first.
        let mut compressed = untouched.clone();
        compressed.compress();
        assert_eq!(bits(&compressed.cdf(&VALUES)), bits(&fractions));
        assert!(compressed.view.0.get().is_none());

        // A write drops the centroids and the next answer counts the sample.
        assert_eq!(digest.cdf(&[1e9]), [1.0]);
        digest.add(2e9).unwrap();
        assert!(digest.view.0.get().is_none());
        assert_eq!(digest.cdf(&[1e9]), [4_000.0 / 4_001.0]);

        // Asked in any order between writes, a digest answers like one that
        // was never asked, and goes on to hold the same nodes.
        let mut rng = Rng(4_242);
        let mut pattern = Rng(17);
        let mut queried = TDigest::new(5).unwrap();
        let mut samples = Vec::new();
        for _ in 0..600 {
            let value = rng.unit() * 100.0 - 50.0;
            samples.push(value);
            queried.add(value).unwrap();
            for _ in 0..pattern.next() % 3 {
                let fresh = digest_of(5, &samples);
                assert_eq!(
                    bits(&queried.cdf(&VALUES)),
                    bits(&fresh.cdf(&VALUES)),
                    "after {} samples",
                    samples.len()
                );
            }
        }
        assert_eq!(encoded(&queried), encoded(&digest_of(5, &samples)));
    }

    #[test]
    fn info_reports_the_numbers_of_redisbloom() {
        // A new digest of the default compression: the 80 bytes of
        // `td_histogram_t` and 610 nodes of 16 bytes, which RedisBloom has
        // allocated by now. Here no node is.
        let digest = TDigest::new(TDIGEST_DEFAULT_COMPRESSION).unwrap();
        let empty = TDigestInfo {
            compression: 100,
            capacity: 610,
            merged_nodes: 0,
            unmerged_nodes: 0,
            merged_weight: 0,
            unmerged_weight: 0,
            observations: 0,
            total_compressions: 0,
            memory_usage: 9_840,
        };
        assert_eq!(digest.info(), empty);
        assert_eq!(digest.estimated_heap_usage(), 0);

        // The example in the Redis documentation: TDIGEST.ADD t 1 2 3 4 5.
        let digest = digest_of(100, &[1.0, 2.0, 3.0, 4.0, 5.0]);
        let five = TDigestInfo {
            unmerged_nodes: 5,
            unmerged_weight: 5,
            observations: 5,
            ..empty
        };
        assert_eq!(digest.info(), five);

        // Merged centroids stand for several samples each, the tail for one
        // sample a node.
        let info = filled().info();
        assert_eq!((info.merged_nodes, info.unmerged_nodes), (2, 1));
        assert_eq!((info.merged_weight, info.unmerged_weight), (7, 1));
        assert_eq!((info.observations, info.total_compressions), (8, 3));

        // Compression 1 has room for 16 nodes; 30 samples compress it twice.
        let samples: Vec<f64> = (1..=30).map(f64::from).collect();
        let small = TDigestInfo {
            compression: 1,
            capacity: 16,
            merged_nodes: 4,
            unmerged_nodes: 3,
            merged_weight: 27,
            unmerged_weight: 3,
            observations: 30,
            total_compressions: 2,
            memory_usage: 336,
        };
        assert_eq!(digest_of(1, &samples).info(), small);

        // The memory follows from the compression alone and grows with it,
        // as `test_tdigest_info` of RedisBloom expects.
        let sizes = [
            (1, 336),
            (100, 9_840),
            (200, 19_440),
            (500, 48_240),
            (1000, 96_240),
            (TDIGEST_MAX_COMPRESSION, 34_359_738_384),
        ];
        for (compression, memory) in sizes {
            let mut digest = TDigest::new(compression).unwrap();
            assert_eq!(digest.info().memory_usage, memory, "{compression}");
            assert_eq!(digest.info().capacity, digest.capacity(), "{compression}");
            for sample in 0..300 {
                digest.add(f64::from(sample)).unwrap();
            }
            assert_eq!(digest.info().memory_usage, memory, "{compression}");
        }
    }

    #[test]
    fn info_does_not_depend_on_what_was_allocated_or_asked() {
        let mut digest = filled_with("mixed", 100, 4_000);
        let info = digest.info();
        assert!(digest.has_tail());
        assert_eq!(
            (info.merged_nodes + info.unmerged_nodes) as usize,
            digest.node_count()
        );
        assert_eq!(info.merged_weight + info.unmerged_weight, 4_000);
        assert_eq!(info.observations, 4_000);
        assert_eq!(i64::from(info.unmerged_nodes), info.unmerged_weight);
        assert_eq!(info.total_compressions, digest.total_compressions());

        // Queries build centroids beside the digest, which the memory of
        // this node counts and the info does not.
        let plain = digest.estimated_heap_usage();
        digest.quantiles(&ASKED);
        digest.cdf(&VALUES);
        assert!(digest.estimated_heap_usage() > plain);
        assert_eq!(digest.info(), info);

        // Neither does spare room in the arrays show, nor its absence in a
        // copy, as a write during a snapshot makes one, or in a digest
        // restored from a snapshot.
        digest.means.reserve_exact(1_000);
        digest.weights.reserve_exact(1_000);
        let copy = digest.clone();
        let restored = decoded(&encoded(&digest)).unwrap();
        assert!(copy.estimated_heap_usage() < plain);
        assert!(digest.estimated_heap_usage() > plain + 6_000);
        for digest in [&digest, &copy, &restored] {
            assert_eq!(digest.info(), info);
        }

        // What a Redis master reports once it has been queried: there the
        // query compressed the digest.
        let mut compressed = digest.clone();
        compressed.compress();
        let queried = compressed.info();
        assert_eq!((queried.unmerged_nodes, queried.unmerged_weight), (0, 0));
        assert_eq!(queried.merged_weight, 4_000);
        assert_eq!(queried.total_compressions, info.total_compressions + 1);
        assert!(queried.merged_nodes < info.merged_nodes + info.unmerged_nodes);
        assert_eq!(
            (queried.observations, queried.capacity, queried.memory_usage),
            (info.observations, info.capacity, info.memory_usage)
        );
    }
}
