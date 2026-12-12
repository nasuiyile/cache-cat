//! Cuckoo filter with the bucket layout of RedisBloom's `cuckoo.c` (v8.12.0).
//!
//! Every byte of a filter is replicated state. Items are hashed with a fixed
//! seed, eviction picks its victims round-robin instead of at random, deletion
//! and compaction visit sub-filters and slots in a fixed order, and no result
//! may depend on the node that computes it (allocation failure, runtime
//! configuration). The same commands therefore produce the same bytes on every
//! replica and during snapshot replay.

use crate::raft::types::core::mocha::bloom_filter::murmur_hash64a;
use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// RedisBloom reads these from runtime configuration (`cf-initial-size`,
/// `cf-bucket-size`, `cf-max-iterations`, `cf-expansion-factor`). They are
/// constants here: a value that differs between nodes would make replicas build
/// different filters from the same log entry.
pub const CUCKOO_DEFAULT_CAPACITY: u64 = 1024;
pub const CUCKOO_DEFAULT_BUCKET_SIZE: u8 = 2;
pub const CUCKOO_DEFAULT_MAX_ITERATIONS: u16 = 20;
pub const CUCKOO_DEFAULT_EXPANSION: u16 = 1;

/// The largest capacity and expansion factor a command may ask for. RedisBloom
/// takes them from the limits of the same configuration options; they are
/// constants here for the same reason. Bucket size and eviction limit may be
/// any nonzero value of their types. A capacity within the limit keeps the
/// first sub-filter below `SUB_FILTER_MAX_BYTES`.
pub const CUCKOO_MAX_CAPACITY: u64 = 1 << 30;
pub const CUCKOO_MAX_EXPANSION: u16 = 32768;

/// `cf-max-expansions`: insert commands refuse a filter that already has this
/// many sub-filters.
pub const CUCKOO_MAX_EXPANSIONS: usize = 32;

/// Largest slot array of one sub-filter. RedisBloom gives up on an expansion
/// when the allocation fails, which depends on the node. This limit is the same
/// everywhere, and it is the size up to which RedisBloom's 32-bit slot offset
/// (`SubCF_GetIndex`) is still exact.
const SUB_FILTER_MAX_BYTES: u64 = 1 << 32;

const EMPTY_SLOT: u8 = 0;

/// `sizeof(CuckooFilter)` and `sizeof(SubCF)` in a 64-bit RedisBloom. The size
/// CF.INFO reports is built from these and the slot counts, as `CFMemUsage`
/// does it: the number is the one Redis gives, and it is the same on every
/// node, which a size measured from this process's allocations would not be.
const REDIS_FILTER_BYTES: u64 = 40;
const REDIS_SUB_FILTER_BYTES: u64 = 16;

/// A deletion compacts the filter once the deletions since the last compaction
/// exceed this share of the stored items. RedisBloom compares in double
/// precision, and so does this engine: one IEEE multiplication and comparison
/// give the same answer on every node.
const COMPACT_DELETED_SHARE: f64 = 0.10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CuckooError {
    /// The creation parameters cannot describe a filter.
    Invalid,
    /// Both buckets are full, eviction found no room, and the filter does not expand.
    NoSpace,
    /// The next sub-filter would exceed the size this engine accepts.
    TooLarge,
}

/// The numbers CF.INFO reports, in its order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CuckooInfo {
    /// Bytes the filter occupies in RedisBloom (`CFMemUsage`).
    pub size: u64,
    /// Buckets of the first sub-filter, not of the whole chain.
    pub num_buckets: u64,
    pub num_filters: u64,
    /// Fingerprints currently stored; a deletion takes one off again.
    pub num_items: u64,
    /// Deletions since the last compaction, not since creation.
    pub num_deletes: u64,
    pub bucket_size: u8,
    /// The factor in use, already rounded up to a power of two.
    pub expansion: u16,
    pub max_iterations: u16,
}

/// A chain of sub-filters. Lookups probe all of them; inserts take the first
/// free slot starting from the newest, and a new sub-filter is appended once
/// eviction in the newest one fails.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "UncheckedCuckooFilter")]
pub struct CuckooFilter {
    /// Buckets of the first sub-filter. Sub-filter `i` has `expansion^i` times as many.
    num_buckets: u64,
    /// Fingerprints currently stored, duplicates included.
    num_items: u64,
    /// Deletions since the last compaction.
    num_deletes: u64,
    /// Slots per bucket.
    bucket_size: u8,
    /// Evictions attempted before a sub-filter counts as full.
    max_iterations: u16,
    /// Growth factor of each new sub-filter; 0 fixes the filter at one sub-filter.
    expansion: u16,
    filters: Vec<SubFilter>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct SubFilter {
    num_buckets: u64,
    /// `num_buckets * bucket_size` one-byte fingerprints, bucket after bucket.
    #[serde(with = "slot_bytes")]
    slots: Vec<u8>,
}

/// The two candidate buckets and the fingerprint of one item (`LookupParams`).
struct Lookup {
    h1: u64,
    h2: u64,
    fingerprint: u8,
}

impl Lookup {
    fn new(item: &[u8]) -> Self {
        // `CUCKOO_GEN_HASH`: MurmurHash64A with seed 0.
        let hash = murmur_hash64a(item, 0);
        // 0 marks an empty slot, so fingerprints are 1..=255.
        let fingerprint = (hash % 255 + 1) as u8;
        Self {
            h1: hash,
            h2: alt_hash(fingerprint, hash),
            fingerprint,
        }
    }
}

/// The other bucket a fingerprint may live in (`getAltHash`). When the bucket
/// count is a power of two, applying it to the result leads back to `index`.
fn alt_hash(fingerprint: u8, index: u64) -> u64 {
    index ^ (u64::from(fingerprint) * 0x5bd1_e995)
}

/// RedisBloom's `getNextN2`: the next power of two, where 0 and values above
/// 2^63 give 0.
fn next_power_of_two(n: u64) -> u64 {
    match n {
        0 => 0,
        n => n.checked_next_power_of_two().unwrap_or(0),
    }
}

impl CuckooFilter {
    /// The filter CF.ADD creates for a missing key.
    pub fn redis_default() -> Result<Self, CuckooError> {
        Self::new(
            CUCKOO_DEFAULT_CAPACITY,
            CUCKOO_DEFAULT_BUCKET_SIZE,
            CUCKOO_DEFAULT_MAX_ITERATIONS,
            CUCKOO_DEFAULT_EXPANSION,
        )
    }

    /// `cfCreate` followed by `CuckooFilter_Init`. Callers check the ranges the
    /// commands accept; this only refuses what cannot be built.
    pub fn new(
        capacity: u64,
        bucket_size: u8,
        max_iterations: u16,
        expansion: u16,
    ) -> Result<Self, CuckooError> {
        if bucket_size == 0 || capacity < 2 * u64::from(bucket_size) {
            return Err(CuckooError::Invalid);
        }
        let expansion = u16::try_from(next_power_of_two(u64::from(expansion)))
            .map_err(|_| CuckooError::Invalid)?;
        let num_buckets = match next_power_of_two(capacity / u64::from(bucket_size)) {
            0 => 1,
            n => n,
        };
        let mut filter = Self {
            num_buckets,
            num_items: 0,
            num_deletes: 0,
            bucket_size,
            max_iterations,
            expansion,
            filters: Vec::new(),
        };
        filter.grow()?;
        Ok(filter)
    }

    /// Stores one more copy of `item` (`CuckooFilter_Insert`); duplicates are
    /// not detected. An error leaves every byte of the filter as it was.
    pub fn insert(&mut self, item: &[u8]) -> Result<(), CuckooError> {
        let lookup = Lookup::new(item);
        let bucket_size = usize::from(self.bucket_size);
        loop {
            for filter in self.filters.iter_mut().rev() {
                if let Some(slot) = filter.free_slot(&lookup, bucket_size) {
                    filter.slots[slot] = lookup.fingerprint;
                    self.num_items = self.num_items.wrapping_add(1);
                    return Ok(());
                }
            }
            if let Some(newest) = self.filters.last_mut()
                && newest.evict_insert(&lookup, bucket_size, self.max_iterations)
            {
                self.num_items = self.num_items.wrapping_add(1);
                return Ok(());
            }
            if self.expansion == 0 {
                return Err(CuckooError::NoSpace);
            }
            // The new sub-filter is empty, so the next round stores the item.
            self.grow()?;
        }
    }

    /// Whether `item` may have been inserted (`CuckooFilter_Check`).
    pub fn contains(&self, item: &[u8]) -> bool {
        let lookup = Lookup::new(item);
        let bucket_size = usize::from(self.bucket_size);
        self.filters
            .iter()
            .any(|filter| filter.contains(&lookup, bucket_size))
    }

    /// How many stored fingerprints match `item` (`CuckooFilter_Count`). Other
    /// items can share its fingerprint and buckets, so this is an upper bound
    /// on the copies of the item. Every sub-filter is visited.
    pub fn count(&self, item: &[u8]) -> u64 {
        let lookup = Lookup::new(item);
        let bucket_size = usize::from(self.bucket_size);
        self.filters
            .iter()
            .map(|filter| filter.count(&lookup, bucket_size))
            .sum()
    }

    /// Removes one stored copy of `item` and reports whether there was one
    /// (`CuckooFilter_Delete`). Sub-filters are searched from the newest back.
    /// A miss leaves every byte of the filter as it was.
    ///
    /// The filter cannot tell items with the same fingerprint and buckets
    /// apart, so deleting an item that was never inserted may remove another
    /// item's copy.
    pub fn delete(&mut self, item: &[u8]) -> bool {
        let lookup = Lookup::new(item);
        let bucket_size = usize::from(self.bucket_size);
        let removed = self
            .filters
            .iter_mut()
            .rev()
            .any(|filter| filter.remove(&lookup, bucket_size));
        if !removed {
            return false;
        }
        self.num_items = self.num_items.wrapping_sub(1);
        self.num_deletes = self.num_deletes.wrapping_add(1);
        if self.filters.len() > 1
            && self.num_deletes as f64 > self.num_items as f64 * COMPACT_DELETED_SHARE
        {
            self.compact();
        }
        true
    }

    pub fn num_items(&self) -> u64 {
        self.num_items
    }

    pub fn filter_count(&self) -> usize {
        self.filters.len()
    }

    /// The numbers CF.INFO reports. Each follows from replicated state alone,
    /// so replicas agree on all of them; no slot is read.
    pub fn info(&self) -> CuckooInfo {
        let num_filters = self.filters.len() as u64;
        let slots = self
            .filters
            .iter()
            .map(|filter| filter.slots.len() as u64)
            .sum::<u64>();
        CuckooInfo {
            size: REDIS_FILTER_BYTES + REDIS_SUB_FILTER_BYTES * num_filters + slots,
            num_buckets: self.num_buckets,
            num_filters,
            num_items: self.num_items,
            num_deletes: self.num_deletes,
            bucket_size: self.bucket_size,
            expansion: self.expansion,
            max_iterations: self.max_iterations,
        }
    }

    /// Heap owned by the filter in this process: the sub-filter table and
    /// every slot array, at their allocated capacity.
    pub fn estimated_heap_usage(&self) -> usize {
        let table = self
            .filters
            .capacity()
            .saturating_mul(size_of::<SubFilter>());
        self.filters.iter().fold(table, |total, filter| {
            total.saturating_add(filter.slots.capacity())
        })
    }

    /// Moves fingerprints into free slots of older sub-filters and drops the
    /// newest sub-filter each time it ends up empty (`CuckooFilter_Compact` as
    /// a deletion calls it). The pass stops at the first sub-filter that keeps
    /// a fingerprint, since nothing older can be dropped then; the fingerprints
    /// it did move stay moved.
    fn compact(&mut self) {
        let bucket_size = usize::from(self.bucket_size);
        while self.filters.len() > 1 {
            let newest = self.filters.len() - 1;
            let (older, newer) = self.filters.split_at_mut(newest);
            if !newer[0].relocate_into(older, bucket_size) {
                break;
            }
            self.filters.pop();
        }
        self.num_deletes = 0;
    }

    /// Appends an empty sub-filter (`CuckooFilter_Grow`). Integer arithmetic
    /// replaces C's `pow()`; the two agree for every size accepted here. If the
    /// allocation itself fails the process aborts, as for any other write: an
    /// outcome one node could reach alone must not become a reply.
    fn grow(&mut self) -> Result<(), CuckooError> {
        let index = u32::try_from(self.filters.len())
            .ok()
            .filter(|&index| index < u32::from(u16::MAX))
            .ok_or(CuckooError::TooLarge)?;
        let num_buckets = u64::from(self.expansion)
            .checked_pow(index)
            .and_then(|growth| self.num_buckets.checked_mul(growth))
            .ok_or(CuckooError::TooLarge)?;
        let len = num_buckets
            .checked_mul(u64::from(self.bucket_size))
            .filter(|&bytes| bytes <= SUB_FILTER_MAX_BYTES)
            .and_then(|bytes| usize::try_from(bytes).ok())
            .ok_or(CuckooError::TooLarge)?;
        self.filters.push(SubFilter {
            num_buckets,
            slots: vec![EMPTY_SLOT; len],
        });
        Ok(())
    }
}

impl SubFilter {
    /// Offset of the first empty slot in bucket `bucket`.
    fn empty_slot(&self, bucket: u64, bucket_size: usize) -> Option<usize> {
        let start = bucket as usize * bucket_size;
        self.slots[start..start + bucket_size]
            .iter()
            .position(|&slot| slot == EMPTY_SLOT)
            .map(|slot| start + slot)
    }

    /// First empty slot of the item's two buckets, `h1`'s bucket first
    /// (`Filter_FindAvailable`).
    fn free_slot(&self, lookup: &Lookup, bucket_size: usize) -> Option<usize> {
        self.empty_slot(lookup.h1 % self.num_buckets, bucket_size)
            .or_else(|| self.empty_slot(lookup.h2 % self.num_buckets, bucket_size))
    }

    fn contains(&self, lookup: &Lookup, bucket_size: usize) -> bool {
        [lookup.h1, lookup.h2].into_iter().any(|hash| {
            let start = (hash % self.num_buckets) as usize * bucket_size;
            self.slots[start..start + bucket_size].contains(&lookup.fingerprint)
        })
    }

    /// Slots that hold the item's fingerprint in its two buckets
    /// (`subFilterCount`). RedisBloom adds up one bucket after the other
    /// without checking whether both are the same bucket, which is the case
    /// when the fingerprint is a multiple of the bucket count. A slot of that
    /// bucket then counts twice, and it does here as well.
    fn count(&self, lookup: &Lookup, bucket_size: usize) -> u64 {
        [lookup.h1, lookup.h2]
            .into_iter()
            .map(|hash| {
                let start = (hash % self.num_buckets) as usize * bucket_size;
                self.slots[start..start + bucket_size]
                    .iter()
                    .filter(|&&slot| slot == lookup.fingerprint)
                    .count() as u64
            })
            .sum()
    }

    /// Empties the first slot that holds the item's fingerprint, `h1`'s bucket
    /// first (`Filter_Delete`).
    fn remove(&mut self, lookup: &Lookup, bucket_size: usize) -> bool {
        [lookup.h1, lookup.h2].into_iter().any(|hash| {
            let start = (hash % self.num_buckets) as usize * bucket_size;
            let stored = self.slots[start..start + bucket_size]
                .iter_mut()
                .find(|slot| **slot == lookup.fingerprint);
            match stored {
                Some(slot) => {
                    *slot = EMPTY_SLOT;
                    true
                }
                None => false,
            }
        })
    }

    /// Moves every fingerprint to the first of the `older` sub-filters, oldest
    /// first, that has a free slot in one of its two buckets, and reports
    /// whether none was left behind (`CuckooFilter_CompactSingle`). Slots are
    /// visited in index order.
    ///
    /// A fingerprint is placed by its bucket index here, not by the item's
    /// hash, which is no longer known. Both lead to the same two buckets in an
    /// older sub-filter because its bucket count divides this one's.
    fn relocate_into(&mut self, older: &mut [SubFilter], bucket_size: usize) -> bool {
        let mut emptied = true;
        for (bucket, slots) in self.slots.chunks_exact_mut(bucket_size).enumerate() {
            let bucket = bucket as u64;
            for slot in slots.iter_mut().filter(|slot| **slot != EMPTY_SLOT) {
                let lookup = Lookup {
                    h1: bucket,
                    h2: alt_hash(*slot, bucket),
                    fingerprint: *slot,
                };
                let free = older.iter_mut().find_map(|filter| {
                    let free = filter.free_slot(&lookup, bucket_size)?;
                    Some(&mut filter.slots[free])
                });
                match free {
                    Some(free) => *free = std::mem::replace(slot, EMPTY_SLOT),
                    None => emptied = false,
                }
            }
        }
        emptied
    }

    /// Makes room by pushing stored fingerprints to their other bucket
    /// (`Filter_KOInsert`). The victim slot advances round-robin, so the walk is
    /// the same on every node. If nothing frees up within `max_iterations`
    /// moves, the walk is undone in reverse; that restores every slot because
    /// `alt_hash` is its own inverse for a power-of-two bucket count.
    fn evict_insert(&mut self, lookup: &Lookup, bucket_size: usize, max_iterations: u16) -> bool {
        let mut fingerprint = lookup.fingerprint;
        let mut victim = 0;
        let mut bucket = lookup.h1 % self.num_buckets;
        for _ in 0..max_iterations {
            let slot = bucket as usize * bucket_size + victim;
            std::mem::swap(&mut self.slots[slot], &mut fingerprint);
            bucket = alt_hash(fingerprint, bucket) % self.num_buckets;
            if let Some(slot) = self.empty_slot(bucket, bucket_size) {
                self.slots[slot] = fingerprint;
                return true;
            }
            victim = (victim + 1) % bucket_size;
        }
        for _ in 0..max_iterations {
            victim = (victim + bucket_size - 1) % bucket_size;
            bucket = alt_hash(fingerprint, bucket) % self.num_buckets;
            let slot = bucket as usize * bucket_size + victim;
            std::mem::swap(&mut self.slots[slot], &mut fingerprint);
        }
        false
    }
}

/// `CuckooFilter` as read from a snapshot, before its layout is checked. The
/// fields mirror `CuckooFilter` one for one.
#[derive(Deserialize)]
struct UncheckedCuckooFilter {
    num_buckets: u64,
    num_items: u64,
    num_deletes: u64,
    bucket_size: u8,
    max_iterations: u16,
    expansion: u16,
    filters: Vec<SubFilter>,
}

impl TryFrom<UncheckedCuckooFilter> for CuckooFilter {
    type Error = &'static str;

    /// Bucket arithmetic indexes the slot arrays without bounds to spare, so a
    /// snapshot whose sizes disagree is refused here instead of panicking later
    /// while a log entry is applied.
    fn try_from(raw: UncheckedCuckooFilter) -> Result<Self, Self::Error> {
        if raw.bucket_size == 0 || raw.num_buckets == 0 || raw.filters.is_empty() {
            return Err("cuckoo filter without buckets");
        }
        let consistent = raw.filters.iter().all(|filter| {
            filter.num_buckets != 0
                && filter.num_buckets.checked_mul(u64::from(raw.bucket_size))
                    == u64::try_from(filter.slots.len()).ok()
        });
        if !consistent {
            return Err("cuckoo sub-filter size does not match its bucket count");
        }
        Ok(Self {
            num_buckets: raw.num_buckets,
            num_items: raw.num_items,
            num_deletes: raw.num_deletes,
            bucket_size: raw.bucket_size,
            max_iterations: raw.max_iterations,
            expansion: raw.expansion,
            filters: raw.filters,
        })
    }
}

/// Writes a slot array as one byte string. The derived `Vec<u8>` encoding
/// produces the same bytes but visits every element separately.
mod slot_bytes {
    use super::*;

    pub fn serialize<S: Serializer>(slots: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(slots)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        Bytes::deserialize(deserializer).map(Vec::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn items(count: usize) -> Vec<Vec<u8>> {
        (0..count)
            .map(|index| format!("item:{index}").into_bytes())
            .collect()
    }

    fn stored(filter: &CuckooFilter) -> u64 {
        filter
            .filters
            .iter()
            .flat_map(|filter| &filter.slots)
            .filter(|&&slot| slot != EMPTY_SLOT)
            .count() as u64
    }

    #[test]
    fn default_filter_has_one_sub_filter_of_512_buckets() {
        let filter = CuckooFilter::redis_default().unwrap();
        assert_eq!(filter.num_buckets, 512);
        assert_eq!(filter.bucket_size, 2);
        assert_eq!(filter.max_iterations, 20);
        assert_eq!(filter.expansion, 1);
        assert_eq!(filter.filter_count(), 1);
        assert_eq!(filter.filters[0].num_buckets, 512);
        assert_eq!(filter.filters[0].slots, vec![EMPTY_SLOT; 1024]);
        assert_eq!((filter.num_items(), filter.num_deletes), (0, 0));
    }

    #[test]
    fn creation_rounds_sizes_like_redisbloom() {
        // capacity / bucket_size rounds up to a power of two: 1000 / 3 = 333 -> 512.
        let filter = CuckooFilter::new(1000, 3, 20, 3).unwrap();
        assert_eq!(filter.num_buckets, 512);
        assert_eq!(filter.filters[0].slots.len(), 512 * 3);
        // EXPANSION rounds up to a power of two as well; 0 stays 0.
        assert_eq!(filter.expansion, 4);
        assert_eq!(CuckooFilter::new(4, 2, 20, 0).unwrap().expansion, 0);
        assert_eq!(CuckooFilter::new(4, 2, 20, 32768).unwrap().expansion, 32768);

        assert_eq!(CuckooFilter::new(3, 2, 20, 1), Err(CuckooError::Invalid));
        assert_eq!(CuckooFilter::new(8, 0, 20, 1), Err(CuckooError::Invalid));
        assert_eq!(
            CuckooFilter::new(4, 2, 20, 32769),
            Err(CuckooError::Invalid)
        );
    }

    #[test]
    fn largest_capacity_stays_within_the_sub_filter_limit() {
        // Rounding the bucket count up at most doubles the requested slots, so
        // no accepted capacity can make creation fail with `TooLarge`.
        for bucket_size in 1..=u64::from(u8::MAX) {
            let buckets = next_power_of_two(CUCKOO_MAX_CAPACITY / bucket_size);
            let bytes = buckets * bucket_size;
            assert!(bytes < 2 * CUCKOO_MAX_CAPACITY, "{bucket_size}");
            assert!(bytes <= SUB_FILTER_MAX_BYTES, "{bucket_size}");
        }
        assert_eq!(next_power_of_two(u64::from(CUCKOO_MAX_EXPANSION)), 32768);
    }

    fn numbers(filter: &CuckooFilter) -> [u64; 8] {
        let info = filter.info();
        [
            info.size,
            info.num_buckets,
            info.num_filters,
            info.num_items,
            info.num_deletes,
            u64::from(info.bucket_size),
            u64::from(info.expansion),
            u64::from(info.max_iterations),
        ]
    }

    #[test]
    fn info_reports_the_numbers_of_redisbloom() {
        // What Redis shows for a new default filter: 40 bytes for the filter,
        // 16 for its sub-filter and 1024 slots.
        let mut filter = CuckooFilter::redis_default().unwrap();
        assert_eq!(numbers(&filter), [1080, 512, 1, 0, 0, 2, 1, 20]);

        // A second sub-filter adds its 16 bytes and its slots. The bucket
        // count stays that of the first sub-filter.
        for _ in 0..5 {
            filter.insert(b"").unwrap();
        }
        assert_eq!(numbers(&filter), [2120, 512, 2, 5, 0, 2, 1, 20]);
        // Deleting the copy in it compacts the chain, and a compaction starts
        // the deletion count again.
        assert!(filter.delete(b""));
        assert_eq!(numbers(&filter), [1080, 512, 1, 4, 0, 2, 1, 20]);
        // A single sub-filter is never compacted, so there the deletions add up.
        assert!(filter.delete(b"") && filter.delete(b""));
        assert_eq!(numbers(&filter), [1080, 512, 1, 2, 2, 2, 1, 20]);

        // Sizes are reported as rounded at creation: 333 buckets became 512,
        // expansion 3 became 4.
        let custom = CuckooFilter::new(1000, 3, 7, 3).unwrap();
        assert_eq!(numbers(&custom), [40 + 16 + 1536, 512, 1, 0, 0, 3, 4, 7]);
        // Sub-filters of 8, 32 and 128 slots.
        let mut grown = CuckooFilter::new(8, 2, 1, 4).unwrap();
        for _ in 0..9 {
            grown.insert(b"").unwrap();
        }
        assert_eq!(
            numbers(&grown),
            [40 + 3 * 16 + 8 + 32 + 128, 4, 3, 9, 0, 2, 4, 1]
        );
    }

    #[test]
    fn info_does_not_depend_on_allocated_capacity() {
        let mut filter = CuckooFilter::redis_default().unwrap();
        for _ in 0..5 {
            filter.insert(b"").unwrap();
        }
        let info = filter.info();
        let heap = filter.estimated_heap_usage();
        // Spare capacity is local: a replica that grew the filter in place
        // has some, one that copied the filter during a snapshot has none.
        filter.filters.reserve(64);
        filter.filters[0].slots.reserve(4096);
        assert!(filter.estimated_heap_usage() > heap);
        assert_eq!(filter.info(), info);
    }

    #[test]
    fn fingerprint_and_buckets_follow_the_item_hash() {
        // MurmurHash64A of the empty string with seed 0 is 0: fingerprint 1,
        // first bucket 0, second bucket 0x5bd1e995 % 512 = 405.
        let mut filter = CuckooFilter::redis_default().unwrap();
        for copies in 1..=4 {
            filter.insert(b"").unwrap();
            assert_eq!(filter.num_items(), copies);
        }
        let slots = &filter.filters[0].slots;
        assert_eq!((slots[0], slots[1], slots[810], slots[811]), (1, 1, 1, 1));
        assert_eq!(stored(&filter), 4);
        assert!(filter.contains(b""));

        let item = b"binary\0item\xff";
        let hash = murmur_hash64a(item, 0);
        let fingerprint = (hash % 255 + 1) as u8;
        let mut filter = CuckooFilter::redis_default().unwrap();
        assert!(!filter.contains(item));
        filter.insert(item).unwrap();
        assert_eq!(
            filter.filters[0].slots[(hash % 512) as usize * 2],
            fingerprint
        );
        assert!(filter.contains(item));
    }

    #[test]
    fn fifth_copy_of_an_item_opens_a_second_sub_filter() {
        let mut filter = CuckooFilter::redis_default().unwrap();
        for _ in 0..4 {
            filter.insert(b"").unwrap();
        }
        let first = filter.filters[0].clone();
        assert_eq!(filter.filter_count(), 1);

        // Both buckets hold only this fingerprint, so eviction cannot help.
        filter.insert(b"").unwrap();
        assert_eq!(filter.filter_count(), 2);
        assert_eq!(filter.filters[0], first);
        assert_eq!(filter.filters[1].num_buckets, 512);
        assert_eq!(filter.filters[1].slots[0], 1);
        assert_eq!(filter.num_items(), 5);
    }

    #[test]
    fn expansion_multiplies_the_bucket_count_of_each_new_sub_filter() {
        let mut filter = CuckooFilter::new(8, 2, 1, 4).unwrap();
        for _ in 0..9 {
            filter.insert(b"").unwrap();
        }
        let buckets = filter
            .filters
            .iter()
            .map(|filter| filter.num_buckets)
            .collect::<Vec<_>>();
        assert_eq!(buckets, [4, 16, 64]);
        assert_eq!(filter.filters[2].slots.len(), 128);
    }

    #[test]
    fn eviction_moves_fingerprints_without_losing_any() {
        let mut filter = CuckooFilter::new(256, 2, 500, 0).unwrap();
        let mut inserted = Vec::new();
        let mut refused = 0;
        for item in items(400) {
            let before = filter.clone();
            match filter.insert(&item) {
                Ok(()) => inserted.push(item),
                Err(error) => {
                    // A refused insert undoes its eviction walk exactly.
                    assert_eq!(error, CuckooError::NoSpace);
                    assert_eq!(filter, before);
                    refused += 1;
                }
            }
        }
        assert!(refused > 0);
        // More than half full means items were displaced to their second bucket.
        assert!(inserted.len() > 128, "{}", inserted.len());
        assert_eq!(filter.filter_count(), 1);
        assert_eq!(filter.num_items(), inserted.len() as u64);
        assert_eq!(stored(&filter), inserted.len() as u64);
        assert!(inserted.iter().all(|item| filter.contains(item)));
    }

    #[test]
    fn same_inserts_build_identical_filters() {
        let build = || {
            let mut filter = CuckooFilter::new(64, 4, 20, 2).unwrap();
            for item in items(2000) {
                filter.insert(&item).unwrap();
            }
            filter
        };
        let filter = build();
        assert!(filter.filter_count() > 1);
        assert_eq!(filter, build());
        assert!(items(2000).iter().all(|item| filter.contains(item)));
    }

    #[test]
    fn oversized_sub_filter_is_refused_without_touching_the_filter() {
        // Sub-filters hold 8, 2^18 and 2^33 bytes; the third exceeds the limit.
        let mut filter = CuckooFilter::new(8, 4, 1, 32768).unwrap();
        for _ in 0..16 {
            filter.insert(b"").unwrap();
        }
        assert_eq!(filter.filter_count(), 2);
        let before = filter.clone();
        assert_eq!(filter.insert(b""), Err(CuckooError::TooLarge));
        assert_eq!(filter, before);
    }

    #[test]
    fn count_adds_up_the_matching_slots_of_every_sub_filter() {
        let mut filter = CuckooFilter::redis_default().unwrap();
        assert_eq!(filter.count(b""), 0);
        // Four copies fit into a sub-filter; the ninth opens a third one.
        for copies in 1..=9 {
            filter.insert(b"").unwrap();
            assert_eq!(filter.count(b""), copies);
        }
        assert_eq!(filter.filter_count(), 3);
        assert!(!filter.contains(b"other"));
        assert_eq!(filter.count(b"other"), 0);

        let before = filter.clone();
        assert_eq!(filter.count(b""), 9);
        assert_eq!(filter, before);
        assert!(filter.delete(b""));
        assert_eq!(filter.count(b""), 8);
    }

    #[test]
    fn count_includes_other_items_with_the_same_fingerprint_and_bucket() {
        // Eight buckets. A fingerprint that is no multiple of eight has two
        // different buckets there.
        let class = |item: &Vec<u8>| {
            let lookup = Lookup::new(item);
            (lookup.fingerprint, lookup.h1 % 8)
        };
        let items = items(5000);
        let (first, second) = items
            .iter()
            .filter(|item| class(item).0 % 8 != 0)
            .find_map(|first| {
                let twin = |other: &&Vec<u8>| *other != first && class(other) == class(first);
                Some((first, items.iter().find(twin)?))
            })
            .unwrap();

        let mut filter = CuckooFilter::new(16, 2, 20, 1).unwrap();
        filter.insert(first).unwrap();
        assert_eq!((filter.count(first), filter.count(second)), (1, 1));
        filter.insert(second).unwrap();
        assert_eq!((filter.count(first), filter.count(second)), (2, 2));
        assert_eq!(filter.num_items(), 2);
    }

    #[test]
    fn count_visits_both_buckets_even_when_they_are_the_same() {
        // With two buckets an odd fingerprint has both as candidates, while
        // both candidates of an even fingerprint are the bucket of `h1`. That
        // bucket is counted twice, as RedisBloom counts it.
        for (odd_fingerprint, expected) in [(true, 1), (false, 2)] {
            let item = items(1000)
                .into_iter()
                .find(|item| (Lookup::new(item).fingerprint % 2 == 1) == odd_fingerprint)
                .unwrap();
            let mut filter = CuckooFilter::new(4, 2, 20, 1).unwrap();
            filter.insert(&item).unwrap();
            assert_eq!(filter.num_items(), 1);
            assert_eq!(filter.count(&item), expected, "{odd_fingerprint}");
        }
    }

    /// Fingerprints in the newest sub-filter that an older one has room for.
    fn relocatable(filter: &CuckooFilter) -> usize {
        let bucket_size = usize::from(filter.bucket_size);
        let (newest, older) = filter.filters.split_last().unwrap();
        newest
            .slots
            .iter()
            .enumerate()
            .filter(|&(index, &fingerprint)| {
                let bucket = (index / bucket_size) as u64;
                let lookup = Lookup {
                    h1: bucket,
                    h2: alt_hash(fingerprint, bucket),
                    fingerprint,
                };
                fingerprint != EMPTY_SLOT
                    && older
                        .iter()
                        .any(|filter| filter.free_slot(&lookup, bucket_size).is_some())
            })
            .count()
    }

    #[test]
    fn delete_empties_one_slot_at_a_time_first_bucket_first() {
        // Four copies of the empty item: slots 0 and 1 are its first bucket,
        // 810 and 811 its second.
        let mut filter = CuckooFilter::redis_default().unwrap();
        for _ in 0..4 {
            filter.insert(b"").unwrap();
        }
        for (deleted, slot) in [0, 1, 810, 811].into_iter().enumerate() {
            assert_eq!(filter.filters[0].slots[slot], 1);
            assert!(filter.delete(b""));
            assert_eq!(filter.filters[0].slots[slot], EMPTY_SLOT);
            assert_eq!(filter.num_items(), 3 - deleted as u64);
            // A single sub-filter is never compacted, so the count keeps rising.
            assert_eq!(filter.num_deletes, deleted as u64 + 1);
        }
        assert!(!filter.contains(b""));

        // A miss changes nothing, in an empty filter or beside other items.
        filter.insert(b"other").unwrap();
        let before = filter.clone();
        assert!(!filter.contains(b"") && !filter.delete(b""));
        assert_eq!(filter, before);
    }

    #[test]
    fn delete_takes_the_newest_copy_and_drops_the_emptied_sub_filter() {
        let mut filter = CuckooFilter::redis_default().unwrap();
        for _ in 0..4 {
            filter.insert(b"").unwrap();
        }
        let four_copies = filter.clone();
        filter.insert(b"").unwrap();
        assert_eq!(filter.filter_count(), 2);

        // One deletion against four remaining items is over the threshold. The
        // copy came out of the second sub-filter, which is empty and goes away.
        assert!(filter.delete(b""));
        assert_eq!(filter, four_copies);
    }

    #[test]
    fn compaction_starts_once_deletions_exceed_a_tenth_of_the_items() {
        let mut filter = CuckooFilter::redis_default().unwrap();
        let items = items(1500);
        for item in &items {
            filter.insert(item).unwrap();
        }
        assert_eq!(filter.filter_count(), 2);

        // d deletions exceed (1500 - d) / 10 from d = 137 on.
        for (deleted, item) in items.iter().take(136).enumerate() {
            assert_eq!(filter.num_deletes, deleted as u64);
            assert!(filter.delete(item));
        }
        assert_eq!(filter.num_deletes, 136);
        assert!(relocatable(&filter) > 0);
        let first_before = filter.filters[0].clone();

        assert!(filter.delete(&items[136]));
        assert_eq!(filter.num_deletes, 0);
        // The pass could not empty the second sub-filter, but it moved every
        // fingerprint the first one had room for.
        assert_eq!(filter.filter_count(), 2);
        assert_eq!(relocatable(&filter), 0);
        assert_ne!(filter.filters[0], first_before);
        assert_eq!((filter.num_items(), stored(&filter)), (1363, 1363));
        assert!(items[137..].iter().all(|item| filter.contains(item)));
    }

    #[test]
    fn compaction_places_a_fingerprint_by_its_bucket_index() {
        // Two buckets of two slots. Four copies of the empty item (fingerprint
        // 1) fill the first sub-filter, so `item` goes to the first slot of its
        // `h1` bucket in a second one. Deleting a copy of the empty item then
        // frees slot 0 of the first sub-filter and starts a compaction.
        let compacted = |h1_bucket: u64, odd_fingerprint: bool| {
            let item = items(1000)
                .into_iter()
                .find(|item| {
                    let lookup = Lookup::new(item);
                    lookup.fingerprint != 1
                        && lookup.h1 % 2 == h1_bucket
                        && (lookup.fingerprint % 2 == 1) == odd_fingerprint
                })
                .unwrap();
            let fingerprint = Lookup::new(&item).fingerprint;
            let mut filter = CuckooFilter::new(4, 2, 1, 1).unwrap();
            for _ in 0..4 {
                filter.insert(b"").unwrap();
            }
            filter.insert(&item).unwrap();
            let mut second = [EMPTY_SLOT; 4];
            second[h1_bucket as usize * 2] = fingerprint;
            assert_eq!(filter.filters[0].slots, [1, 1, 1, 1]);
            assert_eq!(filter.filters[1].slots, second);

            assert!(filter.delete(b""));
            assert_eq!((filter.num_items(), filter.num_deletes), (4, 0));
            assert!(filter.contains(&item) && filter.contains(b""));
            let slots = filter
                .filters
                .iter()
                .map(|filter| filter.slots.clone())
                .collect::<Vec<_>>();
            (fingerprint, second.to_vec(), slots)
        };

        // The fingerprint sits in bucket 0, where the slot was freed.
        let (fingerprint, _, slots) = compacted(0, true);
        assert_eq!(slots, [[fingerprint, 1, 1, 1]]);
        // Bucket 1 is full; an odd fingerprint has bucket 0 as its other bucket.
        let (fingerprint, _, slots) = compacted(1, true);
        assert_eq!(slots, [[fingerprint, 1, 1, 1]]);
        // An even fingerprint maps bucket 1 to itself: there is no room, and
        // the second sub-filter stays as it was.
        let (_, second, slots) = compacted(1, false);
        assert_eq!(slots, [vec![EMPTY_SLOT, 1, 1, 1], second]);
    }

    #[test]
    fn deleting_keeps_every_remaining_item_until_the_filter_is_empty() {
        // Equal sub-filters, growing ones, and one-slot buckets.
        for (capacity, bucket_size, expansion) in [(1024, 2, 1), (64, 4, 2), (16, 1, 4)] {
            let build = || {
                let mut filter = CuckooFilter::new(capacity, bucket_size, 20, expansion).unwrap();
                for item in items(1500) {
                    filter.insert(&item).unwrap();
                }
                filter
            };
            let items = items(1500);
            let mut filter = build();
            let mut replica = build();
            let sub_filters = filter.filter_count();
            assert!(sub_filters > 1);

            // An order unrelated to the insertion order.
            let order = (0..1500).map(|step| step * 7 % 1500).collect::<Vec<_>>();
            for (deleted, &index) in order.iter().enumerate() {
                assert!(filter.delete(&items[index]));
                assert!(replica.delete(&items[index]));
                assert_eq!(filter.num_items(), (1499 - deleted) as u64);
                assert_eq!(stored(&filter), filter.num_items());
                assert!(filter.filter_count() <= sub_filters);
                if deleted % 50 == 0 {
                    assert_eq!(filter, replica);
                    let remaining = &order[deleted + 1..];
                    assert!(
                        remaining
                            .iter()
                            .all(|&index| filter.contains(&items[index]))
                    );
                }
            }
            // Some compaction folded the chain into one sub-filter. From then
            // on nothing is compacted and the deletions only count up.
            assert_eq!(filter.filter_count(), 1);
            assert!(filter.num_deletes > 0);
            assert_eq!(filter, replica);
        }
    }

    #[test]
    fn snapshot_encoding_keeps_the_exact_layout() {
        let mut filter = CuckooFilter::new(64, 4, 20, 2).unwrap();
        for item in items(300) {
            filter.insert(&item).unwrap();
        }
        let encoded = bincode2::serialize(&filter).unwrap();
        let slots = filter
            .filters
            .iter()
            .map(|filter| filter.slots.len())
            .sum::<usize>();
        // Seven scalar fields, the sub-filter count, then a bucket count and a
        // length-prefixed byte string per sub-filter.
        assert_eq!(
            encoded.len(),
            8 * 3 + 1 + 2 + 2 + 8 + filter.filter_count() * 16 + slots
        );
        let decoded: CuckooFilter = bincode2::deserialize(&encoded).unwrap();
        assert_eq!(decoded, filter);
    }

    #[test]
    fn snapshot_with_inconsistent_sizes_is_rejected() {
        let valid = CuckooFilter::redis_default().unwrap();
        let decode = |filter: &CuckooFilter| {
            bincode2::deserialize::<CuckooFilter>(&bincode2::serialize(filter).unwrap())
        };
        assert!(decode(&valid).is_ok());

        let mut filter = valid.clone();
        filter.bucket_size = 0;
        assert!(decode(&filter).is_err());

        let mut filter = valid.clone();
        filter.filters.clear();
        assert!(decode(&filter).is_err());

        let mut filter = valid.clone();
        filter.filters[0].slots.pop();
        assert!(decode(&filter).is_err());

        let mut filter = valid.clone();
        filter.filters[0].num_buckets = 0;
        filter.filters[0].slots.clear();
        assert!(decode(&filter).is_err());

        let mut filter = valid;
        filter.bucket_size = 4;
        assert!(decode(&filter).is_err());
    }
}
