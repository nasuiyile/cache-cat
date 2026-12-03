//! Cuckoo filter with the bucket layout of RedisBloom's `cuckoo.c` (v8.12.0).
//!
//! Every byte of a filter is replicated state. Items are hashed with a fixed
//! seed, eviction picks its victims round-robin instead of at random, and no
//! result may depend on the node that computes it (allocation failure, runtime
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

/// `cf-max-expansions`: insert commands refuse a filter that already has this
/// many sub-filters.
pub const CUCKOO_MAX_EXPANSIONS: usize = 32;

/// Largest slot array of one sub-filter. RedisBloom gives up on an expansion
/// when the allocation fails, which depends on the node. This limit is the same
/// everywhere, and it is the size up to which RedisBloom's 32-bit slot offset
/// (`SubCF_GetIndex`) is still exact.
const SUB_FILTER_MAX_BYTES: u64 = 1 << 32;

const EMPTY_SLOT: u8 = 0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CuckooError {
    /// The creation parameters cannot describe a filter.
    Invalid,
    /// Both buckets are full, eviction found no room, and the filter does not expand.
    NoSpace,
    /// The next sub-filter would exceed the size this engine accepts.
    TooLarge,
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

    pub fn num_items(&self) -> u64 {
        self.num_items
    }

    pub fn filter_count(&self) -> usize {
        self.filters.len()
    }

    /// Heap owned by the filter: the sub-filter table and every slot array.
    pub fn estimated_heap_usage(&self) -> usize {
        let table = self
            .filters
            .capacity()
            .saturating_mul(size_of::<SubFilter>());
        self.filters.iter().fold(table, |total, filter| {
            total.saturating_add(filter.slots.capacity())
        })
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
