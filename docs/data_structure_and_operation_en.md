# Data Structure Design

## Data Structure Documentation

> For simplicity, Redis's basic data structures are used as headings. Most operations are still in the development adaptation phase.

### String

All outer key/value operations use `mocha::map::HashMap`; `mocha::Mocha` wraps it with logical clocks and timing-wheel expiration. The local concurrent table in `cache_cat/src/mocha/map` derives from Papaya 0.2.4. Production no longer depends on the Papaya crate; it remains a dev dependency for comparison benchmarks. Atomic publication, incremental resizing and Seize reclamation are retained, supporting serial Raft writes alongside concurrent reads, background expiration and lazy deletion.

Keyspace scans visit logical home hash buckets using a bit-reversed cursor. For each selected bucket, they complete its quadratic probe sequence and visit the corresponding buckets in migration successors. Growth, shrinking, same-size rehashing and changes to other keys preserve coverage of keys present throughout a full iteration. Migration can yield duplicates. Each page examines at most ten root logical buckets per requested candidate and keeps collision groups intact. Expiration filtering uses fixed read and write clocks for the page.

SCAN keeps no server-side sessions, extra key index or per-entry fields and adds no locks to ordinary GET/SET. It recomputes candidate hashes and resolves copied entries through current lookups, so it is slower than ordinary linear iteration; migration may require visiting several tables. In one table, each bucket examines at most `min(capacity, 1 + probe_limit)` slots. Frontier discovery and copied-entry lookups retain the underlying lock-free, not wait-free, progress qualification. Snapshots continue to use the original duplicate-free physical iterator and revision/delta protocol, not SCAN.

Lua/EXEC returns all matching keys sorted by bytes with cursor 0, avoiding replica-local hash layout influencing subsequent writes. This costs O(N + M log M); ordinary reads do not sort the database. Clients must restart at cursor 0 after restart, snapshot installation or leader changes. `cache_cat/examples/mocha_map_bench.rs` compares allocation bytes and common operations; `cache_cat/src/mocha/map/README.md` documents the algorithm and inherited code.

Empty databases, including after FLUSHDB, return cursor zero. For allocated tables, a zero sharded count only triggers verification: SCAN visits physical slots and validates copied entries against current state so transient counter values cannot omit stable keys. This exceptional emptiness check visits allocated slots and is not bounded by COUNT; it adds no counter operations to ordinary reads/writes. See `docs/mocha_lock_optimization.md` for validation and benchmark methodology.

Resizing is incremental only, with a default batch of 64 slots. Copy/promotion waiters use shared address-keyed parking queues; each table retains only an atomic pending count instead of a waiter-registry mutex and nested hash maps. No queue lock is touched when no one waits. A compact `parking_lot::Mutex<()>` still serializes successor allocation to prevent competing helpers allocating duplicate large tables; ordinary lookup and point writes outside migration do not take it.

### Hash

Redis Hash fields use `ScanMap<Bytes, HashValue>` inside the existing `Arc<Mutex<_>>`. Entries are dense; bucket chains store entry indices and cached hashes without allocating a node per field. It supports the lookup, insert, remove, iteration, clone and serde APIs used by existing Hash commands. ZSET also uses ScanMap for its member index, as described below; the outer mocha cache retains its existing map.

Bucket counts are powers of two, with a maximum load factor of 0.5; the lower load only enlarges the compact bucket array, not the dense entries allocation. The default keyed hasher is `ahash::RandomState`. Each bucket maintains a fingerprint bitset to reject most misses without reading entries. Removal refreshes the filter so churn cannot accumulate stale bits. Growth rebuilds all bucket chains synchronously; there is no incremental rehash. Individual removal swaps in the last entry and repairs its incoming bucket link, keeping ordinary iteration proportional to the number of fields. Growth holds the Hash mutex and can delay serial Raft writes.

ScanMap and ScanSet own sparse-storage policy through the `with_removals` batch interface. It runs the supplied mutations and checks capacity once after a net decrease in member count that leaves a nonempty container; command implementations do not access shrink thresholds or invoke shrink methods. HDEL, SREM, SPOP, ZREM and ZPOPMIN use this scope around the complete deletion loop, and SINTERSTORE/SDIFFSTORE around all filtering of the initial destination. ScanMap checks the entry allocation and the bucket array's effective member capacity independently: live count must be strictly below 10%, and each resized buffer must be expected to release at least 64 KiB. The entry target is twice the live count rounded up to a power of two; the bucket target provides that member headroom under the type's existing load limit. This hysteresis avoids immediately growing after shrink. Low-level per-member removal, ordinary reads, insertions, no-op deletions and clear do not trigger the check. The shared shrink operation preserves dense sequence and hash seed, moves entries without cloning their payloads, and rebuilds chains using cached hashes. Bit-reversed scans continue across power-of-two contraction with possible duplicates and no omission of members present throughout the scan. Shrink is synchronous O(N) work under the existing value lock and Raft apply serialization, so the triggering deletion may incur a latency spike. Capacity is local bookkeeping; nodes may shrink at different times while producing identical sampled and enumerated results.

Redis Hash writes preserve the dense field sequence as replicated state: new fields append in argument order, updates keep their positions, and HDEL swaps the last field into the deleted slot. Clone, rehash and snapshot serialization/restoration preserve this sequence while hash seeds and bucket layouts remain local. Hash commands do not use ScanMap's generic capacity-dependent retain; any future filtering write must preserve replica-identical field order. HGETALL, HKEYS and HVALS iterate the dense sequence directly in both ordinary reads and Lua/EXEC, taking O(N) without sorting. Fields and values remain paired in that sequence; HVALS retains duplicate values.

HRANDFIELD reads dense indices directly, sharing the read-only index sampler with SRANDMEMBER. A single sample needs O(1) time and no scratch collection. Positive counts return distinct fields in expected O(k) time, with k capped at cardinality: small subsets use a sparse virtual Fisher-Yates shuffle, larger subsets use a temporary index vector whose length is bounded by four times k, and requesting all fields returns dense order directly. Negative counts sample with replacement in O(abs(count)); only returned fields/values are copied. Ordinary calls use thread-local randomness; Lua/EXEC uses the replicated logical clock and key with the fixed deterministic RNG. Sampling never modifies the field sequence, values, TTL or snapshot revision, including WITHVALUES.

Hash scans use a bit-reversed cursor and visit entire buckets, preserving coverage of fields present throughout a full iteration across growth and changes to other fields. Each page examines at most ten buckets per requested candidate before filtering, with collision chains kept intact.

Lua/EXEC reads applied through Raft can affect subsequent writes. Since replicas have different local hash seeds and capacities, this path returns every matching field sorted by field bytes and cursor 0. It also accepts ordinary scan cursors and may repeat previously returned fields. Its cost is O(N + M log M), where N is the field count and M the matching count; ordinary HSCAN does not sort the whole hash. Snapshots serialize only fields and values, rebuilding indexes and randomized seeds on restore. Ordinary cursors are not guaranteed to survive restart, snapshot installation or leader changes; clients should restart at cursor 0 in those cases.

MEMORY USAGE accounts for the allocated entry and bucket arrays. `cache_cat/examples/hash_map_bench.rs` compares lookup, update, deletion, insertion and iteration against the former standard HashMap.

### List

Implemented using `std::collections::LinkedList`. For concurrent read and write, crossbeam's SegQueue can be used.

### Set

Sets use `ScanSet<Bytes>`, a set API over ScanMap with zero-sized `()` values, inside the existing `Arc<Mutex<_>>`. Sets select a maximum bucket load of 0.75 at compile time; Hash/ZSET retain the original 0.5 configuration. Insertions, removals, membership queries, dense iteration and bucket scans share ScanMap's implementation. Set `retain` uses the same swap-removal order regardless of local capacity: dense tables rebuild bucket links after filtering, while sparse tables repair individual deletions to avoid traversing empty buckets. Both paths reuse cached hashes, allocate no temporary collection and keep indexes valid during unwinding. Hash/ZSET retain their existing filtering behavior. Set store operations build their destination ScanSet directly; read-only SINTER/SDIFF filter member vectors without copying or maintaining a temporary bucket index.

The dense member sequence is part of replicated Set state. New members append in command argument order, existing members keep their position, and deletion moves the last member into the removed slot. Set algebra follows source-key order and source member sequences; filtering must produce the same sequence independently of local hash seeds or capacity. Rehashing and snapshot cloning preserve this sequence. Full snapshots and computed destination writes serialize it in order, and restoration inserts in that same order; hash seeds, cached hashes, bucket links and allocation capacities remain local and are rebuilt.

`SPOP` implements `ComputeCommand` and samples directly from this dense sequence using the existing deterministic RNG seeded by key and replicated write logical clock. Each sampled index is swap-removed using its cached hash to repair bucket links, without collecting or sorting the full set. For k returned members, sampling takes expected O(k) time and O(k) response storage; hash collisions retain the usual worst-case qualifications. A batch that triggers sparse shrink adds O(N) work on surviving members. There are no additional per-member fields, indexes or locks. During snapshot `Start`, the existing full-container clone before mutation still costs O(N). Replication tests compare member sequence and subsequent SPOP replies, including snapshot recovery, rather than only comparing set membership.

SMEMBERS returns this dense sequence directly in O(N), including Lua/EXEC, without sorting. SRANDMEMBER uses the same read-only index sampler as HRANDFIELD: O(1) for one member, expected O(k) for a positive count capped at cardinality, and O(abs(count)) for a negative count allowing duplicates. Small samples never materialize the full member array. Ordinary calls use thread-local randomness; replicated reads seed the fixed RNG from the key and logical clock. Sampling uses temporary index mappings only and leaves the Set and its order unchanged. These five reads (SMEMBERS, SRANDMEMBER, HRANDFIELD, HGETALL and HVALS) rely on equal mutation histories and preserved dense sequences, not equal local hash layouts or byte-sorted replies.

Set scans use bit-reversed bucket cursors and preserve coverage of members present throughout a full iteration across growth and changes to other members. Each page examines at most ten buckets per requested candidate before filtering, with collision chains kept intact.

Lua/EXEC returns every matching member sorted by member bytes and cursor 0, avoiding replica-local hash seeds and capacities affecting later writes. This path costs O(N + M log M); ordinary reads do not sort the full set. Snapshot-time clones preserve hash seeds and bounded entry headroom so a subsequent single-member SADD does not move the entire entry array again. When buckets outnumber members by more than eight to one, clones rebuild a smaller bucket array using cached hashes. Bit-reversed cursors support synchronous growth and contraction: shrinking may repeat previously scanned members, but preserves coverage of members present throughout the iteration. Snapshots persist only member sequences and rebuild tables on restore; clients must restart at cursor 0 after restart, snapshot installation or leader changes.

MEMORY USAGE accounts for allocated bucket and entry arrays. The Set bucket load factor is at most 0.75 and entries/buckets carry index metadata: zero-sized `()` does not make its table cost equal to standard HashSet. Synchronous growth can still delay serial Raft writes. `cache_cat/examples/set_bench.rs` compares common reads/writes, iteration, retain, cloning, writes following cloning and table memory against standard HashSet. It supports operation/cardinality/member-width filters, fixed seeds within each sample, alternating run order and minimum accumulated timing to reduce noise. These are container microbenchmarks, not complete Raft request latency measurements.

### Sorted Set

ZSET uses an indexed skiplist ordered by `(score, member)` and a `ScanMap<Bytes, f64>` hash index for member lookup and cursor scans. Each skiplist node holds a small sorted block of members to reduce dependent memory accesses and allocations. Links carry spans measured in members, and level-zero backward links support reverse ranges. Nodes use stable arena indices and recycled slots, with at most 32 levels and a promotion probability of 1/4. Blocks split when full and merge with adjacent blocks when space permits; score updates staying within a block reuse its allocation. The existing per-value mutex protects both indexes; no additional locks are required.

`ZRANK`, `ZREVRANK`, and `ZCOUNT` take expected O(log N). Rank and score ranges seek their boundaries using spans and then visit the returned members, taking expected O(log N + M), including reverse ranges and large LIMIT offsets. BYLEX also uses indexed boundaries when all scores are equal, as required by Redis; mixed-score BYLEX retains deterministic filtering and may scan the whole set. Member lookup remains expected O(1), while insertions and removals take expected O(log N).

Sorted-set scans use a bit-reversed cursor over the member hash index. Each page examines at most ten buckets per requested candidate before filtering and keeps collision chains intact. Growth, changes to other members and score updates preserve coverage of members present throughout the iteration.

For reads applied through Raft (Lua/EXEC), ZSCAN returns all matching members sorted by member bytes with cursor 0, independent of local hash seeds, capacity and skiplist layout. This path costs O(N + M log M); ordinary reads do not pay that cost. As with HSCAN, restart, snapshot installation and leader changes require restarting ordinary scans from cursor 0.

Snapshots serialize each logical `(member, score)` once in score/member order. Restoration validates that order. For sequences declaring more than 4096 members, a bounded buffer directly builds level links, member spans and backward links in order, while rebuilding the member hash index, in expected O(N) time. Construction preserves the ordinary sorted-insertion layout: at 65 buffered members, the first 32 form a node and the remainder stays in the tail. Nodes and the tail keep their usual spare capacity so subsequent insertions and merges need no extra reallocations. Smaller sets and encodings without a length hint retain per-member insertion. Initial preallocation is bounded; duplicate members, NaN scores and out-of-order entries are rejected, with signed zeros comparing as equal scores. This replaces the previous alpha ZSET encoding. MEMORY USAGE accounts for the hash arrays, skiplist arena and level allocations, counting shared member payloads once. `cache_cat/examples/zset_bench.rs` compares queries and writes against the former BTreeSet + HashMap implementation. `cache_cat/examples/zset_restore_bench.rs` measures snapshot decoding and reads/writes on the restored layout.

The text of scores and other double replies comes from `format_double`, which mirrors Redis `d2string`: `nan`, `inf`/`-inf` and `0`/`-0` are fixed, integral values up to 2^62 in magnitude are written as integers, and everything else goes to `cache_cat/src/utils/fpconv.rs`, a step-by-step port of the `fpconv_dtoa` Redis uses (Grisu2, Boost license, with the original notice kept in the file header). Rust's own shortest representation is not used for two reasons. First, the notation differs: for values below 0.001 whose last significant digit lies beyond the sixth decimal place, and for large values that need eight or more zeroes after their digits, `fpconv_dtoa` writes scientific notation (`1.2345e-4`, `1e+21`), while `0.000015` and `10000000` stay plain. Second, Grisu2 does not always produce the shortest digits, for example for a decimal that lies exactly halfway between two doubles (`1.726839e20` is written as `172683900000000020000`). Either difference would change the bytes of a reply. ZSCORE, ZINCRBY, WITHSCORES, GEOPOS and a `{double=...}` returned from Lua all take this path; ZSCAN formats its scores separately with Redis `%.17Lg`.

### Geospatial

A GEO index is an ordinary ZSET. A member's score is the 52-bit integer that Redis `geohash.c` interleaves from its longitude and latitude (±180 and ±85.05112878, 26 bits each), which a double stores exactly. There is no new `ValueObject`, snapshot encoding or lock; `TYPE` returns `zset`, ZSET and GEO commands read and write the same key, and members are removed with `ZREM`. The commands live in `cache_cat/src/protocol/geo`. Encoding and decoding use only `+ - * /` and integer conversions, so every platform produces the same bits.

Geo writes validate coordinates and compute the member scores before submitting the Raft operation. The log carries members and encoded scores. The state machine uses the sorted-set update path.

Radius searches use the centre and its neighboring cells to choose score ranges in the sorted-set index. The cell scan order follows Redis and breaks equal-distance ties so that queries inside Lua or EXEC return the same order on every replica. Searches for a small ordered result select candidates before sorting. A search centred on an existing member looks up that member and scans the surrounding ranges under the same value lock. Searches that stop after finding enough matches measure distances under the lock. Other searches copy candidates and complete distance calculations after releasing it.

Distance and bounding-box calculations use `libm` trigonometry for reproducible results across platforms. A radius search that stores its result uses `MultiReadComputeCommand`. The snapshot delta records the computed destination write, so recovery does not query the source again.

### JSON

JSON uses `Arc<Mutex<JsonDocument>>` around the compact `IValue` from Redis's official `ijson` fork, without retaining a second JSON text or `serde_json::Value`. `vendor/ijson/UPSTREAM.md` records the upstream revision and local adaptations. On 64-bit platforms, value handles occupy eight bytes; short strings are inline, small objects use dense fields, and homogeneous numeric arrays use compact elements. Synchronization of the shared long-string pool is confined to JSON; other Redis types do not access it.

JSON reads borrow nodes from the compact tree and serialize results directly. A direct path visits only the nodes along that path. A path shared by multiple keys can be compiled once, and queries that need only their first match can end the traversal at that match. Container lengths come from their headers. Object fields are enumerated in stored order.

Single-key JSON mutations use `ComputeCommand`. Operations that depend on the original match set collect locations before writing. The state machine applies changes in a deterministic order. During snapshot `Start`, the delta records successful changes, including partial writes when a later match fails. Array deletions run from higher indices to lower ones. Object deletions process nonnumeric keys in ascending order followed by numeric keys in descending order. Since deletion moves the last field into the vacated slot, replicas and snapshot replay must preserve that order.

Snapshots use explicit tags and stream the tree and typed numeric arrays through serde/bincode, without relying on `IValue`'s `deserialize_any`. Restoration validates depth, tags and numbers, preserving object order and numeric-array precision. During snapshot `Start`, the existing `snapshot_clone` isolation deep-copies objects and arrays while sharing long strings. This is not chunked COW and does not guarantee low peak memory under frequent large-document updates. MEMORY USAGE estimates reachable allocations; cross-key string sharing and the global pool mean this differs from process RSS.

### Cuckoo Filter

A cuckoo filter is an `Arc<RwLock<CuckooFilter>>` with the layout of RedisBloom's `cuckoo.c`. It is a chain of sub-filters. Each sub-filter is one contiguous slot array; a slot holds a one-byte fingerprint, 0 marks an empty slot, and slots are grouped into buckets. MurmurHash64A with seed 0 gives an item its fingerprint and two candidate buckets. An insert looks for an empty slot from the newest sub-filter backwards. When there is none, it evicts stored fingerprints in the newest sub-filter only, and when that fails it appends a sub-filter with `expansion^i` times the bucket count of the first one.

The order of the sub-filters, their bucket counts, every slot byte, and the item and deletion counters are replicated state. Unlike Hash and Set, there is no node-local layout to rebuild on restoration, so a snapshot stores all of it as is. Replicas and snapshot CAS replay must reach byte-identical filters from the same command sequence. To that end:

- The victim slot of an eviction advances round-robin; no random numbers are involved. A failed eviction undoes its swaps in reverse order and leaves the filter as it was. The undo relies on sub-filters having a power-of-two bucket count.
- The default capacity, bucket size, eviction limit, expansion factor, and maximum number of expansions, which RedisBloom reads from runtime configuration, are compile-time constants. Otherwise nodes with different settings would build different filters from the same log entry.
- RedisBloom reports an error when the allocation for an expansion fails, which depends on the memory of the node. Here the limit is fixed: the slot array of one sub-filter holds at most 2^32 bytes (the range in which RedisBloom's 32-bit slot offset is correct), and a larger one is refused with the out-of-memory error. If an allocation within the limit still fails, the process terminates as it does for any other write; no reply is produced.
- The bucket count of a new sub-filter is an integer power, not a floating-point `pow`.

A write command may report "unchanged" only when it changed no byte. During the snapshot `Start` phase a write works on a clone, and an unchanged result discards that clone, while a replica outside that phase modifies the value in place. Reporting "unchanged" after changing bytes would make the two diverge.

Lookups take only the read lock and run concurrently. Snapshot serialization also takes the read lock, so it does not block lookups, and a write in the `Start` phase clones the filter before changing it instead of waiting for serialization. A slot array is written to the snapshot as one byte string. Restoration checks that the length of every sub-filter equals its bucket count times the bucket size and refuses a snapshot where it does not, rather than indexing out of bounds while a later log entry is applied. Every write in the `Start` phase still clones the whole filter first, at a cost proportional to its size. Filters are usually larger than other containers, so write latency rises noticeably during that phase. `MEMORY USAGE` counts the actual capacity of the sub-filter table and of every slot array.

### Others

It is known that Redis also supports bitmap, hyperloglog, Streams, Bitfield, etc. There are currently no plans to support them.

## Read-Write Concurrency Model

In Redis, there is a core execution queue, the dispatcher, and all commands are executed in a single thread. However, this is not suitable in Raft, as there is a significant latency gap between read and write commands. Read commands can typically return directly within the lease period, while write commands must go through a full round of the consensus algorithm. Additionally, the core Raft execution is also single-threaded.
Naturally, cache-cat uses a read-write concurrent Hashmap.

Rust's moka library ensures that each single-key operation is atomic. Read-read conflicts obviously do not occur. Write-write operations are serialized, so atomicity issues do not arise. (Write here includes delete operations)

|                 | Single-key Write (multiple) | Multi-key Write | Single-key Read | Multi-key Read |
| --------------- | --------------------------- | --------------- | --------------- | -------------- |
| Single-key Read (multiple)  | ✓                           | x               | ✓               | ✓              |
| Multi-key Read              | x                           | x               | ✓               | ✓              |

When a multi-key read encounters multiple single-key writes — for example, reading k1 and k2 via mget: read k1 -> write k1 -> write k2 -> read k2 — atomicity issues arise. The same applies to multi-key writes.

When a single-key read encounters a multi-key write: write k1 -> read k1 -> read k2 -> write k2 — an intermediate state is read.

Cache-cat uses read_lock and write_lock to optimize this issue.

|                 | read_lock (RwLock) | write_lock (Mutex) |
| --------------- | ------------------ | ------------------ |
| Single-key Read (multiple)  | Read lock          | x                  |
| Multi-key Read              | Read lock          | ✓                  |
| Single-key Write (multiple) | x                  | ✓                  |
| Multi-key Write             | Write lock         | ✓                  |

Since multi-key reads and writes are absolute minority operations, both locks only need to be acquired for multi-key operations.
