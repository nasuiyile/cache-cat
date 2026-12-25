# Raft point-in-time snapshots

A snapshot represents a prefix of the applied Raft log. Traversal, writes and physical expiration cooperate to save each entry alive at the cut exactly once. Raft replays subsequent committed operations. [Dragonfly's point-in-time design](https://www.dragonflydb.io/docs/managing-dragonfly/snapshotting) tracks physical Dash buckets. Cache-cat tracks Mocha entries.

## Architecture overview

[![Raft writes, background traversal and expiration capture old values and send pages through a bounded MPSC queue to a dedicated file writer](images/snapshot_architecture_en.svg)](images/snapshot_architecture_en.svg)

Priority affects admission only. The file writer takes pages in FIFO order. The dashed blue arrow shows the return of one page credit after `write_all` succeeds.

## Cut and publication

1. A dedicated gate serializes local builds with remote installs. OpenRaft allows overlap, and comparing log positions alone cannot detect an older body paired with newer metadata. The build holds the gate through hard-link acquisition. Installation holds it through publication and metadata update. An independent task owns the gate even if its caller stops waiting. Ordinary commands never acquire it.
2. Between apply batches, under the existing Raft metadata mutex, capture log position L, full membership and write clock T. The builder alone owns the expiration subscriptions and the file thread’s completion receiver. Start the file thread and enter `Start(capture)`. Only this phase carries the shared capture context. A cut cannot fall within a command, script or transaction. No initial key walk is needed.
3. Run the scan on a blocking worker. Reacquire the metadata mutex to join the active apply batch. Switching to Tail removes the capture. While holding the mutex, call `finish` to consume the build handle, unregister the subscriptions and synchronously join active expiration callbacks. Release the mutex before draining the queue. New batches can proceed without changing L, membership or T.
4. Await the future returned by `finish` outside the mutex. It submits remaining partial pages and closes admission. An empty queue alone cannot signal completion. The file thread drains accepted pages, checks the total reserved length, writes the terminator and metadata, backfills the header, calls `sync_all` and atomically replaces the published file in the same directory. The builder returns to End on receipt of the result.
5. Only the first close takes effect. A producer failure wakes waiting producers and passes the original error to the file thread. Further closes cannot overwrite it. The file thread returns file preparation, write and sync errors directly. The file thread owns the temporary file, which is automatically removed on failure. The builder waits for the result before reporting failure to OpenRaft and waiters. Already committed commands still execute normally. Queue saturation only applies backpressure.

The node must retain and catch up the log generated during scanning. Sustained writes can reach the next snapshot threshold before a build finishes. Monitor log growth, build duration and catch-up time together.

## Write barrier and command atomicity

Each Mocha entry has a node-local atomic u64 mark. Ordinary writes and restoration initialize it to zero. Nonzero epochs never wrap. The two largest values denote encoding in progress and encoding with waiters. Marks do not enter Raft requests or snapshot data.

- Skip entries already expired at T, already saved or inserted in the current epoch. The first visitor claims an entry with compare-exchange. Contenders on that entry recheck and register under the wait mutex. The owner publishes the epoch with Release after the old bytes belong to this capture. It wakes registered waiters under the same mutex. Waiters recheck with Acquire. Neither encoding nor queue admission holds this mutex. A regular record can remain in a staging page. For a split record the claim lasts until the final chunk is delivered. Errors invalidate the entire build.
- New and replacement entries carry the epoch before becoming visible in the map. Delete and recreate cannot add new contents to the cut. Capture before single-key mutation. Protect an input declared by `written_in_place` before a multi-key computation can mutate it. Reuse single-key paths for final replacements and deletions. Protect the source of a move and its overwritten destination. Clearing a database may still require capturing all remaining originals synchronously.
- Apply holds the write lock. Multi-key writes take the exclusive read barrier at the outer boundary. Single-key reads take the shared barrier. Multi-key reads take the write lock first and then the shared barrier. Nested commands reuse the outer locks. The scanner never takes command locks. Encoding and backpressure do not release a transaction's locks halfway through.
- A deadline at or before T excludes an entry. An entry live at T must survive in the snapshot even if it expires before traversal reaches it. The wheel and lazy deletion check the current deadline before invoking the same capture routine and physically removing the entry. Retried conditional removals are idempotent. Publishing clock advances with Release and observing them with Acquire ensures the listener was installed. Hiding an entry due to the read clock alone never removes it.
- Stable tables use paged physical traversal. A migration or changed table identity switches to a logical scan from zero. Only an unfinished logical bucket needs revisiting at a page boundary. Entry marks prevent duplicate records. Traversal covers unchanged survivors. The before-write path covers any loss of their original state. A map guard no longer spans the entire asynchronous database dump. A multi-page record can still extend the lifetime of the current guard.

## Priority MPSC and memory

One dedicated OS thread consumes pages in FIFO order. It depends on the file and the queue alone. It never waits for the Tokio blocking pool, a command or metadata lock, the map, a payload or a staging page. The queue lock protects position assignment, admission, transfer and recycling. Condition waits release it. Serialization and file I/O take place outside it. Slow storage can stall producers, but the consumer can progress independently.

| Resource | Bound |
|---|---|
| Page | 128 KiB. Target a record boundary after 120 KiB, leaving headroom for small records. |
| Staging | One page for traversal, one for serial apply and eight shared by all expiration paths, totaling at most 1.25 MiB. |
| Queued and in flight | 32 pages or 4 MiB. Background submissions require fewer than eight outstanding pages in total. Apply can use all 32 slots. |
| All encoding pages | At most 42 pages or 5.25 MiB per capture, including pages in the recycle pool. |

A waiting producer keeps its lane's one page until admission succeeds. No per-waiter buffer is detached. A credit is returned only after write_all succeeds. Priority affects admission, never the order of queued pages. This bound excludes the original data, type-specific scratch space such as sort indexes, thread stacks, allocator overhead, deferred reclamation and the OS page cache. It does not represent process RSS.

## Chunking and file layout

```text
MCDC | version:u8 | meta_offset:u64 | meta_len:u64
db_count:u16 | [frame_len:u64 | frame]... | 0:u64
CacheCatSnapshotMeta
```

The v2 format is unchanged. The 21-byte header uses an absolute offset. Outer integer fields are big-endian. Each frame uses bincode2 defaults for (database u16, binary key, absolute deadline Option<u64>, MyValue). Records from different databases can interleave. Metadata contains L, membership and T.

Records fitting in the current page are encoded once and the length is patched in place. If a record overflows, the first pass only counts the remaining bytes. Flush earlier complete records, reserve a contiguous range and stream the record into pages on a second pass. Check that the total length matches. Each page carries its destination offset. The consumer seeks only on discontinuities. Chunks from several large records can interleave without waiting for any one of them to finish. The terminator follows all reserved ranges. Large records do not require admission for their entire size, but can still incur another traversal and wait for disk bandwidth.

Raft streams directly to the file being prepared for publication. The standalone `AsyncWrite` helper supports capture before the caller supplies a target, using a seekable anonymous file. Restore checks header, metadata, bounded frames and exact consumption through the terminator. Installation validates embedded metadata against the Raft request. A blocking worker takes locks in multi-key write order, pauses expiration, resets clocks, loads the body, publishes T and resumes expiration. A partial load leaves expiration paused and reports a storage failure. See [data structure design](data_structure_and_operation_en.md).
