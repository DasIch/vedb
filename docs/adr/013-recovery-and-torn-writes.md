# ADR 013: Recovery and torn writes

Status: Accepted · Area: Persistence

## Question

How does a replica restart?

## Recommendation and rationale

Use checksummed pages, redo with page LSNs, and full-page images on first dirtying after checkpoint. Persist undo records as redo-protected data; roll back loser transactions before serving. Group fsync amortizes latency.

## Alternatives not recommended now

A doublewrite area supplies a repair copy at the cost of extra local writes; full-page images instead add replicated and archived WAL bytes. Checksums alone only detect tears; shadow paging rewrites ancestor paths; pure redo without loser handling exposes dirty state.

## Review gate

Tear a data-page write with its WAL intact, then crash again during repair. Verify local recovery without fetching a replica snapshot; compare heap and indexes against clean replay. Separately test truncated log tails.

## References

- <https://doi.org/10.1145/128765.128770>
- <https://www.postgresql.org/docs/18/wal-configuration.html>
- <https://sqlite.org/wal.html>
- <https://dev.mysql.com/doc/refman/8.4/en/innodb-doublewrite-buffer.html>

## Local heap repair

The rebuildable `heap.v1` file stores version 1 heap images at 4096-byte
offsets indexed by global page number. On restart, the verified local
checkpoint or seed and subsequent committed Raft entries reconstruct
the database ID, page LSN and CRC32 for each page. Before skipping a
recovery write, compare all 4096 bytes with
the committed image. This also handles a valid but unrelated page at the
same LSN. A crash during repair can leave any prefix of a page written.
The next restart repeats the same verification from authoritative inputs.
An unreadable file or failed write or sync stops recovery.

A verified seed or checkpoint establishes a recovery boundary. Track the first
committed full image for each page after that boundary and after each
successful heap sync. Keep that LSN across eviction and subsequent dirtying
until sync succeeds. Writeback checks the frame LSN against the committed
page directory and requires a covering first image. VED2 continues to log
full physical images for later appends too, so replay can coalesce repairs
to the latest resident image. WAL volume per insert is unchanged. The
heap sync boundary alone cannot advance the journal retention watermark
or replace full replay. Durable local checkpoint publication follows
[ADR 014](014-checkpoint-and-log-truncation.md).

Each nonempty Raft Ready batch requires one journal sync before releasing
committed entries for application. Heap writes can follow on eviction.
Group the remaining writes and synchronize the heap at checkpoint capture,
seed restore, the end of recovery and after batches covering at least
256 new images.
SQL durability depends on committed redo, so a group can remain partially
filled across a crash. This introduces no new WAL, peer, seed or archive
encoding under [ADR 024](024-format-upgrades.md). Earlier binaries ignore
the local data file. Newer binaries replay and validate it after downgrade
or upgrade, with no change to the recovery chain.
