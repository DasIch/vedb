# ADR 026: Large variable-length values

Status: Accepted · Area: Persistence

## Decision

Keep small values inline. When a variable-length row exceeds a storage threshold, move selected wide values to immutable overflow chunks and retain a compact reference in the heap tuple. Record logical length so operators can answer byte-length queries without fetching the payload when type semantics permit. Preserve the reference across updates to unrelated columns. Model changes to the attribute itself as whole-value replacements, potentially frequent: write a fresh immutable payload and switch the row reference transactionally. Chunking serves physical storage rather than delta encoding. WAL-log chunk creation and reference changes; retain chunks reachable from current rows or required undo history.

The disk descriptor holds length and a stable overflow reference. In memory, executors may cache a short prefix when bytes are already available, subject to batch or page lifetime and collation semantics. Adopt an on-disk prefix only if measured overflow reads avoided outweigh the cost of lower heap density.

## Tradeoffs

Keeping everything inline complicates page-bounded heap storage and makes narrow scans pay for large cold columns. External object storage adds a second durability and recovery path for ordinary SQL values. Internal chunks cost an extra lookup when the payload is actually read. The threshold and compression policy should be tuned independently of the SQL type contract.

## Review gate

Update a small column beside a large bytea value; verify zero payload reads and rewrites when the update does not reference the value. Benchmark repeated whole-value replacements with and without a long-lived snapshot; measure commit latency, WAL volume, retained bytes and reclamation after snapshot release. Replace the payload while holding an old snapshot, crash and restore, and verify heap and undo references resolve to the correct bytes with no premature reclamation. Compare SQL-visible values against PG18.

## Reference

- <https://www.postgresql.org/docs/18/storage-toast.html>

## Local observation on 2026-12-31

Run `./scripts/with-resources timing .venv/bin/python tests/benchmark_overflow.py`
after a debug build. A single libpq writer on macOS replaced an 8 KiB bytea
100 times with a two-page cache. The second run held a repeatable-read
snapshot across all replacements. The reader returned the original bytes.

| Snapshot | WAL growth (bytes) | Commit p99 (ms) | Payload bytes before release | Payload bytes after next write |
| --- | ---: | ---: | ---: | ---: |
| None | 1,237,800 | 12.32 | 16,384 | 8,192 |
| Pinned | 1,237,800 | 16.31 | 827,392 | 8,192 |

Each final neighbor-column update added 4,184 WAL bytes and fetched and
rewrote zero payload bytes. The sweep uses the pre-write horizon, so the
unpinned run retained one predecessor until the next write. These two
short runs measure local journal growth and resident payload bytes.
Filesystem allocation, compression and production latency need separate
measurements before tuning the threshold.
