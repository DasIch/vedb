# Heap and undo comparison

Run from the repository root with a dedicated Linux cgroup v2 host or
Podman VM. Reserve the host for the full run. Each engine and table shape
gets a fresh anonymous volume, one CPU, 1 GiB including the driver and
kernel cache, zero swap and no external network. The script serializes
containers and excludes other local timed jobs and builds during measurement.

```sh
benchmarks/oltp/run 512 >target/oltp.jsonl
# Repeat with the same locally built image
OLTP_IMAGE=vedb-oltp benchmarks/oltp/run 512 >target/repeat.jsonl
```

Use a multiple of four of at least 128. Check that the exit status is
zero and all twelve records are present before comparing results.
`VEDB_CONTAINER_ENGINE` selects the engine, defaulting to Podman.
Use a fresh build when changing VEDB. Record the image ID, revision,
filesystem, kernel, host and any background activity with the output.

## What runs

One synchronous writer and one repeatable reader replay seed 98.
The primary table has a 32-bit primary key and reads sixteen full rows
at a time. Secondary tables group four rows per key, using int4 or
int8 starting at 2^32 for int8. VEDB indexes the first integer and
only supports a primary constraint on that column. The secondary
tables therefore have a driver-controlled unique id in VEDB and
an explicit id primary key elsewhere. VEDB normalizes both secondary
key widths to i64 internally. These are SQL input widths.

1. Insert one row per commit with 64 bytes of text. Include maintenance
   halfway and at the end of ingest in throughput.
2. Pin a snapshot and update every row once in random order. Every fifth
   update grows to 3000 bytes and alternate updates change secondary keys.
   Roll back a trial update every eleventh step before committing it.
   Time old reads after the update. Compare complete rows including duplicate
   multiplicity against the model through both the scan and every affected
   key, including vacated keys, in the old and current views.
3. Release the reader, run maintenance, then shrink or replace the payload
   on every row in another random permutation. Check range reads or secondary
   lookups after each update. Repeat maintenance and verify scan agreement
   before emitting any metrics for that cell.

VEDB runs a single voter with durable journal writes, activated index
pages and automatic checkpoints every 128 entries. Each phase must
advance the checkpoint. PostgreSQL 18 uses its default synchronous
commits, explicit checkpoints and discourages sequential scans for key
probes. MariaDB InnoDB flushes redo on every commit and exports then
unlocks the table to drain dirty pages. RocksDB uses synchronous WAL
batches across primary and secondary column families, pinned iterators,
flushes and manual full compactions. A rollback discards an unsubmitted
batch. Its in-process calls omit SQL parsing, network and lock costs.
The SQL engines use local libpq or PyMySQL. Only VEDB uses a development
build. This measures the current prototypes end to end.

## Reading the counters

* `p99_us` uses nearest rank and includes client decoding. Maintenance
  has just four samples. Automatic VEDB checkpoints occur inside writes.
* `block_bytes` is the cgroup io.stat wbytes delta after syncing both
  boundaries. It includes WAL, data, metadata, rollback and maintenance.
  Divide by committed logical bytes (fixed-width integers plus ASCII text
  on insert, replacement text and changed key bytes on update). This is
  volume write amplification, excluding SSD-internal writes.
* `index_bytes` is the checkpointed VEDB index file length, PG total
  index size, InnoDB reported secondary allocation or RocksDB secondary
  SST size. Clustered data is separate. `changed_index_bytes` counts
  changed VEDB and PG index pages relative to the preceding sample. It
  bounds file churn from below because repeated overwrites between samples
  are invisible. It excludes index WAL and PG auxiliary forks.
* PG HOT rate divides n_tup_hot_upd by n_tup_upd after flushing counters.
  These statistics include aborted attempts. `moved` counts new-page
  updates. VEDB reports retained and reusable bytes and recycled batches
  through SHOW vedb_heap.

## Local observation on 2026-12-31

I ran `OLTP_IMAGE=vedb-oltp benchmarks/oltp/run 512` on VEDB
`b4a0634` with Podman 6.2.1, Linux 7.2.11-300.fc45.aarch64 and XFS
anonymous volumes. Image `d17bbe6c5bc3` reused a Rust dependency layer
after a two-job cold build exceeded the VM's 2 GiB. Cargo built the
current source with the locked dependencies. The launcher defaults to
a single build job.

Each cell covers 512 successive insert commits and two rounds of 512
updates with 47 rollback attempts in the first round. This short,
cache-resident trial measures checkpoint and compaction cycles. It
does not estimate steady-state throughput for larger-than-memory data.
The payloads are highly compressible. Treat differences in client costs,
compression, compiler optimization and CPU throttling as confounders.

The read column measures a 16-row range for primary and a secondary
lookup otherwise. Timings are p99 microseconds, rounded to integers.
Update columns describe key changes while the snapshot is held.
The released column measures a subsequent update with the key fixed.

| Engine | Shape | Inserts/s | Insert | Read | Fixed | Changed | Old read | Released | Final index bytes | Write amp |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| vedb | primary | 1897 | 860 | 70536 | 2220 | – | 440 | 6484 | 8192 | 89.3 |
| vedb | narrow | 2319 | 690 | 939 | 2116 | 5100 | 866 | 2497 | 8192 | 91.7 |
| vedb | wide | 2010 | 1030 | 905 | 1910 | 5591 | 762 | 2896 | 8192 | 91.8 |
| pg18 | primary | 5852 | 258 | 141 | 288 | – | 99 | 281 | 40960 | 35.2 |
| pg18 | narrow | 5636 | 283 | 90 | 317 | 273 | 105 | 272 | 81920 | 35.6 |
| pg18 | wide | 6122 | 237 | 119 | 260 | 300 | 96 | 279 | 81920 | 35.3 |
| innodb | primary | 5408 | 477 | 217 | 765 | – | 159 | 557 | 0 | 15.5 |
| innodb | narrow | 5473 | 423 | 165 | 676 | 718 | 138 | 549 | 16384 | 14.8 |
| innodb | wide | 6201 | 413 | 121 | 712 | 761 | 176 | 505 | 16384 | 15.8 |
| rocksdb | primary | 5050 | 328 | 40 | 354 | – | 19 | 308 | 0 | 21.8 |
| rocksdb | narrow | 4443 | 336 | 38 | 345 | 377 | 26 | 337 | 5043 | 22.0 |
| rocksdb | wide | 5049 | 299 | 25 | 336 | 356 | 28 | 281 | 5069 | 22.0 |

All twelve cells passed the scan, lookup, rollback and old-view checks.
In the narrow case PostgreSQL moved 558 of the first 559 attempted
updates to another page and recorded one HOT update. After release,
503 of the next 512 updates were HOT. The cumulative HOT rate was
47.1%. Its sampled index pages changed by at least 73,728 then 32,768
bytes. VEDB changed 8,192 bytes at each boundary, retained 2,289,664
bytes while pinned and recycled 496 batches after release.

**Revisit the prototype before ratifying the layout.** VEDB reused
storage and kept its index small, yet wrote about 92 bytes per logical
byte on secondary workloads. PG wrote about 35. Profile full checkpoint
images and old-version traversal first, then repeat with optimized code,
a larger working set and less compressible payloads. The 70.5 ms range
tail also warrants tracing under an unthrottled CPU before attributing
it to row placement. This trial alone cannot isolate the effect of
clustering or justify replacing the heap.
