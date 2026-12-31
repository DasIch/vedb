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
