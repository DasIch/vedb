# ADR 012: Primary layout

Status: Accepted · Area: Persistence

## Question

Heap, clustered tree or LSM?

## Recommendation and rationale

Use slotted heap pages plus secondary indexes for mixed-key OLTP. This retains PG-like locality tradeoffs; avoid claiming it wins on ingest.

## Alternatives not recommended now

LSM shifts cost to compaction and read amplification; clustering on primary key makes wide keys costly in secondary indexes.

## Review gate

Compare full-row primary-key range scans, narrow- and wide-key secondary lookups, random updates and sustained ingest to RocksDB and InnoDB under matched durability and memory budgets. Include checkpointing and compaction; measure p99 latency and physical bytes written per logical byte changed.

## References

- <https://www.postgresql.org/docs/18/storage-page-layout.html>
- <https://github.com/facebook/rocksdb/wiki/RocksDB-Overview>
- <https://www.uber.com/blog/postgres-to-mysql-migration/>
