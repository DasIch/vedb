# How to compare buffered and direct I/O

[ADR 025](../adr/025-file-io-mode.md) proposes testing direct I/O for data
files while keeping the write-ahead log (WAL) buffered. The question is
whether avoiding a second copy of data in the operating system cache
improves performance under a fixed memory limit.

Treat three choices separately. Direct I/O bypasses the file cache.
Asynchronous I/O changes when the caller can continue. Durability depends
on when the storage system confirms that a write will survive a crash.

## Proposed experiment

1. Start with buffered data and WAL. Switch only data files to direct
   I/O, then vary WAL caching independently.
2. Keep storage, durability, group commit, workload, offered load and
   total cgroup memory constant. Tune the database cache within that
   limit for each run. Measure resident memory in both caches.
3. Test repeated point reads, datasets larger than RAM and sustained
   updates through checkpoints. Report throughput, p99 and p99.9 commit
   latency, WAL flush latency, writeback stalls and physical I/O.
4. Verify flush order and crash recovery separately. Killing a pod leaves
   the host page cache and volatile device caches intact.

## What other databases do

These examples describe specific file paths and platforms. They do not
predict how VEDB will perform on a particular volume.

- PostgreSQL 18 lets developers test [direct I/O](https://www.postgresql.org/docs/18/runtime-config-developer.html#GUC-DEBUG-IO-DIRECT) separately for
  data, WAL and WAL initialization. It defaults to off.
  [WAL synchronization](https://www.postgresql.org/docs/18/runtime-config-wal.html#GUC-WAL-SYNC-METHOD) has a separate setting.
- InnoDB 8.4 on Unix defaults to [O_DIRECT](https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html#sysvar_innodb_flush_method) where available and
  falls back to fsync. In direct mode it opens data files directly and
  uses fsync for both data and logs.
- Oracle 19c has [separate filesystem options](https://docs.oracle.com/en/database/oracle/oracle-database/19/refrn/FILESYSTEMIO_OPTIONS.html) for asynchronous
  and direct I/O. The [Linux guide](https://docs.oracle.com/en/database/oracle/oracle-database/19/unxar/administering-oracle-database-on-linux.html) describes DIRECTIO and SETALL.
  ASM and Direct NFS use other paths.
- SQL Server bypasses the Windows file cache for ordinary database files.
  Its [Linux guidance](https://learn.microsoft.com/en-us/sql/linux/sql-server-linux-performance-best-practices) covers write-through and storage support
  for force unit access.
- FoundationDB requests uncached I/O for its [disk queue](https://github.com/apple/foundationdb/blob/main/fdbserver/kvstore/DiskQueue.cpp). Its
  [Linux AIO backend](https://github.com/apple/foundationdb/blob/main/fdbrpc/AsyncFileKAIO.h) opens files with O_DIRECT.

## Further reading

Stonebraker's [Operating System Support for Database Management](https://doi.org/10.1145/358699.358703)
explains how a database can use knowledge of access patterns and recovery
order to manage its cache. Crotty, Leis and Pavlo discuss page management
and error handling in [Are You Sure You Want to Use MMAP in Your Database
Management System?](https://www.cidrdb.org/cidr2022/papers/p13-crotty.pdf). Neither paper measures this proposed comparison.
