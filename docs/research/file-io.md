# File I/O: evidence for ADR 025

Scope: ordinary filesystem-backed data and transaction logs. Cache bypass, asynchronous submission and stable-storage completion are independent choices.

| Engine | Documented filesystem behavior |
|---|---|
| PostgreSQL 18 | [debug_io_direct](https://www.postgresql.org/docs/18/runtime-config-developer.html#GUC-DEBUG-IO-DIRECT) defaults to empty; data, WAL and WAL initialization can be selected independently for developer testing. [wal_sync_method](https://www.postgresql.org/docs/18/runtime-config-wal.html#GUC-WAL-SYNC-METHOD) separately controls durable WAL writes (Linux default: fdatasync). |
| InnoDB 8.4 | [innodb_flush_method](https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html#sysvar_innodb_flush_method) defaults on Unix to O_DIRECT when supported, otherwise fsync. In O_DIRECT mode, data files are opened direct and fsync flushes data and log files. This is not a blanket direct-I/O choice for redo. |
| Oracle 19c | [FILESYSTEMIO_OPTIONS](https://docs.oracle.com/en/database/oracle/oracle-database/19/refrn/FILESYSTEMIO_OPTIONS.html) distinguishes ASYNCH, DIRECTIO, SETALL and NONE; the default depends on platform and version. This is a filesystem setting, not a description of ASM. |

## Academic context

- Stonebraker, [Operating System Support for Database Management](https://doi.org/10.1145/358699.358703) (1981): the DBMS has knowledge of access patterns, replacement and recovery ordering that a generic OS cache lacks. Architectural argument for control, not a benchmark of modern cloud volumes.
- Crotty, Leis and Pavlo, [Are You Sure You Want to Use MMAP in Your Database Management System?](https://www.cidrdb.org/cidr2022/papers/p13-crotty.pdf) (CIDR 2022): delegating page management through mmap creates costs and failure-handling complications. Evidence against conflating mmap with an explicit DB buffer pool; not a direct-versus-buffered pread benchmark.

## Proposed comparison

Use buffered data and WAL as the reference; prioritize direct data plus buffered WAL as the first challenger. Vary WAL cache policy independently. Keep storage class, durability, group commit, workload, total cgroup memory and offered load fixed. Tune engine cache size within that cap for each mode; measure kernel and engine resident bytes. Run warm point reads, working sets above RAM, and sustained updates through checkpoints. Report p99/p99.9 commit latency, throughput, WAL flush latency, writeback stalls and physical I/O. Verify fsync ordering and crash recovery separately; a pod kill alone does not model loss of the host page cache or a volatile device cache.

## Platform and file-path details

- Oracle Database 19c: macOS is not a native server platform. The [Linux administration guide](https://docs.oracle.com/en/database/oracle/oracle-database/19/unxar/administering-oracle-database-on-linux.html) documents enabling direct filesystem I/O with DIRECTIO or SETALL; ASM and Direct NFS are separate paths. Do not extrapolate a universal Linux redo-file default from this switch.
- SQL Server: ordinary Windows database file I/O bypasses the Windows file cache; distinguish buffer-pool hits from physical reads, and cache bypass from write-through. Microsoft's [Linux performance guidance](https://learn.microsoft.com/en-us/sql/linux/sql-server-linux-performance-best-practices) gives different write-through configurations depending on storage support for force unit access. These govern durability, not the value of read caching.
- FoundationDB: the [disk queue](https://github.com/apple/foundationdb/blob/main/fdbserver/kvstore/DiskQueue.cpp) requests uncached, unbuffered I/O; the [Linux kernel AIO backend](https://github.com/apple/foundationdb/blob/main/fdbrpc/AsyncFileKAIO.h) opens files with O_DIRECT. This is path-specific evidence, not a claim about every storage engine or platform.
