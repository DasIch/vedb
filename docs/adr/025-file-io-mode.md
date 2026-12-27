# ADR 025: File I/O mode

Status: Accepted · Area: Persistence

## Decision

Prefer direct I/O for heap and index files on validated Linux storage. Use buffered I/O for WAL and other local files by default, and for data files as the portable fallback and comparison baseline. Object-storage requests are outside this policy. Keep flush and WAL ordering guarantees identical in both modes. Direct I/O can reduce duplicate caching but imposes alignment and filesystem constraints; page-cache bypass alone does not establish durability.

## Review gate

Benchmark buffered and direct paths with the same total memory budget, accounting for kernel cache. Measure checkpoint stalls, commit latency and sustained throughput on supported Kubernetes volume types; verify crash recovery under each configuration.

## References

- <https://man7.org/linux/man-pages/man2/open.2.html>
- <https://man7.org/linux/man-pages/man2/fsync.2.html>

## Research notes

- [Filesystem I/O across relational engines and research](../research/file-io.md)
