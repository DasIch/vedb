# ADR 012: Buffer management

Status: Accepted · Area: Persistence

## Question

Who controls resident pages?

## Recommendation and rationale

Use a shared buffer pool with pin counts, dirty-page budgeting and scan-resistant eviction. A dedicated flusher can enforce WAL-before-data and smooth IO. Buffer ownership is independent of the file I/O mode.

## Alternatives not recommended now

mmap delegates dirty writeback timing to the kernel; private session caches duplicate hot pages.

## Review gate

Mix a full scan with point reads; measure tail latency, pin pressure and dirty debt.

## References

- <https://www.postgresql.org/docs/18/runtime-config-resource.html>
- <https://www.postgresql.org/docs/18/wal-configuration.html>
