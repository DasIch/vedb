# ADR 028: Archive protocol

Status: Accepted · Area: Operations

## Question

How does committed history reach object storage?

## Recommendation and rationale

Archive immutable contiguous committed WAL segments keyed by cluster identity, history and position, with checksums and conditional creation. Publish a verified high-water mark; archiving is asynchronous to commit, so disaster RPO includes archive lag.

## Alternatives not recommended now

Overwriting a latest-log object races after elections; synchronous object PUT per commit puts storage latency on every write.

## Review gate

Kill the uploader after object creation but before progress recording, then transfer leadership. Verify idempotent retry, an integrity error for conflicting bytes, and that a missing middle segment holds back the archive frontier until verified.

## References

- <https://www.postgresql.org/docs/18/continuous-archiving.html>
- <https://pgbackrest.org/user-guide.html>
- <https://raft.github.io/raft.pdf>
