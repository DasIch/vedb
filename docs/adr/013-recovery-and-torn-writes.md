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
