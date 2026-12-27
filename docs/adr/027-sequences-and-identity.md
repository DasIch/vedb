# ADR 027: Sequences and identity allocation

Status: Accepted · Area: Transactions

## Decision

Implement sequences as nontransactional allocators for nextval, including identity-column defaults. Reserve values through Raft independently of the caller’s SQL transaction. Honor CACHE n per session (default 1); a reservation may be served only once it is durable, and unused cached values may be abandoned. Invalidate old leadership’s authority to issue cached values across a cutover; a disconnected session cannot issue fresh nextval results. Start successors beyond surviving reservations in the sequence’s increment direction. Define explicit reset, cycle and transactional sequence DDL separately from normal nextval allocation.

## Tradeoffs

A transactional counter would reuse values on rollback and serialize callers on a row lock. Node-local counters avoid quorum latency but can reuse issued values after promotion. Cached allocation amortizes consensus work at the cost of gaps and out-of-order observations between sessions; it must not silently change PostgreSQL CACHE 1 behavior.

## Review gate

Compare multi-session nextval/currval and rollback schedules with PostgreSQL 18 for ascending and descending sequences at CACHE 1 and CACHE > 1. Fail over after reservation, after issuing a value, and before the inserting transaction commits. For a noncycling sequence without reset, verify no value issued twice, gaps allowed, and currval remains session-local. Benchmark allocation-heavy inserts at the default cache size.

## References

- <https://www.postgresql.org/docs/18/functions-sequence.html>
- <https://www.postgresql.org/docs/18/sql-createsequence.html>
