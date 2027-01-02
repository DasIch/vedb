# ADR 033: Logical change capture

Status: Accepted · Area: Replication

## Decision

Keep one physical redo stream. Where logical replication is enabled, capture decoder inputs at mutation time in the same transaction-tagged Raft/WAL batches: stable relation and schema-version identity, logical operation, new row information and the old identity required by replica identity. Reuse redo bytes within the record when sufficient; avoid physical pointers to reclaimable heap or undo as the only source of retained values. Include historical schema metadata or retain it through the slot restart position. Keep the durable encoding internal: perform publication filtering and pgoutput serialization during decoding. Specify an activation barrier so slots cannot claim history before capture was enabled.

Decode only the authoritative prefix. Use SQL outcomes and savepoint/subtransaction boundaries to decide which changes survive. Bound decoder memory by spilling/replaying large interleaved transactions. Honor durable slot restart and acknowledgment positions; output need not be exactly once across client disconnect. Do not equate slot feedback with permission to discard inputs for an older still-open transaction. Protocol streaming, if negotiated, must preserve commit/abort semantics.

## Logical subscriptions

Support both directions independently between VEDB and PostgreSQL 18
using pgoutput. A VEDB subscription consumes a publisher's changes into
one local database. Support subscription creation, alteration, initial
copy, catch-up, disable, resume and drop. Preserve source transaction
boundaries and durably associate subscriber progress with applied changes.
Acknowledge progress only after durable application. Fence the old apply
worker on promotion. Keep remote positions distinct from local Raft indexes.
The two directions do not imply automatic multi-writer conflict resolution.

Run PostgreSQL to VEDB and VEDB to PostgreSQL with concurrent writes
during copy, multi-table commits, aborts, replica identity changes and
disconnects around durable apply and feedback. Fail over VEDB in each
role and verify complete transactions without duplicate effects. Check
permissions, slot cleanup and visible errors before resuming.

## Alternatives

Pure physical decoding avoids extra logging but makes row reconstruction depend on page format, historical schema and retained old images. A separate logical journal isolates consumers but needs atomic coordination with physical commit and independent recovery. Capturing decoder inputs in the shared log adds mutation CPU, replication and archive bytes, especially for FULL replica identity, even when a consumer is idle.

## Review gate

For the separate change capture regression check, use unmodified Debezium and interleave transactions including large values, key changes, savepoint rollback and DDL with a lagging slot. Promote and resume after cleanup of old heap versions. Compare logical events against PG18, reject incomplete histories, and measure WAL bytes, commit p99, decoder spill and retention under stalled consumption.

## References

- <https://www.postgresql.org/docs/18/logicaldecoding-explanation.html>
- <https://www.postgresql.org/docs/18/runtime-config-wal.html#GUC-WAL-LEVEL>
- <https://dev.mysql.com/doc/refman/8.4/en/binary-log-formats.html>
