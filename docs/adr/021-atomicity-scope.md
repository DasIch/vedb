# ADR 021: Atomicity scope

Status: Accepted · Area: Transactions

## Question

Support prepared transactions?

## Recommendation and rationale

Support local atomic transactions and savepoints via undo markers. Defer externally prepared transactions: orphaned participants retain locks across leadership changes.

## Alternatives not recommended now

Best-effort prepared state in RAM breaks XA; durable 2PC is feasible but adds operator recovery surface.

## Review gate

Roll back nested savepoints across unique violations; check that prior writes survive rollback to the savepoint and subsequent writes can commit. Reject PREPARE TRANSACTION explicitly and verify that no prepared state or locks remain after rollback.

## References

- <https://www.postgresql.org/docs/18/two-phase.html>
- <https://www.postgresql.org/docs/18/transaction-iso.html>
