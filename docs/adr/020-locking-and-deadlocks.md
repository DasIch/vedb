# ADR 020: Locking and deadlocks

Status: Accepted · Area: Transactions

## Question

How do conflicting operations wait?

## Recommendation and rationale

Use transaction-owned row write locks and schema locks; detect cycles in a wait-for graph and abort one victim. Ordinary reads use MVCC. Match PostgreSQL 18’s observable row- and table-lock conflict matrices and report deadlock_detected (40P01) for a detected deadlock. Internal lock representation, detector scheduling and victim selection are implementation choices.

## Alternatives not recommended now

Timeout-only deadlock handling stalls progress; optimistic-only validation wastes work under contention.

## Review gate

Generate compatible and conflicting lock requests across sessions; verify both progress and required waits against PostgreSQL 18. Include KEY SHARE versus non-key updates and deletes. Reverse lock order to create cycles; verify 40P01, rollback, cancellation and lock release.

## References

- <https://www.postgresql.org/docs/18/explicit-locking.html>
- <https://www.postgresql.org/docs/18/mvcc.html>
