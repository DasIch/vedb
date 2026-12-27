# ADR 023: Schema evolution

Status: Accepted · Area: Transactions

## Question

How disruptive may DDL be?

## Recommendation and rationale

Use transactional catalog versions and blocking transactional rewrites. Match PostgreSQL 18 per-operation ALTER TABLE lock modes. Distinguish lock strength from the need for a physical rewrite: adding a column with a constant default can be metadata-only. Honor configured lock_timeout (default 0, disabled) and report blockers.

## Alternatives not recommended now

Online dual-write/backfill reduces downtime but requires version transitions and validation; nontransactional DDL complicates recovery.

## Review gate

Test concurrent readers and writers across metadata-only and rewriting ALTER operations, including commit, rollback and configured lock timeout. Kill the leader during ALTER and verify the resulting schema and rows are wholly old or wholly new.

## References

- <https://www.cockroachlabs.com/docs/stable/online-schema-changes>
- <https://www.postgresql.org/docs/18/explicit-locking.html>
- <https://www.postgresql.org/docs/18/sql-altertable.html>
