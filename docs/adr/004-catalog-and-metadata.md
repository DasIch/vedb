# ADR 004: Catalog and metadata

Status: Accepted · Area: Contract

## Question

How should clients discover schema?

## Recommendation and rationale

Use transactional internal catalog rows with stable object IDs and PG-compatible views for supported objects. This separates storage migrations from driver contracts.

## Alternatives not recommended now

Cloning catalog files couples disk formats; information_schema alone misses real driver queries.

## Review gate

Replay representative driver and pg_dump introspection queries through libpq against PostgreSQL 18 and VEDB. Test catalog visibility from two sessions across a transactional rename, covering commit and rollback. Compare object relationships and ID stability within each database.

## References

- <https://www.postgresql.org/docs/18/catalogs.html>
- <https://www.postgresql.org/docs/18/explicit-locking.html>
