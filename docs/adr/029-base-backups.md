# ADR 029: Base backups

Status: Accepted · Area: Operations

## Question

What constitutes a restorable backup?

## Recommendation and rationale

Start with full backups from a pinned, immutable replica checkpoint snapshot; include undo, catalog, format and replay position. Publish a checksummed manifest last. Budget snapshot disk use and cancel rather than starve the cluster.

## Alternatives not recommended now

Live file copies can mix epochs; incremental chains reduce bytes but add dependencies and validation complexity.

## Review gate

Keep writes active and interrupt uploads at each publication boundary. Select only complete backups, detect corrupt objects, and restore to a blank host from object storage alone. Verify replay from the recorded position produces the expected committed rows and indexes.

## References

- <https://www.postgresql.org/docs/18/continuous-archiving.html>
- <https://pgbackrest.org/user-guide.html>
