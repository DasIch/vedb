# ADR 020: Base backups

Status: Accepted · Area: Operations

## Question

What constitutes a restorable backup?

## Recommendation and rationale

Publish independent full backups from an immutable checkpoint. For recurring backups, freeze a dedicated archive-replay builder at the chosen position; include undo, catalog, format and replay position. Publish a checksummed manifest last. Budget staging space and cancel an incomplete build rather than publish partial state.

## Alternatives not recommended now

Live file copies can mix epochs; incremental chains reduce bytes but add dependencies and validation complexity.

## Review gate

Keep writes active and interrupt uploads at each publication boundary. Select only complete backups, detect corrupt objects, and restore to a blank host from object storage alone. Verify replay from the recorded position produces the expected committed rows and indexes.

## References

- <https://www.postgresql.org/docs/18/continuous-archiving.html>
- <https://pgbackrest.org/user-guide.html>
