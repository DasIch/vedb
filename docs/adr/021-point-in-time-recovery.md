# ADR 021: Point-in-time recovery

Status: Accepted · Area: Operations

## Question

How does an operator choose a consistent cut?

## Recommendation and rationale

Restore a verified base then replay a gap-free prefix through a selected commit position. Record monotonically nondecreasing leader-assigned commit times in WAL, including across elections, for inclusive UTC time targets; positions disambiguate ties. An inclusive timestamp target includes all commits tied at that time. Require proof of archive coverage through the target; report an unreachable or unverified target explicitly. Undo open transactions, then bootstrap a fresh cluster identity with a distinct archive history.

## Alternatives not recommended now

Wall-clock filtering of individual rows violates atomicity; rejoining restored nodes to the original quorum risks mixing histories.

## Review gate

Restore immediately before and at a destructive commit with another transaction open across the boundary. Exercise equal timestamps and a backward clock step during leader transfer. Check whole-transaction visibility and that the source cluster and archive remain unchanged.

## References

- <https://www.postgresql.org/docs/18/continuous-archiving.html>
- <https://raft.github.io/raft.pdf>
