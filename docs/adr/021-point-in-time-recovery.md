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

## Accepted amendment: proof of time coverage on idle histories

Derive inclusive UTC coverage from the verified contiguous archive, not uploader time. An archived SQL commit stamped strictly later than T proves the prefix contains all commits through T by monotonicity. When idle, periodically commit a small time-fence record through Raft and ensure it is archived within the configured freshness budget (seal a partial segment if necessary). A fence at F closes times through F inclusively: subsequent SQL commit times must be strictly greater than F. Serialize timestamp assignment with log ordering and carry the floor across terms; a newly elected leader must establish the authoritative prefix before assigning times. Never advertise coverage until the fence and its predecessors are verified in the correct archive history. Timestamps are engine-assigned UTC labels, not proof of clock accuracy.

Test two commits tied at T, then silence, stalled uploads, loss of quorum, and promotion to a node with a clock behind T. Verify a commit at T alone does not close T; an archived fence at T does, and no later commit can tie it. On an unverified target return the latest proven coverage without silently restoring to it. Measure idle log growth, object PUTs and coverage lag; coalesce or omit idle fences when a later archived commit already proves the required coverage.
