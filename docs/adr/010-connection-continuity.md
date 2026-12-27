# ADR 010: Connection continuity

Status: Accepted · Area: Availability

## Question

What survives leader loss?

## Recommendation and rationale

Expose a role-aware endpoint; terminate affected sessions and let drivers reconnect. Mark ambiguous commits as unknown, never silently replay arbitrary SQL.

## Alternatives not recommended now

Migrating session state includes temp objects and locks; transparent retries can repeat external effects.

## Review gate

Exercise two failovers: discard a pending entry before quorum commitment; then drop the reply after durable commitment. In both tests the client observes connection loss. Reconnect to the primary and verify that the first transaction is absent and the second is present exactly once, with no server-side replay.

## References

- <https://www.postgresql.org/docs/18/protocol.html>
- <https://www.mongodb.com/docs/manual/core/replica-set-elections/>
