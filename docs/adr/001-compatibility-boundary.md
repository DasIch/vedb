# ADR 001: Compatibility boundary

Status: Accepted · Area: Contract

## Question

What does PostgreSQL compatibility mean for an application migrating to VEDB?

## Decision and rationale

An application that works against vanilla PostgreSQL 18 should be able to switch to VEDB by changing its connection target alone. Compatibility covers the client protocol, SQL results, catalog queries and transaction behavior that applications observe. Publish a tested feature matrix for each release so operators can assess migration readiness.

Preserve PostgreSQL defaults and the semantics of each requested isolation level, including snapshot visibility, concurrent writes, savepoints, failed-transaction state and SQLSTATEs. Stronger guarantees, such as greater commit durability, are appropriate defaults when they preserve application behavior. Offer improvements that change observable semantics as explicit opt-ins.

## Alternatives considered

- **Binary compatibility** would also bind page formats and extension ABIs. That would constrain storage and execution choices beyond the application migration contract.
- **Wire compatibility alone** would let clients connect while allowing the same transaction to produce different results. Applications depend on those results for correctness.

## Review gate

Run property-based differential tests through libpq against PostgreSQL 18 and VEDB. Generate transaction command sequences and controlled two-session interleavings for each supported isolation level. Compare statement results, SQLSTATEs and final committed state. For races, check that each observed outcome belongs to the set PostgreSQL permits.

Include properties for READ COMMITTED visibility after an intervening commit, REPEATABLE READ snapshot stability and recovery from a statement error via rollback to a savepoint. Record failing seeds and shrink failures to reproducible traces.

## References

- <https://www.postgresql.org/docs/18/protocol.html>
- <https://www.postgresql.org/docs/18/catalogs.html>
- <https://www.postgresql.org/docs/18/transaction-iso.html>
