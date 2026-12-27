# ADR 008: Scaling boundary

Status: Accepted · Area: Availability

## Question

Is sharding part of v1?

## Recommendation and rationale

Scale reads with replicas and support local range partition pruning; keep transactions inside one consensus group. Surface the single-leader limit explicitly.

## Alternatives not recommended now

Transparent sharding needs distributed joins, routing and atomic cross-group writes; using partitions as independent databases breaks constraints.

## Review gate

Measure leader write saturation with replica reads enabled. Compare range-boundary pruning, atomic cross-partition row moves, and partitioned-table uniqueness rules against PostgreSQL 18.

## References

- <https://www.postgresql.org/docs/18/ddl-partitioning.html>
- <https://research.google/pubs/spanner-googles-globally-distributed-database/>
