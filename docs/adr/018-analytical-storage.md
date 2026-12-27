# ADR 018: Row-oriented OLTP storage

Status: Accepted · Area: Execution

## Decision and rationale

VEDB is an OLTP database. Store tables in the same row-oriented format on the primary and replicas. This supports point lookups and transactional updates with one physical WAL apply and recovery path. A replica can take over as primary using its existing data. SQL scans and in-memory batch execution operate on this format.

## Alternatives considered

A columnar primary would optimize selective-column scans at the cost of a different update path. Maintaining an analytical copy would require an additional representation with transactionally consistent update, DDL and recovery behavior. Neither serves the OLTP product scope.

## Review gate

Run a mixed point-read and update workload through promotion. Verify acknowledged data and index contents on the promoted replica and measure time to resume transactions without a storage conversion.

## References

- <https://www.postgresql.org/docs/18/storage-page-layout.html>
- <https://research.google/pubs/f1-lightning-htap-as-a-service/>
