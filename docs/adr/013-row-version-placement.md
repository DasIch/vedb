# ADR 013: Row version placement

Status: Accepted · Area: Persistence

## Question

Where do previous images live?

## Recommendation and rationale

Prototype current rows in heap slots with undo chains for historical versions. Stable row handles avoid secondary rewrites on unchanged keys; old index entries for changed keys must remain visible until safe to reclaim. Cost: undo random reads and recovery complexity.

## Alternatives not recommended now

PG heap versions are simpler to scan but churn indexes outside HOT; full temporal LSM keys raise compaction costs. HOT mitigates the critique, so benchmark before ratifying.

## Review gate

Compare with PostgreSQL 18 and record its observed HOT rate. Exercise changed and unchanged index keys, off-page relocation and rollback under long snapshots. Check heap and index scans agree before comparing index bytes written and old-snapshot latency.

## References

- <https://www.postgresql.org/docs/18/storage-hot.html>
- <https://dev.mysql.com/doc/refman/8.4/en/innodb-multi-versioning.html>
- <https://www.uber.com/blog/postgres-to-mysql-migration/>
