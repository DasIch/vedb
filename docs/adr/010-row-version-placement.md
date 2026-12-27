# ADR 010: Row version placement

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

## Accepted amendment: stable handles across relocation

Use a home heap slot as the stable anchor, identified by relation incarnation, page, slot and allocation generation. Initially keep the row there. If it outgrows its page after attribute overflow is applied, convert the home slot to a direct forwarding pointer. Subsequent moves update that anchor instead of chaining pointers. Secondary indexes continue to name the home handle. Make moves atomic for concurrent readers and redo/undo; pin or validate the target during traversal. Scan each logical row exactly once, including when its payload is off-page.

Reclaim the home slot only after snapshot, undo and index dependencies permit reuse. Generations detect stale aliases; they do not justify early reclamation. Preserve uniqueness across page recycling, truncate/recreate, recovery and generation overflow. Tradeoffs: an extra page access for moved rows and pinned, possibly sparse home pages versus a separate logical-ID directory or rewriting all referring indexes on relocation.

Gate: force repeated moves under an indexed scan, change a key, delete and reuse the slot after releasing an old snapshot. Crash at anchor/target transitions; verify no missing, duplicate or wrong-row results after replay. Measure moved-row lookup p99, retained sparse-page space and on-disk index bytes per handle.
