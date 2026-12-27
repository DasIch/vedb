# ADR 031: Archive-replay base backup builder

Status: Accepted · Area: Operations

## Decision

Produce recurring full base backups with a dedicated offline worker. It serves no SQL, holds no Raft membership and is outside the commit path. Start with a verified base A (initially a verified seed, or a reproducible bootstrap image with complete history). Use production recovery code to replay the same history’s verified, contiguous archived redo through a complete Raft entry at applied position B. Stop replay, flush and checkpoint the builder's frozen state; include all pages, indexes, catalog, undo, transaction outcomes, format and replay coordinates necessary to resume strictly after B. Preserve open transactions: this is a resumable checkpoint, not PITR finalization, promotion or creation of a new history.

Publish a new independent full base using ADR 020's checksummed manifest-last protocol. A gap or identity mismatch prevents advancing across it. Retain the source chain until independent verification succeeds and retention permits deletion. Budget builder storage and monitor archive lag separately from base age: slow builds lengthen restores even when the archive is current. Raft snapshot installation is distinct from PITR. A replica missing compacted history may depend on object storage for bootstrap; availability of peer-only full-state transfer is not required.

## Alternatives and costs

Pausing a serving replica delays its replay for the copy duration. Pinning pages or using copy-on-write adds foreground bookkeeping, space pressure or volume-driver dependencies. Fuzzy live copies need backup-specific recovery rules. Offline replay instead spends dedicated compute, disk and full-upload bandwidth; it cannot advance without an initial seed and complete archived history since the selected base.

## Review gate

Build at B with a transaction spanning B. Discard local builder state, deny access to A and all WAL through B, then restore from B and subsequent WAL alone. End recovery before and after the transaction commit; verify absence versus complete visibility, including indexes. Test archive gaps, interrupted builds and manifest publication, and compare restore time against the target under sustained write load.

## References

- <https://www.postgresql.org/docs/18/warm-standby.html>
- <https://github.com/neondatabase/neon/blob/main/docs/pageserver-storage.md>
- <https://docs.percona.com/percona-xtrabackup/8.4/prepare-incremental-backup.html>
