# ADR 007: Commit acknowledgment policy

Status: Accepted · Area: Availability

## Decision and rationale

Use one commit contract: return SQL `COMMIT` success after the transaction's commit record belongs to the durably committed Raft prefix and the leader has applied the transaction locally. In the three-voter group of ADR 006, the leader and either follower must persist the relevant log prefix. Advance the commit index according to Raft's current-term rule. This keeps acknowledged transactions recoverable across automatic promotion and makes them visible to subsequent transactions on the leader under the applicable isolation rules.

Archive committed WAL asynchronously. Report the latest position restorable from a retained base backup and contiguous archived WAL. This position defines disaster recovery after loss of the cluster; the Raft commit index defines durability across ordinary failover.

## Alternatives considered

- Local WAL acknowledgment reduces latency but exposes acknowledged writes to loss on promotion.
- Uploading a minority-held suffix preserves bytes but cannot select an authoritative Raft history.
- Waiting for quorum plus archive improves disaster recovery at the cost of coupling SQL commit availability to object storage.
- Waiting for every voter adds copies but puts the slowest voter on the commit path. Prefer batching and pipelining to improve throughput while preserving the quorum contract.

## Review gate

Use deterministic simulation to crash and partition nodes around persist, commit, apply and reply. Verify acknowledged transactions survive switchover and failover, and that loss of quorum prevents fresh commits. Treat a lost reply as an unknown outcome and check atomic visibility. Stall archive uploads and check that, with local WAL capacity available, SQL commits proceed while the restorable frontier lags. Compare throughput, p50/p99 commit latency and write outage duration against async and strict quorum Patroni under equivalent workloads, including a slow follower and leader loss.

## References

- <https://raft.github.io/raft.pdf>
- <https://patroni.readthedocs.io/en/latest/replication_modes.html>
- <https://www.postgresql.org/docs/18/wal-intro.html>
