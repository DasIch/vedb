# ADR 009: Read routing

Status: Accepted · Area: Availability

## Decision

Let application owners choose consistency by connection target. Follow the Zalando Postgres Operator’s client-facing convention: publish two Kubernetes ClusterIP Services by default, `<cluster>` for the elected primary and `<cluster>-repl` for read-only replica connections. Select replica backends by cluster and replica-role labels; reconcile the primary endpoint against Raft leadership. Distribute new replica connections across SQL-ready followers; keep each session on its selected member. Applications can use separate pools for transactional work and lag-tolerant reads.

At the primary, confirm leadership through a quorum read barrier and wait for application through the confirmed position before acquiring a new snapshot. On a replica, acquire the snapshot from the locally applied committed prefix. Replication lag is expected: replica queries may miss successful primary commits, and reconnecting to another replica may move the observed state backwards. A replica can serve a consistent snapshot while disconnected from the primary. Expose the local applied log position. On both paths preserve the snapshot lifetime of the requested isolation level.

Use a distinct backend listener for the replica Service so the server can enforce read-only sessions throughout their lifetime, including after promotion or stale endpoint routing. Both Services can expose the usual SQL port to clients. Keep endpoint contracts distinct during routing transitions: a stale primary route must fail fresh snapshot acquisition or reconnect; a read-only route with no eligible replica is unavailable.

## Alternatives considered

Primary-only reads concentrate load on the write path. Automatically splitting SELECTs across replicas can change transaction visibility and break read-after-write expectations. Waiting for every replica read to catch up couples read availability and latency to the primary.

## Review gate

Pause replay on one replica, commit on the primary and query both endpoints through libpq. Verify fresh primary snapshots see the commit and the lagging replica can still return a transactionally consistent older snapshot. Check replica sessions reject writes across promotion, repeatable-read snapshots remain stable while replay advances, and a partitioned former leader cannot serve stale data as fresh through the primary endpoint.

## References

- <https://www.postgresql.org/docs/18/hot-standby.html>
- <https://etcd.io/docs/v3.5/learning/api_guarantees/>
- [Zalando Postgres Operator Service naming and routing (`serviceName`, `generateService`)](https://github.com/zalando/postgres-operator/blob/master/pkg/cluster/k8sres.go)
