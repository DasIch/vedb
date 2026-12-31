# Three VEDB voters on Kubernetes

This example uses one dedicated namespace and the cluster name `vedb`.
It supports a new cluster retaining its complete Raft log. A cluster seeded
from a backup or missing a log prefix needs snapshot installation before
it can replace an empty volume.

## Prepare

Use three nodes in three zones within one region, IPv4, a CSI default
StorageClass with delayed binding, POSIX semantics and ReadWriteOncePod
support, and a Kubernetes version supporting minDomains. Reserve 10 GiB
per volume and verify the [admission limits](../../docs/server.md#memory-and-disk-limits)
against the workload. Restrict peer traffic on TCP 5600 to the three Pods
and SQL traffic on 5432 and 5433 to the router and authorized clients.

This example uses a builder with 6 GiB of RAM. Build at a recorded Git
revision from a clean repository root. The build
pins both base image digests, signed Debian snapshots and Cargo.lock.
Update the snapshots and base digests together for security updates.
Publish once to your registry, then
replace both `localhost/vedb:issue64` references with that image by digest.

```sh
cd deploy/kubernetes
podman build --ignorefile ignore -f Containerfile -t localhost/vedb:issue64 ../..
```

Choose a fresh nonzero cluster ID and change the example 71023 in
`cluster.yaml`. Keep the initial full IDs 1, 2 and 3. Prepare these Secrets
in the dedicated namespace. Keep private keys and passwords outside Git.

* Create one Secret per ordinal (`vedb-0`, `vedb-1`, `vedb-2`) with files
  `peer-ca.pem`, `peer.pem`, `peer.key`, `sql.pem` and `sql.key`. Use the
  [peer CA and certificate names](../../docs/cluster.md#run-on-separate-hosts)
  for that full member ID. Each Pod mounts only its own subdirectory.
  Use a separate SQL CA. Each SQL leaf must cover both `vedb` and
  `vedb-repl` plus any longer names used by clients.
* Create the **immutable** Secret `vedb-registry` with key `roles` in the
  [SQL login registry format](../../docs/server.md#create-the-login-registry). Include
  an independent login named `router`. Currently all logins have full SQL
  privileges. Protect the router like a database administrator. Never rely
  on eventual Secret projection for revocation. To change the registry,
  fence SQL access, create a new immutable Secret, update its reference,
  restart all members with the new registry and verify revocation before
  reopening access. Follow the SQL rotation guidance for existing sessions.
* Create `vedb-router` with `ca.pem` for SQL and `password` containing the
  router password without a newline. Only the routing Deployment needs API
  credentials. Its Role allows reading and patching the three named Pods.
  Kubernetes RBAC cannot limit that patch permission to one label.

## Bootstrap once

Set kubectl's namespace to the dedicated namespace. Create the Services
**before** the StatefulSet. The headless Service publishes Pod DNS names
before readiness. Each ordinal also has a permanent peer Service. Its
ClusterIP from Kubernetes Service links is the persisted Raft address.
`VEDB_RAFT_HOST` binds the current Pod IP with peer mTLS enabled. Never
delete or renumber the slot Services while retaining volumes. A change
breaks the journal's address check.

```sh
kubectl apply -f services.yaml
kubectl apply -f cluster.yaml
kubectl apply -f router.yaml
kubectl get pods -o wide
kubectl get pvc
```

Verify three separate zones, distinct new claims and the waiting message
in each voter log. On **the first launch of this new cluster only**, issue
one authorization per empty volume, substituting your cluster ID.

```sh
for i in 0 1 2; do
  kubectl exec "vedb-$i" -- touch "/data/db/initialize-71023-$((i+1))"
done
kubectl get pods -L vedb.org/route
kubectl get endpointslices
```

The entrypoint consumes each file before exec. Only the original IDs set
`VEDB_BOOTSTRAP=1` on first launch. Restarts reuse the durable member file.
If a first launch is interrupted, check the volume and logs. Never grant
an original ID again if it might have voted and lost its data.

## Routing and verification

Readiness means the SQL listener is up. Wait separately for one primary
and two replicas. Each reconciliation probes the three primary listeners
directly by Pod IP using libpq, TLS hostname verification and channel
binding. A successful `SHOW vedb_applied_index` commits a fresh barrier,
so even idle checks grow WAL. With exactly one successful primary the
router tests the other Pods' replica listeners against that applied index,
allowing one retry for commit propagation. Only caught-up followers get
the replica label. Without a unique primary both selectors drain. The
controller sleeps five seconds between passes. API errors, probe timeouts,
controller outages and endpoint propagation can leave stale routes.
Raft and the receiving listener always decide admission and statement
safety. Replica reads may lag again immediately after sampling. Archive
progress has no bearing on either route.

From an authorized client in the namespace, configure PGUSER, a password
file, PGSSLROOTCERT, PGSSLMODE=verify-full and PGCHANNELBINDING=require.
Check that a committed row appears on both Services and that a replica
insert fails with 25006.

```sh
psql -h vedb -d postgres -c 'CREATE TABLE checkroute(v int)' -c 'INSERT INTO checkroute VALUES(42)'
psql -h vedb-repl -d postgres -c 'SELECT * FROM checkroute' -c 'INSERT INTO checkroute VALUES(43)'
```

For a disposable drill, add `VEDB_TEST_PAUSE_APPLY_FILE=/data/db/pause`
to the Pod template before startup. Touch that file on both followers,
commit another row and watch the replica EndpointSlices drain. Delete
the pause files promptly, then check replay and reconnection. Stop the
router temporarily to delay label changes, hold one session through each
Service and [transfer leadership](../../docs/cluster.md#move-leadership-for-maintenance)
to a caught-up replica. For example, on leader Pod 0 targeting member 2:

```sh
kubectl scale deployment/vedb-router --replicas=0
kubectl wait --for=delete pod -l app=vedb-router --timeout=90s
kubectl exec vedb-0 -- vedb transfer-leadership /data/db 2
```

Verify a fresh query on the former primary fails and replica sessions
still reject writes. Restart routing with
`kubectl scale deployment/vedb-router --replicas=1`. After reconciliation
verify fresh primary queries and restart one Pod with its retained claim.
Repeat the read after catch-up. Do not retry an ambiguous commit blindly.

## Replace or retire

For a lost volume, first fence the old process and volume permanently.
Verify both survivors have complete history and quorum. Plan a maintenance
window. Keep all three slots. For example, to replace ordinal 1, choose
fresh unused member 5 (same slot modulo three). Issue its new certificate,
update the `vedb-1` Secret and change `ID_1` to `"5"` in the template.
Apply the template. OnDelete leaves existing Pods unchanged. Recreate
survivor Pods one at a time with their intact claims and updated peer
list. Wait for quorum. Bring up ordinal 1 with a new empty claim of the
same name using your CSI recovery procedure. Check the waiting message
and authorize **only** the new ID:

```sh
kubectl exec vedb-1 -- touch /data/db/initialize-71023-5
```

The learner catches up, then joint consensus removes the old ID and
promotes the new one. Check its member file, successful routed SQL probes
and row visibility before any further disruption. An interrupted learner
must resume with its own volume. A second loss requires another fresh ID.

Remove a departing voter through Raft **before** reducing replicas. This
server supports one-for-one replacement only. Leave the StatefulSet at
three. Neither scaling it down nor deleting a PVC removes a vote. On loss
of a majority recover intact voters or use a verified backup and a fresh,
separately fenced cluster. For rollback retain Services and claims, stop
the router and revert the image one member at a time. Older binaries
without the bind override require equivalent network plumbing.

## Local checks

Run `kubeconform -strict -summary *.yaml` and `python3 -B test.py` with
PyYAML here. From the repository root build VEDB and run
`python -m pytest tests/diff_routes.py` with the visibility suite prerequisites.
That drill uses a simulated Pod API and three real authenticated voter
processes. It exercises paused replay, delayed labels, transfer, restart
and learner replacement. It cannot validate scheduling, CSI or kube-proxy.

For a disposable cluster, [replay simulator histories during failures](histories.md).
