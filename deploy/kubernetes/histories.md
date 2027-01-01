# Replay isolation histories on disposable voters

Use a fresh deployment of the [three original voters](README.md) with
member IDs 1, 2 and 3. This drill interrupts the primary, changes the
catalog and retains all rows. Reserve the entire cluster for the run.
Keep saturation and latency measurements in a separate window.

## Scope and bounds

The [register simulator](../../src/database/cluster/tests/schedules/registers.rs)
supplies an ordered pair of READ COMMITTED and REPEATABLE READ histories.
READ UNCOMMITTED aliases READ COMMITTED. SQL SERIALIZABLE still returns
`0A000` on both listeners, which the driver checks. The SSI prototype
does not participate.

Each cell replays 1–16 rounds of 26 statements. The driver validates the
statement sequence and simulator observations before execution, preserves
writer order and substitutes a fresh physical table name. It records new
observations and monotonic invocation and response times. Each round
holds the first COMMIT reply across a peer read. In round one the second
writer flushes COMMIT and disconnects without collecting its reply. The
fault follows immediately, with no guarantee of a particular Raft cut.
The driver never resubmits that write. The simulator packet actions stay
in `simulator_faults` for reproduction. The deployment injects one
external fault in their place.

Two fresh readers check all four keys. The first uses `vedb`. The second
uses `vedb-repl` after that connection reaches a sampled primary applied
index. This tests agreement after catch-up and allows normal replica lag.
The [exact checker](../../tests/history.py) considers both possible
COMMIT outcomes and both orders of the overlapping read. Elle separately
checks transaction dependencies for these disjoint register writers.

Before each register history, one transaction creates a table, inserts
96 rows and rolls back an extra row to a savepoint. The
[split workload](../../src/core/secondary_fixture.rs) moves row 94 from
a duplicate pair into key 9 with a 3000-byte payload. A concurrent reader
must lose that row from its range only at READ COMMITTED. A blocked
update must resume after the blocker rolls back. The driver confirms the
dependency through `vedb_blocking_pids` before releasing it. After the
fault, both listeners must return exactly IDs 92, 93 and 95 for the range
and 18, 19 and 94 for key 9 by both simple and computed predicates.
These small cases use explicit expected multisets outside Elle. Each
round keeps its own observations. For example, `1:vedb-repl:k+0>=46`
records the first replica range scan using the computed predicate.

## Execute the matrix

Use a dedicated in-namespace client Pod with the repository, Python
dependencies from `tests/requirements.txt`, kubectl, GNU timeout and the
[Elle prerequisites](../../docs/testing.md#overlapping-transactions-and-elle).
On headless Linux install Xvfb and xauth. Provide the authenticated SQL
environment from [routing and verification](README.md#routing-and-verification)
and the default in-cluster kubectl configuration. Use no other kubeconfig
or libpq address override. The client needs get, list, watch and delete
access to voter Pods and create access to pods/exec for transfers.
It also needs create, get, list, watch
and delete access to namespace-scoped Chaos Mesh
[PodChaos](https://chaos-mesh.org/docs/simulate-pod-chaos-on-kubernetes/)
and [NetworkChaos](https://chaos-mesh.org/docs/simulate-network-chaos-on-kubernetes/)
experiments. Use a disposable namespace with Chaos Mesh enabled. Do not
grant these permissions to voters or the router.

Run from the repository root with a new prefix and output directory.
Supply the deployed server revision in SERVER_SHA.

```sh
xvfb-run -a timeout -k 30s 45m python tests/kube_history.py \
  tests/fixtures/registers.jsonl target/observations \
  --disposable-namespace "$NAMESPACE" --prefix drill1 --server-build "$SERVER_SHA"
python tests/check_kube_history.py tests/fixtures/registers.jsonl target/observations/observed.jsonl
cat target/observations/elle.log
```

For each isolation level, partition the primary from its two peers, kill
its container, delete its Pod with retained storage and transfer to the
next member, in separate cells. A partition lasts at most 90 seconds.
The driver checks injection and waits for changed leadership during the
partition, increased restart count after container loss, changed Pod UID
after recreation or the requested leader after transfer. Each cell needs
one primary and two replica routes again. A timeout, missing observation,
inconclusive Elle result or failed check fails the run. After interruption
inspect `kubectl get podchaos,networkchaos` and remove any remaining
`vedb-replay-` experiments from this run. Verify routing before retrying.

Publish the output directory including the exact histories, predicate
observations, seed, server revision and Elle log. Expect eight lines in
`observed.jsonl`, one per fault and level. The driver stops at the first
failure. For a register violation compare `failed.json` with
`minimized.json`, which greedily removes redundant reads while retaining
the violation. For a predicate mismatch, `minimized.json` identifies the
first mismatching multiset, its expected values, cell, seed and table prefix.
For Elle failures inspect the reported input line.
Preserve partial logs and label any cells skipped after failure.

The matrix checker runs before Elle and can also recheck archived logs
with the matching simulator input. It requires each fault and level once,
checks the statement schedule, service assignments, held and lost replies,
wakeup flag and all predicate observations, and reruns the register oracle.
It checks recorded observations. Confirm actual fault delivery from the
deployment logs. Older logs without round numbers need a fresh run.

## Reproduce locally

The checked-in pair uses seed 146 and two rounds. To regenerate it with
a new build ID, choose a fresh output file and run the simulator.

```sh
VEDB_BUILD=$(git rev-parse HEAD) VEDB_REGISTER_HISTORY=target/pair.jsonl \
  HEGEL_SEED=146 VEDB_REGISTER_ACTIONS='[24,128,96,30,160,161,162,34,30]' \
  cargo test --locked --lib generated_registers
python -m pytest tests/diff_kube_history.py
python tests/check_kube_history.py tests/fixtures/registers.jsonl \
  target/service-{partition,kill,restart,transfer}.jsonl
(cd tests/elle && clojure -M check.clj ../../target/service-{partition,kill,restart,transfer}.jsonl)
```

The pytest drill needs a built server and the visibility prerequisites.
It uses authenticated loopback voters and a simulated Pod API. It cuts
both directions of encrypted peer traffic, kills the leader process,
restarts all three voters together or invokes a real leadership transfer.
Kubernetes routing, Pod replacement and Chaos Mesh require the live run.
