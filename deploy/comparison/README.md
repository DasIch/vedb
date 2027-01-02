# Single-leader comparison

For independent failure domains, use the [pre-provisioned driver](#pre-provisioned-members).

## Local comparison

Run the same libpq workload on three loopback VEDB voters, PostgreSQL 18
under asynchronous Patroni and PostgreSQL 18 under strict quorum Patroni.
This exercise checks the workload, outage measurement and recovery audit
on a single machine. It cannot characterize three independent failure
domains, Kubernetes routing, production storage or sustained saturation.

Use a dedicated local test account with PostgreSQL 18 tools, OpenSSL,
Python 3.13 and the [worktree prerequisites](../../docs/environment.md).
The driver creates temporary credentials and databases, listens on loopback,
signals its own test processes and deletes the temporary cluster on exit.
Run on a trusted host. Local VEDB SQL and the Patroni API have no access
controls. Keep other benchmarks idle, including the volume comparison.

```sh
./scripts/doctor --bootstrap --check visibility
python3.13 -m venv .venv/patroni
export PATH="$PWD/.venv/patroni/bin:$PATH"
python -m pip install 'patroni[raft,psycopg3]==5.0.0' 'psycopg[binary]>=3.2,<4'
bash deploy/comparison/matrix.sh > comparison.jsonl
```

The embedded Raft DCS needs Python mmap resize support. For each Patroni
cell the driver checks both streaming standbys' sync states before admitting
traffic. Both modes use fsync and synchronous_commit on. Strict mode uses
[synchronous_mode quorum](https://patroni.readthedocs.io/en/latest/replication_modes.html),
strict mode enabled and one synchronous replica. VEDB uses debug builds
with persisted secondary index activation on all three voters. Check that
each member logs the applied secondary index format.

The matrix tests 1, 2 and 4 writers, first without replica reads and then
with one reader. Each three-second baseline starts with new tables in the
same cluster for that mode. Each fault gets a fresh cluster. To repeat a
longer cell, run e.g.

```sh
python deploy/comparison/local.py quorum --writers 2 --readers 1 --fault leader --seconds 60
```

A writer repeatedly updates its own account and inserts a unique receipt
in the same transaction. The first integer field is indexed in both
tables. A reader looks up accounts on a replica. The driver never retries
an uncertain ticket. It records errors from lost connections separately
and fails on unexpected SQL errors. After draining workers, it compares
a full scan with an indexed range predicate for both tables, checks every
acknowledged ticket and requires exactly one account per writer with its
last surviving ticket. Lost acknowledgments fail VEDB and strict quorum
runs. Async runs list lost tickets explicitly. Surviving unacknowledged
tickets are reported separately. Range equality checks observable lookup
results. It does not instrument physical execution plans.

## Faults and observations

* **slow** stops one follower for two seconds. **quorum** stops both for
  two seconds. The target is a VEDB process or PostgreSQL WAL receiver.
  Patroni's DCS remains available. Compare acknowledgments inside each
  interval. In-flight replies can cross the stop boundary.
* **leader** kills the primary voter, or kills its Patroni supervisor and
  immediately stops PostgreSQL. Reconnect to the surviving promoted
  member and verify the original data without copying or conversion.
  The client rediscovers the primary by probing the remaining members.
  If the reader's original replica becomes primary, an existing socket can
  keep serving reads there. The driver discards that cell. Rerun it with
  two writers, one reader, 48 seconds and the leader fault.
* **archive** stalls the dedicated AWS Emulator on loopback for three
  seconds with ordinary WAL headroom. Sample the primary's applied index
  after the pause and before resume. Archive progress cannot exceed the
  first sample during the pause. Require SQL acknowledgments, an advancing
  applied index and a verified archive position covering the second sample
  after resume. This is a separate VEDB durability check under ADR 005.

```sh
export CONTAINER_ENGINE=podman
./scripts/doctor --check archive
bash tests/archive.sh python deploy/comparison/local.py vedb --writers 2 --readers 1 --seconds 12 --fault archive
```

Each JSON line gives completions per wall second and nearest-rank p50 and
p99 milliseconds from sending COMMIT to receiving its acknowledgment.
Throughput includes outages, connection setup and retries. The latency
sample excludes failed calls. In-flight operations finishing after the
window count only in the audit. Missing seconds in commits_per_second
mean zero. For leader loss, fault_to_ack_s begins at confirmed stop and
ack_gap_s spans the last acknowledgment before that stop and the first
afterward. Both include client rediscovery. For the other faults these
values describe the onset of the stall. Inspect the full interval and
acks_during_injection to distinguish a stall from continued operation.

## Smoke measurements

One run on an Apple M1 Pro running macOS arm64 with Python 3.13,
PostgreSQL 18.7 and VEDB debug at f62999b. The driver used loopback SQL,
shared CPU and storage and competed with other worktree builds. These
short samples exercise the matrix. Differences in builds, concurrent
work, local fsync behavior and very small VEDB samples make them unsuitable
for ranking engines or setting capacity targets. The latency columns are
milliseconds. W/R gives writer and replica reader counts. Gap gives
seconds between acknowledgments across fault onset.

| Mode | Fault | W/R | Writes/s | Reads/s | p50 | p99 | Gap | Acks during fault | Audited acks |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| vedb | baseline | 1/0 | 2.33 | 0.00 | 84.076 | 109.986 | — | — | 8 |
| vedb | baseline | 2/0 | 2.33 | 0.00 | 198.458 | 221.310 | — | — | 9 |
| vedb | baseline | 4/0 | 2.67 | 0.00 | 317.343 | 327.154 | — | — | 12 |
| vedb | baseline | 1/1 | 3.67 | 1697.67 | 66.726 | 106.719 | — | — | 12 |
| vedb | baseline | 2/1 | 3.33 | 1324.33 | 133.123 | 149.647 | — | — | 12 |
| vedb | baseline | 4/1 | 2.67 | 1266.00 | 282.261 | 313.021 | — | — | 12 |
| vedb | slow | 2/1 | 2.78 | 1253.22 | 168.698 | 432.701 | 0.34093 | 6 | 27 |
| vedb | quorum | 2/1 | 1.33 | 328.00 | 177.728 | 364.066 | 4.24627 | 0 | 14 |
| vedb | leader | 2/1 | 2.38 | 1188.67 | 181.122 | 376.149 | 2.82604 | 0 | 116 |
| async | baseline | 1/0 | 2169.00 | 0.00 | 0.084 | 1.109 | — | — | 6508 |
| async | baseline | 2/0 | 3012.67 | 0.00 | 0.129 | 1.858 | — | — | 9040 |
| async | baseline | 4/0 | 3398.67 | 0.00 | 0.226 | 3.005 | — | — | 10200 |
| async | baseline | 1/1 | 1881.67 | 6965.67 | 0.108 | 1.111 | — | — | 5646 |
| async | baseline | 2/1 | 2828.00 | 6275.67 | 0.148 | 1.232 | — | — | 8486 |
| async | baseline | 4/1 | 3785.00 | 3865.00 | 0.233 | 1.515 | — | — | 11359 |
| async | slow | 2/1 | 3658.67 | 8375.44 | 0.143 | 0.630 | 0.00023 | 8271 | 32930 |
| async | quorum | 2/1 | 3354.33 | 7876.78 | 0.136 | 1.126 | 0.00026 | 9244 | 30191 |
| async | leader | 2/1 | 2383.48 | 13973.00 | 0.128 | 0.687 | 18.98751 | 0 | 114409 |
| quorum | baseline | 1/0 | 3353.67 | 0.00 | 0.164 | 0.373 | — | — | 10062 |
| quorum | baseline | 2/0 | 4802.67 | 0.00 | 0.222 | 0.515 | — | — | 14410 |
| quorum | baseline | 4/0 | 4842.67 | 0.00 | 0.354 | 0.992 | — | — | 14532 |
| quorum | baseline | 1/1 | 1751.33 | 9850.67 | 0.247 | 1.388 | — | — | 5255 |
| quorum | baseline | 2/1 | 2468.33 | 4645.67 | 0.288 | 2.901 | — | — | 7407 |
| quorum | baseline | 4/1 | 3059.33 | 2605.00 | 0.410 | 3.112 | — | — | 9182 |
| quorum | slow | 2/1 | 1993.11 | 3419.22 | 0.314 | 3.135 | 0.00014 | 4195 | 17940 |
| quorum | quorum | 2/1 | 2244.44 | 11711.22 | 0.287 | 1.247 | 0.00047 | 2 | 20202 |
| quorum | leader | 2/1 | 1874.98 | 15586.15 | 0.244 | 1.270 | 20.34899 | 0 | 90001 |
| vedb | archive | 2/1 | 3.00 | 1095.67 | 155.933 | 242.491 | 0.60269 | 10 | 38 |

Across the 27 matrix cells the audit found all 417,982 acknowledged
receipts and one unacknowledged receipt (strict quorum ticket 47236,
during leader loss). All three promoted replicas agreed with their heap
scans. First acknowledgments after confirmed stop took 2.42 seconds for
VEDB, 18.82 seconds for async and 20.20 seconds for strict quorum. The
local VEDB writer sweep barely changed throughput without replica reads
while p99 tripled. With replica reads, four writers completed fewer
writes per second than one. This suggests contention within this sample.
Repetitions on independently placed voters are required to locate a
sustained saturation point.

With both followers paused, VEDB acknowledged no writes. Strict Patroni
returned two replies near the stop boundary, then zero during the entire
fourth-to-fifth second. Async Patroni continued to acknowledge writes.
Async mode can lose acknowledged writes even though this run lost none.

In the separate AWS Emulator cell the applied index advanced from 127 to
206 and ten writes were acknowledged during the pause. The verified
archive position reached 321 after resume. All 38 receipts survived.

## Pre-provisioned members

Run one cell per fresh, disposable three-member deployment. The driver
creates `accounts` and `receipts` and leaves them for inspection. Use a
dedicated test login and database with no application data. Reserve a
fourth host for the client. Keep other faults, builds and storage
benchmarks off these machines. Match CPU, memory, volumes, network
distance, build profiles and client placement across runs. Save this
inventory, server revisions, placement evidence, deployment settings,
controller logs, JSON output and exit status with every sample.

Use the same VEDB index activation and Patroni settings as the local
comparison. Confirm three separate failure domains and inspect the
Patroni DCS settings before each run. SQL checks both streaming
followers' sync states, fsync and synchronous_commit. It cannot certify
strict mode or independent placement.

For PostgreSQL 18, give the dedicated login `USAGE` and `CREATE` on
the target schema in the fresh disposable database. Put that schema
first in the login's search path. The login also needs `pg_read_all_stats`
or equivalent visibility into both WAL senders' `state` and `sync_state`
in `pg_stat_replication`. Hidden values can cause a misleading
`replication mode mismatch` even when both followers are streaming.
Check those columns as the benchmark login before running the cell.

On the client, install the [test packages](../../tests/requirements.txt).
Set `PGSERVICEFILE` to a private libpq service file. For prefix `trial`,
define `trial-1`, `trial-2` and `trial-3` for direct SQL connections
to individual members. For VEDB also define `trial-1-repl`,
`trial-2-repl` and `trial-3-repl` for their replica listeners. Use
one fixed host per service, no load balancers or role filters. Specify
the database, login, TLS verification and trusted CA in each section.
Keep passwords in a private passfile. Example section for one member

```ini
[trial-1]
host=voter1.test.example
port=5432
dbname=postgres
user=bench
sslmode=verify-full
sslrootcert=/etc/bench/ca.pem
```

From the repository root, run a baseline cell with

```sh
python -m deploy.comparison.placed vedb --disposable trial \
  --writers 2 --readers 1 --seconds 120
```

Repeat for `async` and `quorum`. Sweep 1, 2, 4 and 8 writers with 0
and 1 replica readers. Extend the sweep until throughput plateaus or
falls while commit latency increases. Repeat each point at least three
times, report the range and check per-second counts for sustained load.
For each mode run separate fault cells at the same chosen writer and
reader counts. Use the same duration, leaving enough time for promotion
and renewed writes. For example, on a fresh deployment

```sh
python -m deploy.comparison.placed quorum --disposable trial \
  --writers 2 --readers 1 --seconds 120 --fault leader \
  --controller /opt/bench/control
```

### Fault controller

Supply a trusted executable specific to the test deployment. The driver
invokes it directly with `PREFIX MODE FAULT ACTION MEMBER...`. Map the
prefix and member numbers to the exact disposable hosts in the service
file. Reject unknown deployments and modes. Confirm the intended roles
before disrupting any member. Return zero only after verifying the
action, within 15 seconds. Write diagnostics to stderr. Keep an
independent watchdog for paused targets in case the client dies.

| Fault | Action and target | Required behavior |
|---|---|---|
| slow | pause / resume, last follower | Suspend and restore the VEDB voter or PostgreSQL WAL receiver. Keep the DCS available. |
| quorum | pause / resume, both followers | Apply the same action to both. |
| leader | fence, original primary | Stop and fence the primary, including its Patroni supervisor. Keep it down through the audit. |
| archive | pause / resume, leader ID | Suspend and restore the dedicated AWS Emulator serving that VEDB deployment. Leave the voter running. |
| archive | frontier, leader ID | Print the verified contiguous archive position as a decimal integer using the deployment's archive-position command. |

Pause and resume must be idempotent. The client requests resume after
five seconds and also attempts it if pause fails or times out. Fencing
is permanent for that cell. Rebuild the deployment before reuse.
Discovery after fencing uses only the survivors. The driver reconnects
and audits on the new primary. It rejects a promoted reader, missing
write recovery within the window, missing replica traffic when requested
and lost acknowledged receipts outside async mode. For archive cells,
require advancing applied indexes and acknowledgments during the stall
and verify archive catch-up afterward. Compare with quorum cells using
the same fault timing. Inspect controller timestamps for in-flight
replies and delays between the controller and the database.

The local results above do not establish independently placed saturation
or outage bounds. Those measurements require the deployment and its
fault controller.
