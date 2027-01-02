# Test VEDB

Install rustfmt, Clippy, Python 3, OpenSSL and `psql` in addition to the
[build prerequisites](../README.md#quick-start). From the repository root,
set up the Python test environment and run the default checks. For an
isolated checkout use the [worktree diagnostics and bootstrap](environment.md).

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r tests/requirements.txt
./scripts/check
```

| Command | What it runs |
| --- | --- |
| `./scripts/check quality` | Offline tooling tests, formatting and Clippy |
| `./scripts/check test` | Build and psql smoke test, then Rust and election tests in parallel |
| `./scripts/check visibility` | Client cancellation, transaction histories and PostgreSQL comparisons |
| `./scripts/check differential` | Only the independent Python comparisons, after `cargo build --locked` |
| `./scripts/check coverage` | Rust coverage including the archive emulator |
| `./scripts/check pressure` | Containerized resource pressure profiles |
| `./scripts/check mutations` | Focused mutation sample including working changes |
| `./scripts/check all` | Default checks, visibility, coverage and exhaustive changed-code mutations |

For just the Rust suite, run `cargo test --locked`. For a quick end-to-end
check, run `cargo build --locked && bash tests/psql.sh`. The script
deliberately sends an unsupported query and kills its temporary server
to check error recovery and persistence.

See the [PostgreSQL 18 catalog matrix](../tests/catalog/README.md) for the
checked catalog inventory and upstream regression cases.

## Resource pressure

Run `cargo test --locked pressure` for the portable tests. They also run in
the normal Rust suite. A one-byte socket holds a sort or grouped query
mid-row while a competing query requests the same workspace and an unrelated
write must progress. The test cancels or disconnects the reader at fixed
frame boundaries and checks that the next query regains admission. A separate
test exhausts spill credits and retries after the holder releases its runs.

Run the Linux workloads with a running Podman or Docker engine and cgroup v2.
On macOS start the Linux VM first. Allow at least 5 GiB for the initial Rust
build. The runner prefers Podman. Set `VEDB_CONTAINER_ENGINE=docker` to select
Docker. The manual **Resource pressure** GitHub workflow runs the same command
and uploads the log.

```sh
./scripts/check pressure                     # all five profiles
./scripts/check pressure control combined    # selected profiles in order
```

Each profile gets a fresh Linux volume and shares its limits across the
Python driver, PostgreSQL 18 and VEDB. Each run first writes and syncs a
64 MiB file to populate reclaimable cache. The control inherits the engine's
limits. The other profiles cap memory at 128 MiB with no swap (`memory`),
CPU at half a core (`cpu`), reads and writes at 10 MiB/s each (`io`), or
all three (`combined`). The runner checks cgroup settings and verifies
write accounting on the volume before measuring I/O. If discovery fails,
set `VEDB_IO_DEVICE` to the Linux disk backing the engine's volumes.
A missing controller or mismatched device fails the run.

Each spill run sets a node budget of 96 MiB plus 960 KiB. After 48 MiB
for the engine, 8 MiB each for checkpoint staging and recovery, and 32 MiB
for headroom, SQL has 960 KiB. The test checks that a second grouped sort
fails during a blocked merge and succeeds after cancellation. Linux reports
the process peak RSS and the difference between the node budget and that
peak, including during restart. This difference includes unused reservations.
Check the cgroup counters separately for file cache and other processes.

Compare the sort and hash aggregate cancellation, short-write latency, sampled VEDB
RSS, scalar and batch scan throughput, and cgroup counters against the
control on the same host. Timings are observations. SQL results, admission,
cleanup and forward progress are checked on each run. These opt-in workloads
are separate from `./scripts/check all`.

## Compare with PostgreSQL 18

Run as a non-root user with PostgreSQL 18's `initdb`, `pg_ctl` and `psql`
on your PATH. With the virtual environment active, run
`./scripts/check visibility` for the complete comparison and history checks.

The script saves histories in a new `target/histories.*` directory. Set
`VEDB_CANCEL_PYTHON` to select another Python interpreter. To narrow a failure
after building, run one of these commands.

| Command | Checks |
| --- | --- |
| `python -m pytest tests/visibility.py::test_generated_visibility --seed 7` | Two-session visibility for seed 7. Omit the option for all 32 seeds. |
| `python -m pytest tests/diff_expressions.py` | Arithmetic, text, syntax errors, settings and extension rejection. Use `--seed 7` to replay a generated workload. |
| `python -m pytest tests/diff_typed.py --seed 68` | Nullable projections, integer limits, casts, binary and text results and prepared descriptors |
| `python -m pytest tests/diff_joins.py` | PostgreSQL 18 alias keyword parity, inner join multisets, both loop orders, cardinality reports, NULL keys, skew and one-row portal fetches |
| `python -m pytest tests/diff_extended.py` | Bindings, portal fetches and pipeline recovery |
| `python -m pytest tests/diff_access.py` | Authenticated privilege changes on both listeners, prepared revocation, recreation and leadership transfer |
| `python -m pytest tests/diff_catalog.py` | Transactional DDL, stale prepared statements and rename waits |
| `python -m pytest tests/diff_locks.py` | Table locks, waits and deadlocks |
| `python -m pytest tests/diff_overflow.py` | Compare large text and bytea values with PG18 and recover across a process kill with a pinned snapshot and provisional replacement |
| `python -m pytest tests/diff_heap.py` | Rows after a crash with a two-page cache, dirty pages and read latency during scans |
| `VEDB_CANCEL_PYTHON=$(command -v python) cargo test --locked --bin vedb cancel` | Cancellation, rollback and session reuse with a slow client |

After `cargo build --locked`, run `python -m pytest` for all pytest cases.
Use `python -m pytest --collect-only -q` to list case IDs or
`python -m pytest tests/diff_update.py -k ROLLBACK` to select cases.

### Upstream compatibility

[Tracker #309](https://github.com/DasIch/vedb/issues/309) stays open while failures remain.
Install PostgreSQL 18.7 including its server headers, PGXS, pg_regress and
contrib extensions, PL/Perl, PL/Python 3 and PL/Tcl, plus Make and a C compiler. Put that installation's
bin directory first on PATH. Use an unprivileged account on a disposable
test host. The upstream tests execute SQL as a database superuser, compile
the PostgreSQL regression module and run client commands.

```sh
cargo build --locked
.venv/bin/python -m pytest tests/diff_pg_regress.py tests/diff_extensions.py tests/diff_sqlalchemy.py tests/diff_reflection.py tests/diff_catalog_matrix.py
```

The visibility job runs these checks through the differential suite.
First use downloads the pinned source archives. For offline use cache
`target/upstream/postgresql-18.7.tar.bz2` and
`target/reflection/sqlalchemy-2.0.59.tar.gz`. The runners check SHA-256
before extraction. Each database uses disposable storage.

- Review `target/pg-regress/{pg,vedb}-extensions.json` for the first-party
  inventory and lifecycle checks. PostgreSQL exercises all 60. VEDB requires
  installation of 49 and checks rejection of each of the 11
  [storage exclusions](adr/003-extension-boundary.md#storage-exclusions).
  Excluded cases are counted separately. Missing optional packages fail
  the reference run. Installation alone does not certify member behavior.
- Inspect `target/pg-regress/{pg,vedb}/` for the 235-script schedule,
  per-script results and upstream diffs. Compare raw-results.json with
  results.json. A trailing psql quit command triggers review even when
  upstream accepts the output. A setup failure can affect later scripts.
  The reference enables prepared transactions. Separately verify VEDB
  rejects external two-phase transactions and arbitrary C functions
  while allowing ordinary protocol prepared statements.
- Inspect `target/reflection/{pg,vedb}-suite.log` and the matching JSON for
  the complete SQLAlchemy test tree. The stock run retains upstream provisioning.
  Review suite-comparison.json for paired outcomes, including missing
  cases and reference failures. SQLAlchemy is the only mandatory external
  ecosystem suite. Other driver and connector checks remain regression tests.
  Missing results, nonzero exits, unexecuted cases and unreviewed skips or
  expected failures block the comparison even when both runs agree. The separate
  [reflection run](../tests/reflection/README.md) isolates fixture failures.
- The [catalog matrix](../tests/catalog/README.md) checks both inventory
  stability and successful comparisons. Updating its baseline cannot clear failures.

Keep raw upstream results under [ADR 001](adr/001-compatibility-boundary.md#accounting-for-compatibility-results).
An architectural difference requires per-assertion evidence. A failed
reference needs independent confirmation of an upstream defect before
exemption. No such defect exemptions are currently granted. The runners
still block on unclassified raw failures, including scripts mixing
out-of-scope assertions with ordinary SQL. Track remaining classification
work under [#326](https://github.com/DasIch/vedb/issues/326).

Name new differential suites `tests/diff_<name>.py`. The `targets` fixture
starts a fresh PostgreSQL and VEDB pair per case. Use `shared_targets` only
when cases can safely share a module's servers. Keep dependent steps in one
test and parametrize independent scenarios. The `extended` fixture runs both
simple and extended protocols. Use `@pytest.mark.seeds(1, 2)` for deterministic
workloads that support `--seed`. Hypothesis generates and shrinks integer
arithmetic examples separately. Rerun a failure using the values it prints
with `@example` or the local Hypothesis example database.

## Primary-key reads

Run `cargo test --locked --test point -- --ignored --nocapture` on a quiet
host. The isolated test counts allocation calls across the process and
times embedded SQL execution through EOF. It warms each query 32 times,
then reports 1,000 samples on 256 rows. Compare a hit and a miss with
`k+0` predicates that force heap scans. Keep the same build profile
across runs. These measurements exclude the network and client.
`tests/diff_point.py` compares text and binary libpq results with PostgreSQL
18 and the forced scans.

## Mutation testing

Use `./scripts/check mutations` for a six-candidate development sample.
Before publication use [paired verification](environment.md#keep-checks-running-across-handoffs).
Preview its selection with `./scripts/check mutations --publication --list`.
Up to 24 candidates run in full. Above that the sample includes each
represented function, then prioritizes different conditions and match
arms before other variants. Its budget is the function count plus the
integer square root of the inventory, with a minimum of 24. Rust field
deletions can expand the final selection. The report's `reach` counts
selected and available function names per file and mutation sites per
file, line and column. These measures describe candidate selection.
Use the separate coverage result for executed lines. CI still runs the
entire changed inventory.

Each campaign mirrors trial headers to `mutants.out/progress.jsonl` and
the console. Linux workers sample aggregate resident memory every 100 ms,
including descendants in separate Cargo process groups. In-place trials
run serially. The default ceiling is 4096 MiB per worker, including build
and baseline. Override with `--memory-mib` or `VEDB_MUTATION_MEMORY_MIB`.
An overrun terminates the worker tree and fails the campaign. Sampling
can miss brief spikes and counts shared resident pages for each process.

Start with `./scripts/doctor --bootstrap --check mutations` in a new
worktree. Run the first sample when the changed Rust code compiles. Keep
implementing or reviewing while it runs. The runner takes a private
snapshot of tracked and non-ignored untracked files. Rerun after edits.
For runs spanning agent handoffs, use the [verification supervisor](environment.md#keep-checks-running-across-handoffs).
One campaign owns each build directory. Use `--slot NAME` for concurrent
local experiments. Each slot under `target/mutations/slots/NAME/` has
its own lock, build artifacts and report tree. Default paths stay unchanged.
Set
`--timeout SECONDS` to change the two-hour campaign deadline. Discovery
and Git commands have separate two-minute deadlines.

```sh
./scripts/check mutations --list
./scripts/check mutations
./scripts/check mutations --group src/core/secondary --limit 10
./scripts/check mutations --all
```

The sample selects up to six candidates across files, prioritizing
conditions. Inspect the selected and total counts. Use a source path
prefix to investigate an uncovered component. A sample can miss faults.
The exhaustive PR gate always selects all candidates across its shards.

By default, the local comparison uses the merge base with `origin/main`.
Set `VEDB_MUTATION_BASE` for another target. Set `VEDB_MUTATION_FILE` for
a file campaign. Local mutation defaults are seed 42 and 100 Hegel cases.
The last successful quick report can be reused for the same snapshot,
selection, revision, toolchain and settings. Use `--refresh` after changes
to external dependencies. Check `target/mutations/quick/report.json` for
the seed, counts, elapsed seconds and complete results. The adjacent
`mutants.out` directory contains the logs and diffs from the run.

### Test order and fault controls

The baseline covers library and binary tests and startup integration.
A local quick sample uses `recycling_smoke` for WAL recycling. This
16-row version runs both commit and rollback through multiple rotations,
reopens the surviving pair and checks visibility before and after election.
The 100-row `recycled_batches` stress case remains in ordinary Rust tests,
CI baselines, exhaustive campaigns, replay and `--broad` controls.

For each mutation the [Cargo adapter](../scripts/mutation-cargo) runs
matching component tests first. Catalog metadata parsing starts with
`core::tests::discovery` before the general parser fallback.
Overflow and tuple changes start with
storage tests. Otherwise unmapped core and SQL files start with their
module tests. A failing assertion can end the trial. After a successful
focused pass, the ordinary pass skips the same filters to avoid duplicate
work. Empty selections, missing mappings and unsuccessful launches without
a test failure leave all ordinary tests eligible. Every surviving mutant
still runs the long simulation. Historical sources without the short
simulation use the original fallback. Compile commands are unchanged.
Use `--broad` to compare against the original test order.

Keep fast algorithm and encoding tests close to the module. Exercise
protocol transitions with deterministic simulations, then run the
full cluster simulations and real process tests separately. The mandatory
quality, test, visibility and coverage jobs retain their existing suites.
PostgreSQL differential tests and the AWS Emulator are outside the
per-mutant loop. See the [build and simulation measurements](environment.md)
before changing profiles or filters.

### CI and replay

On PRs, mutation and coverage checks compare the tested merge with its
first parent and verify that the second parent is the PR head. A checkout
mismatch fails the job. Pushes to main keep the overall coverage floor.
The [mutation workflow](../.github/workflows/mutations.yml) keeps eight
required jobs. Each discovers the full inventory before restoring build
dependencies. Allow one active shard per eight candidates, rounded up to
a maximum of eight shards. For example, 31 candidates need four baselines.
When fewer than eight shards are active, job zero runs the runner fixture
without also taking a shard. Idle jobs report an empty selection. Use the
logged `VEDB_MUTATION_SHARD` for replay because the job number can differ
from the assigned shard.

Each active shard runs its own full baseline so cargo-mutants calibrates
the timeout on that runner. All use the run ID as seed and 100 Hegel cases.
Survivors, timeouts and baseline failures fail the gate. Unviable mutations
are reported separately. Nightly runs rotate across sequence, snapshot
and scan. Manual runs accept a Rust file.

Use [PR diagnostics](pr-checks.md) to watch completed jobs, preserve
reports, classify faults and compare historical runs. Replay only trusted
revisions. Replay materializes the recorded merge from local Git objects
and verifies the requested mutation names against that tree. It never
fetches code from the report. To reproduce a complete shard, use a clean
checkout of the tested merge and the base, seed and shard from its log.

```sh
HEGEL_SEED=42 VEDB_MUTATION_BASE="$base_sha" VEDB_MUTATION_SHARD=0/8 ./scripts/mutations
HEGEL_SEED=42 VEDB_MUTATION_FILE=src/core/sequence.rs ./scripts/mutations
```

### Regression benchmark

[The fixture](../tests/mutations-252.json) preserves 50 surviving mutations
and three timeouts from [PR #252](https://github.com/DasIch/vedb/pull/252).
The failing head and its tested merge had identical trees. The successful
merge and the squash on main also had identical trees. Make the historical
head available in a trusted clone with `git fetch origin 2e52b5af4d1316401cbaf3edc8ab05dfee7f2af2`
if it is missing. Fetch full main history for the other revisions.

```sh
./scripts/benchmark-mutations
./scripts/benchmark-mutations --run pair
./scripts/benchmark-mutations --run pair --broad
./scripts/benchmark-mutations --run all
```

The inventory checks 278 original candidates, 285 after the fix and 388
with the stale base. It requires the obsolete unbounded loop condition
to be the only original failure absent after the fix. The timed pair
checks two independent checkpoint guards. The longer run replays all
50 original survivors. The three historical timeouts are inventory
controls only. Compare elapsed times under the same load and seed using
`target/mutations/benchmark/*-results.json`. Save each run before repeating.

For a survivor, check the contract and the diff. Integration tests and
PostgreSQL comparisons run separately and may already catch it. Add a
focused regression for a real gap. Explain equivalent behavior in review.
For faults outside the generated set, follow the
[code review fault injection guidance](../.agents/skills/code-review/SKILL.md#fault-injection).

## Reproduce a failure

CI uses the GitHub Actions run ID as `HEGEL_SEED`. Substitute the failing
seed for 42 or run the fixed crash scenarios.

```sh
HEGEL_SEED=42 HEGEL_TEST_CASES=1000 cargo test --locked
cargo test --locked database::simulation::crash_matrix
```

The simulator separates buffered writes from durable bytes. It discards
volatile state at a chosen step and runs the real decoder and recovery
code. Hegel reduces failing inputs, including the point of a torn write.
Fixed tests also interrupt recovery. Three-voter tests add a virtual clock
and a message queue.

To print a single commit schedule and the two inserted values, run

```sh
VEDB_COMMIT_SEED=42 cargo test --locked replay_commit -- --nocapture
```

The seed modulo four selects a crash after append, flush, local apply or
reply delivery. After two restarts the client must see both rows or
neither. The simulator also checks that both survive exactly when the
commit reached durable storage.

### Inspect transaction histories

Run from a clean checkout after building. Use fresh paths because each
writer appends one JSON object per schedule.

```sh
VEDB_CLIENT_HISTORY=target/client.jsonl python -m pytest tests/visibility.py
VEDB_BUILD=$(git rev-parse HEAD) VEDB_SIM_HISTORY=target/sim.jsonl \
  HEGEL_SEED=42 HEGEL_TEST_CASES=1000 cargo test --locked --lib simulation::commit -- --test-threads=1
python -m pytest tests/test_history.py
python tests/history.py target/client.jsonl target/sim.jsonl
```

The client suite tries all 20 ways to interleave two sequences of
`BEGIN`, `INSERT` and `COMMIT`, with a peer read after each step. It also
runs seeds 0–31 and removes commands to reduce a failing case. The
simulator runs 16 fixed schedules plus generated cases.

Each history records the build, target, seed, isolation level and events
with logical start and end times, session, SQL, rows, SQLSTATE and uncertain
commit outcomes. The checker tracks all possible sets of committed rows,
including duplicates, until a read rules them out. PostgreSQL supplies
expected errors and protocol behavior. Transactions can overlap, but
calls run one at a time. The Repeatable Read schedules use definite outcomes and track each
inserted row separately to check stable predicates, reverse commit order,
disjoint updates and serialization failures. The `writes` schedules exercise
every ordered pair of autocommit inserts, reader inserts and peer inserts
that commit or roll back. They check both sessions after each operation.
The Rust property `live_snapshot_histories` keeps two snapshots on the same
heap across generated inserts, updates and deletes. Restoring a checkpoint
between commands would invalidate those snapshots. The routing test checks a
replica snapshot across replay and verifies the latest rows after restart.

### Three-voter COMMIT schedules

Run the fixed interruptions and oracle controls, generate histories, then
replay one action list without Hegel. Use a fresh JSONL path.

```sh
cargo test --locked --lib schedules::commit -- --skip generated_commits
VEDB_BUILD=$(git rev-parse HEAD) VEDB_SIM_HISTORY=target/voters.jsonl \
  HEGEL_SEED=146 HEGEL_TEST_CASES=2000 cargo test --locked --lib schedules::commit -- --test-threads=1
python3 tests/history.py target/voters.jsonl
VEDB_RAFT_ACTIONS='[256,260,257,256,266,258]' cargo test --locked --lib generated_commits -- --nocapture
```

Hegel shrinks the list on failure. Copy the reported `HEGEL_SEED` and
`VEDB_RAFT_ACTIONS` into the replay command. The failure includes the
observed SQL events and remaining row multisets. Replay uses virtual ticks,
fixed election deadlines and intact simulated disks. Each generated run
starts just after the leader persists COMMIT for rows 1 and 2, before a
peer receives it. Row 42 was already acknowledged.

| Actions | Effect |
| --- | --- |
| 0–23 | Tick voter slot `action % 3` from one to eight times |
| 24–26, 27 | Isolate one slot, heal |
| 28–30, 31–33 | Crash or restart slot `action % 3` |
| 34–255 | Deliver queue offset `(action - 34) % length` when available |
| 256, 257 | Disconnect the COMMIT caller, drain queued traffic |
| 258, 259, 260 | Recover and do a fresh primary read, take one writer step, or advance through COMMIT proposal |
| 261–263 | Toggle deferred follower application by slot |
| 264 | Receive the next message and leave persistence for a later drive |
| 265, 266 | Run 30 rounds, optionally crashing the leader first with 266 |
| 267 | Deliver a held reply |

Recovery heals links, restarts stopped voters and resumes application.
It allows 80 rounds to settle an outstanding request and find a single
leader. Each run ends with a fresh read, a successful transaction and
another fresh read. Repeated pairs test duplicate counts. The client
oracle only sees SQL and replies. Separate assertions check the request
entry and the stronger interruption points in the
[fixed witness comparison](../specs/commit/README.md#witnesses-and-deterministic-test-mapping).
The Rust tests run independently of TLC.

### Overlapping transactions and Elle

Run the three-voter register workload with a fresh output file. The
nightly and manual Raft runs generate 500 Hegel cases plus a fixed
regression and run both Python and Elle on the same JSONL. The generator
appends, so remove any previous output before replaying.

```sh
rm -f target/registers.jsonl
VEDB_BUILD=$(git rev-parse HEAD) VEDB_REGISTER_HISTORY=target/registers.jsonl \
  HEGEL_SEED=146 HEGEL_TEST_CASES=500 cargo test --locked --lib schedules::registers -- --test-threads=1
python3 tests/history.py target/registers.jsonl
```

Each history starts with four integer keys set to zero. Two sessions
read one another's keys, update disjoint pairs with unique values and
read their own writes. The primary executes one statement at a time.
The simulator holds the first COMMIT reply across a peer read. The peer
reads again after delivery. Read Committed sees the new version by then,
while Repeatable Read retains its original snapshot. Both writers can
commit under either isolation level.

The second COMMIT encounters faults after local persistence. If the
schedule ends before a reply, the simulator restarts that voter. Two
fresh transactions read all four keys after recovery. They must agree
on one atomic outcome for a lost reply. The Python checker considers
both orders of the overlapping calls and uses only client observations.
It handles this bounded workload with disjoint writers and one nested
read per delayed COMMIT.

Replay the JSON `faults` array or the action list printed by Hegel.

```sh
VEDB_REGISTER_ACTIONS='[24,128,96,30,160,161,162,34,30]' \
  cargo test --locked --lib generated_registers -- --nocapture
```

Actions 0–95 follow the COMMIT table above. Actions 96–127 drop a queued
message and 128–159 duplicate one, using the offset from the start of
each range modulo queue length. Action 160 separates rounds. Within
each round, 161 swaps the order of the two writers and 162 makes the
second writer commit first. Each trace runs under both isolation levels.

For local dependency analysis, install JDK 21 and Clojure CLI 1.12.0.1530.
On headless Linux install `xvfb` and `xauth` and prefix each `clojure`
command below with `xvfb-run -a` for the AWT dependencies.
The first run downloads the dependencies in `tests/elle/deps.edn`.
After that, the checker can run offline against saved register histories.

```sh
(cd tests/elle && clojure -M check.clj ../../target/registers.jsonl)
```

The [Elle](https://github.com/jepsen-io/elle) wrapper maps one session to
one transaction, initial values to `nil` and lost replies to `:info`.
It checks Read Committed and snapshot isolation respectively, allowing
write skew. An anomaly or inconclusive result fails the command. Keep
the Python check for exact values, including reads of a transaction's
own writes at Read Committed, and for acknowledged writes after recovery.

Elle prints the count for each isolation level and requires both in each
file. To reproduce a failure, extract the `scheduled-histories` artifact
into `target/` and rerun both commands against `registers.jsonl`. Check
`registers.meta` for the build SHA and Hegel seed and `registers*.log` for
the checker output. Use the reported one-based line number to find the
history and its `faults` array.

As a negative control, use the overlapping read fixture from
`tests/test_history.py` with pytest installed. The reader sees zero and
then one within one transaction. Elle must accept the Read Committed
case and reject line 2 with an internal snapshot anomaly.

```sh
PYTHONPATH=tests python3 - <<'CONTROL' > target/invalid.jsonl
import json
from test_history import registers

for level in ("READ COMMITTED", "REPEATABLE READ"):
    print(json.dumps(dict(registers(level, 1, [1, 2]), seed=0)))
CONTROL
(cd tests/elle && clojure -M check.clj ../../target/invalid.jsonl)
```

## Cluster tests

- [Compare three local voters with Patroni](../deploy/comparison/README.md)
  using matched updates, replica reads and failover checks.
- `cargo build --locked && python3 tests/election.py` exercises replica lag,
  failover, partitions, lost commit replies, volume loss, replacement
  and leadership transfer under load.
- `cargo test --locked database::cluster` and `cargo test --locked --lib transfer`
  run deterministic cluster and transfer schedules.
- `cargo test --locked --test auth` checks password rotation and failover.
  `cargo test --locked --test peer_tls` checks peer certificate rotation
  and rejects retired volumes.

For short fault tests, `VEDB_RAFT_PORT` changes the local bind port so a
proxy can listen at the advertised address. Set `VEDB_TEST_PAUSE_APPLY_FILE`
to a unique path per voter. Creating that file pauses follower updates
while replication continues. Pending entries accumulate in memory until
the file disappears or the follower becomes leader.

## Rollback under pressure

```sh
cargo test --locked --lib rollback_allocation_trace -- --nocapture
cargo test --locked --lib interrupted_cleanup -- --nocapture
bash tests/archive.sh cargo test --locked --lib archive_interrupted_cleanup -- --ignored --nocapture
```

The allocation trace measures the forward WAL, checkpoint and secondary
index deltas for a split, relocation, overflow replacement, savepoint undo
and abort. The forward command includes the image, changed keys and new
payloads. Undo retains those physical versions. An abort changes the
writer’s outcome in place and appends no inverse pages.

The journal protects one barrier and one final outcome per open writer.
The maximum encoded WAL is 271 bytes per writer, including four framed
hard states, two entries and a checksummed commit. Disk admission also
allows for partially filled blocks. A checkpoint and its replayed suffix
identify the remaining open writers. Each applied abort removes the
lowest outstanding writer during promotion. The next leader resumes from
that set after committing its barrier. Cancellation of the first SQL
request waits for that cleanup. A failed writer can only abort, so its
outcome provides quorum agreement without spending a second barrier.
A read-only transaction has no protected outcome.

The drill uses three real journals and a deterministic Raft network. It
cancels a 16-page writer near its WAL limit, delays one voter, stalls the
archive, interrupts promotion between outcomes and restarts with a torn
tail. It reports remaining WAL capacity, rejected attempts and elapsed
cleanup time. The AWS Emulator variant also publishes a base and verifies
the replayed archive. The timing includes local startup and filesystem
syncs. External disk consumption and loss of quorum can prevent progress.

## Archive tests

Install Docker or Podman and curl with SigV4 support. For Podman, set
`CONTAINER_ENGINE=podman` and start the Podman machine if needed.

```sh
bash tests/archive.sh cargo test --locked archive -- --include-ignored --test-threads=1
```

The wrapper starts a temporary AWS Emulator on a free loopback port,
sets `VEDB_TEST_EMULATOR_PORT`, copies the CA and creates a unique bucket.
It removes the container on exit. Normal Cargo runs skip these tests.

[The recovery drill](../tests/archive.py) restores two different commits,
checks that unfinished writes stay invisible, writes to both restored
clusters and restarts them. It checks the original objects byte for byte
and tests a missing segment separately. Its position calculation assumes
idle clients and stable leadership. For live traffic use
[`SHOW vedb_last_commit`](backups.md#choose-a-commit).

The shared-page case keeps a writer open across six rounds of WAL
recycling on three voters with 8 KiB heap caches. Each round moves four
rows and commits an update to a fifth, independent row. Restore targets
are the last independent commit and the writer's commit. The drill
compares every row on both restored clusters. It samples each voter's
resident memory with `ps` after each round. Samples can miss temporary
allocations during checkpoints.

## Coverage

Install cargo-llvm-cov and the Rust llvm-tools-preview component, then
run `./scripts/check coverage` with the archive prerequisites above.
Fetch `origin/main` first or set `VEDB_COVERAGE_BASE` to a specific commit.

CI requires 95% line coverage of production Rust and 92% of executable
production lines changed since the merge base on pull requests. Only
the overall check applies when no such lines changed. The report in
`target/coverage.info` feeds the [coverage script](../.github/coverage.py),
which excludes tests and simulations. The psql, election and PostgreSQL
comparison suites run separately.

## Compare join search strategies

With the PostgreSQL 18 test environment active, run
`python tests/join_search.py` from the repository root. Leave Cargo's target
directory at its default and avoid concurrent builds in this checkout. The
script rebuilds the debug server with greedy, width-two beam and exact search,
and the default policy, saving a temporary copy of each binary before
measurements begin. Use `python tests/join_search.py --release` for optimized
servers. After an interrupted run, `cargo build --locked` restores the default
debug binary. Add `--release` to restore the release binary. Strategy selection happens
at compile time under the `join-bench` feature and creates no SQL setting.

Each build runs the same four-, six-, seven- and eight-input star joins.
Six and seven straddle the default 512-expansion cutoff for unordered exact
search. The extra ordered alternatives raise the six-input bound from 378
to 558 attempts, so the default policy uses a beam in that case.
Eight is the largest supported join. Each table fits
one page and contributes two rows with the same hot key. Compare the ordered
rows and descriptors with PostgreSQL 18. The plan report omits the final sort
because EXPLAIN ANALYZE only supports unordered joins. The search uses heap
scans with no guaranteed ordering. The Rust permutation tests cover synthetic
ordering requirements. When a sort would cost extra, beams of width two
or greater retain a slot for the cheapest ordered prefix if one exists.

The `outer sort` case uses two hot rows per input. The query projects the
third input's value in descending order with LIMIT 9. Every scan order
has the same scan cost, so preserving the third input as the outer loop
saves the difference between sorting an estimated joined row (2N fields)
and two input rows (four fields). Compare each server's result with PG18
and measure Bind and Execute. The order and expansions on these lines
come from replaying the graph in the probes. The Rust test
`nested_loop_preserves_outer_order_and_limits_matches` checks the actual
sort placement and workspace charge in a four-input query.

The standalone probes also replay the skew case with a hypothetical
ordered scan on the largest leaf. Charge one cost unit more for the
final sort than the difference between the cheapest ordered and
unrestricted plans, found by enumerating every connected permutation.
The beam, default and exact strategies must pick the ordered winner.
Greedy drops it at the first step. Both probes must agree on the plan
and stay within budget. The exact budget includes the additional
ordered states. These lines start with `ordered` and measure search
only. The table below describes the server's unordered scans.

The skew case uses the first N sizes from `[10, 37, 23, 34, 34, 34, 34, 34]`.
After scanning 10 and 23 rows, choosing 37 next gives a smaller estimated
prefix than choosing 34 because the estimator rounds in FROM order.
The repeated 34s fill both slots of the width-two beam for N ≥ 6.
The control case uses `[21, 4, 17, 7, 3, 8, 2, 5]` for N ≥ 6. All strategies
should tie on estimated cost there. Both cases check every result against
PostgreSQL and every estimated cost against exhaustive enumeration.

| Inputs | Greedy excess | Width-two excess | Default excess | Default attempts | Exact attempts |
|---|---|---|---|---|---|
| 4 | 131 | 0 | 0 | 44 | 44 |
| 6 | 128 | 128 | 0 | 222 | 222 |
| 7 | 128 | 128 | 0 | 392 | 490 |
| 8 | 128 | 128 | 0 | 456 | 1080 |

These skew results support retaining 512 attempts for this workload.
The default beam reaches the exact estimated cost at seven and eight
inputs while expanding fewer candidates. This does not establish a
minimum budget or guarantee optimality on other graphs.

- `estimated_saving_vs_greedy` and `actual_saving_vs_greedy` subtract the
  chosen plan's modeled cost from greedy's using estimated and true prefix
  cardinalities respectively. Positive values mean less modeled work.
- `search_excess` compares the chosen order with exhaustive enumeration under
  identical estimates.
- `estimation_excess` compares the exhaustive winner under estimates with
  the exhaustive winner under true cardinalities, scoring both with true
  cardinalities and the same scan costs. The fixture checks the chosen
  plan's scan counts against EXPLAIN ANALYZE. Both excess metrics use
  model cost units and are independent of timing.
- `search_ns` is the median of 101 optimized calls to the Rust search on
  a prebuilt graph, including disposal of the plan. A separate single-threaded
  build measures `search_peak_bytes` as the peak live bytes requested from
  Rust's global allocator above the prebuilt graph. The meter implements
  reallocation by allocating and copying before freeing, so both buffers can
  count at once. These measurements exclude graph construction, SQL binding,
  stack and allocator overhead. Both probes must reproduce the server's
  order and expansion count on the same estimates.
- `plan_payload_bound_64bit` estimates the maximum bytes of logical plans in
  the current and next frontiers on a 64-bit target. Each plan contributes
  two 64-bit fields, a three-word vector header and one word per input.
  It excludes spare capacity, temporary clones, map overhead, statistics
  and allocator overhead. Process RSS requires separate profiling.
- `bind_us` and `execute_us` are medians of nine local wire round trips after
  Parse. Bind includes planning, locking and snapshot setup. Execute includes
  sorting, row delivery and client reads. Use these as workload diagnostics
  only. Compare optimized builds under controlled load before changing the
  production budget.

## SERIALIZABLE prototype

[ADR 030](adr/030-serializable-enforcement.md) remains an experiment.
Both listeners still reject SERIALIZABLE with 0A000. The test driver
owns every primary session and records logical predicates, including misses,
and written keys alongside real Repeatable Read statements. It controls
snapshot and commit order. The server supplies visibility, same-row checks,
streaming and durable SQL outcomes. The driver returns 40001 and issues
ROLLBACK on a conflict. It cannot protect clients outside the workload.

Run after preparing the visibility group and activating the environment.

```sh
python -m pytest tests/diff_serializable.py tests/diff_routes.py
python tests/benchmark_serializable.py
```

The tracker reserves commits under a lock, retains all overlapping history
through quiescence and stops admission at 32 transaction records. Each read
or write set holds eight ranges, escalating to relation coverage and then
global coverage on overflow. A deferrable reader polls for admission with
no outstanding possible writer. A leadership change fences every approval.
The route test transfers leadership before COMMIT and checks the uncommitted
insert stays absent after restart. A production integration would need to
derive predicates inside execution, bind validation to the Raft proposal
order and automate epoch fencing before enabling SQL.

The oracle replays permutations of committed inserts for all 90 interleavings
of three start/finish pairs and 27 choices of point predicates. Each writer
inserts a distinct key, so same-row conflicts remain in the separate
[waiting writer tests](../tests/diff_waiting_writer.py). The SQL tests also
compare empty-range and populated write skew with PG18.

### Local comparison

One run on macOS 27.0.1, Python 3.15.3 and the debug server at f62999b
used a fresh local store per candidate. Each of 20 deterministic rounds
overlapped a 128-insert writer with three transactions that read then
inserted one row. The short transaction alternated between a key outside
and inside the writer's read set. Each failure allowed one immediate retry.
Both runs verified 2,620 final rows and completed all 20 large writes.
The nearest-rank retry-inclusive p99 is the maximum of 20 observations.

| Class | SSI p99 ms | Commit-order p99 ms | Retries per candidate |
| --- | ---: | ---: | ---: |
| Large writer | 1779.88 | 1725.10 | 10 |
| Full scan | 79.45 | 88.31 | 20 |
| Sparse | 34.35 | 35.12 | 0 |
| Short | 19.71 | 21.86 | 0 |

SSI completed 3.32 logical operations per second and commit-order validation
3.37. Each retained up to three prior commits. Peak sampled tracker sizes
were 7,973 and 6,246 bytes respectively, measured recursively with
`sys.getsizeof` before reservations. This includes Python object overhead,
excludes validation scratch space and server memory, and depends on
interpreter allocation history. The runs include sampling and loopback cost.
No writer exhausted the retry budget. This small, interleaved local workload
cannot establish starvation freedom or select a production mechanism.

### Indexed churn and reclamation

After building the debug server, run
`./scripts/with-resources timing python3 tests/benchmark_purge.py` from the
repository root with the Python test environment active. A local libpq
client changes one indexed key per durable autocommit. A second client
retains a Repeatable Read snapshot across 256 changes and another 1,024 to show the cost of a longer chain. The next 2,048
commits must reuse pages without increasing the page count. The script
reports nearest-rank p99 for each phase. It includes local socket and
server time. Treat these as separate workload phases with different
sample counts, not a controlled throughput comparison.
