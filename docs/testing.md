# Test VEDB

From the repository root, run `./scripts/check` for the default checks.
Install rustfmt, Clippy, Python 3, OpenSSL and `psql` in addition to the
[build prerequisites](../README.md#quick-start).

| Command | What it runs |
| --- | --- |
| `./scripts/check quality` | Formatting and Clippy |
| `./scripts/check test` | Build and psql smoke test, then Rust and election tests in parallel |
| `./scripts/check visibility` | Client cancellation, transaction histories and PostgreSQL comparisons |
| `./scripts/check differential` | Only the independent Python comparisons, after `cargo build --locked` |
| `./scripts/check coverage` | Rust coverage including the archive emulator |
| `./scripts/check all` | Default checks, visibility and coverage |

For just the Rust suite, run `cargo test --locked`. For a quick end-to-end
check, run `cargo build --locked && bash tests/psql.sh`. The script
deliberately sends an unsupported query and kills its temporary server
to check error recovery and persistence.

## Compare with PostgreSQL 18

Run as a non-root user with PostgreSQL 18's `initdb`, `pg_ctl` and `psql`
on your PATH. Use a Python environment with psycopg installed.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install 'psycopg[binary]'
./scripts/check visibility
```

The script saves histories in a new `target/histories.*` directory. Set
`VEDB_CANCEL_PYTHON` to select another Python interpreter. To narrow a failure
after building, run one of these commands.

| Command | Checks |
| --- | --- |
| `python tests/visibility.py 7` | Two-session visibility for seed 7. Omit the seed for the full suite. |
| `python tests/diff_expressions.py` | Arithmetic, text, syntax errors, settings and extension rejection. Append a seed to replay it. |
| `python tests/diff_typed.py 68` | Nullable projections, integer limits, casts, binary and text results and prepared descriptors |
| `python tests/diff_extended.py` | Bindings, portal fetches and pipeline recovery |
| `python tests/diff_access.py` | Authenticated privilege changes on both listeners, prepared revocation, recreation and leadership transfer |
| `python tests/diff_catalog.py` | Transactional DDL, stale prepared statements and rename waits |
| `python tests/diff_locks.py` | Table locks, waits and deadlocks |
| `python tests/diff_heap.py` | Rows after a crash with a two-page cache, dirty pages and read latency during scans |
| `VEDB_CANCEL_PYTHON=$(command -v python) cargo test --locked --bin vedb cancel` | Cancellation, rollback and session reuse with a slow client |

Name new standalone suites `tests/diff_<name>.py`. The runner starts each
in a separate Python process. Keep helper files outside that pattern.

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
VEDB_CLIENT_HISTORY=target/client.jsonl python tests/visibility.py
VEDB_BUILD=$(git rev-parse HEAD) VEDB_SIM_HISTORY=target/sim.jsonl \
  HEGEL_SEED=42 HEGEL_TEST_CASES=1000 cargo test --locked --lib simulation::commit -- --test-threads=1
python tests/test_history.py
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
calls run one at a time. These checks cover primary Read Committed reads.

## Cluster tests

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

## Coverage

Install cargo-llvm-cov and the Rust llvm-tools-preview component, then
run `./scripts/check coverage` with the archive prerequisites above.
Fetch `origin/main` first or set `VEDB_COVERAGE_BASE` to a specific commit.

CI requires 85% line coverage of production Rust and 90% of executable
production lines changed since the merge base on pull requests. Only
the overall check applies when no such lines changed. The report in
`target/coverage.info` feeds the [coverage script](../.github/coverage.py),
which excludes tests and simulations. The psql, election and PostgreSQL
comparison suites run separately.
