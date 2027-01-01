# Prepare a verification worktree

From the repository root, run `./scripts/doctor` to check the default build and
quality prerequisites. Add `--check` for the suites the worktree will run.
Each invocation checks the Rust compiler, Cargo and any required external
`protoc`. An explicit `PROTOC` overrides the bundled fallback and must point
to a compatible 3.x executable.

```sh
./scripts/doctor --check quality --check mutations
./scripts/doctor --bootstrap --check quality --check visibility --check mutations
CONTAINER_ENGINE=podman ./scripts/doctor --check archive --check pressure
```

| Group | Additional checks and bootstrap actions |
| --- | --- |
| `build` | Compiler and Cargo checks alone with any required external protoc |
| `quality` (default) | rustfmt, Clippy, OpenSSL, psql and the Python test packages |
| `visibility` | PostgreSQL 18 tools, Python test packages and a runnable `target/debug/vedb`. Bootstrap builds it with [the optional sccache launcher](worktree-cache.md). |
| `archive` | Running `CONTAINER_ENGINE` (default Docker) |
| `coverage` | Archive prerequisites, Python test packages and cargo-llvm-cov |
| `pressure` | Running `VEDB_CONTAINER_ENGINE` (prefers Podman, falls back to Docker) |
| `mutations` | The cargo-mutants version pinned in the CI workflow |
| `all` | All groups |

Without `--bootstrap` the command only checks prerequisites. Bootstrap can
download packages. It prepares the selected Python requirements in `.venv`,
including a protoc 3.21.11 wheel on hosts such as Apple Silicon if needed.
When selected, a missing or mismatched cargo-mutants is installed under
`target/tools`. System tools and container engines remain user-managed.
The local check scripts add those directories to PATH. For direct calls
to Cargo, pytest or the benchmark, use the same environment.

```sh
export PATH="$PWD/target/tools/bin:$PWD/.venv/bin:$PATH"
```

A successful check means the executables are present. Rebuild the server
after changing sources. The [pressure workload](testing.md#resource-pressure)
checks cgroups, I/O accounting and available capacity in the actual container.

## Keep checks running across handoffs

The coordinator can start a check in a detached session from the worker's
checkout. Keep the ID with the issue. Anyone in that checkout can inspect
the run and wait for its exit code, even after the original terminal exits.

```sh
id=$(./scripts/verify start mutations --limit 6)
./scripts/verify status "$id"
./scripts/verify wait "$id"
```

The supervisor records the command, head, input digest, seed, output log
and result under `target/verification/<id>/`. Status and wait return 8
while a check is running. Use `wait --timeout 60` to limit the wait.
An interrupted supervisor reports a failure. A second start for the same
check reports the active ID. Wait for that ID before retrying. Check the
command and seed. If `changed` is true the source or HEAD changed during
the check. Verify the proposed revision separately before publication.

For independent fault experiments use
`./scripts/verify start --slot replay-a mutations --group src/core/bind.rs`.
Named slots have separate compilation directories, locks and reports.
Publication rejects inherited `VEDB_MUTATION_FILE` and `VEDB_MUTATION_SHARD`
filters. The preliminary test and lock wait share one `--timeout` budget.
The test uses the campaign's Linux memory limit.

Concurrent mutation campaigns on the same checkout share a preliminary
Rust test run when source, toolchain, seed, build settings and resource limits match.
The initiating job owns `baseline.log`. Waiters report its path and share
a failure. A later retry can run a fresh baseline. A source change while
queued marks the job `superseded`. Each launched campaign still calibrates
its own timeout on an unmutated copy.

For a Rust publication candidate, fetch the target and use a stable
checkout. Both checks start under one supervisor.

```sh
id=$(./scripts/verify start publication)
./scripts/verify wait "$id"
```

The supervisor logs the coverage and adaptive mutation IDs as they start.
Its result includes both IDs in `children`. Use `status` on either ID for
the log path. Both jobs must pass on unchanged inputs. The mutation report
is in `target/mutations/slots/publication/quick/report.json`. Both checks
default to the merge base with `origin/main`. For another target set
`VEDB_COVERAGE_BASE` and `VEDB_MUTATION_BASE` to its merge base before
launch. Keep the checkout and target directory until all checks finish.

Local macOS coverage uses Cargo profile `local-coverage` to optimize the
instrumented VEDB package at level 1. The default unoptimized build twice
exceeded the ten-second psql deadline during the archive test's 96
inserts. This profile retains the deadline, archive workload and coverage
floors. CI uses its regular test profile.

## Schedule shared resources

Keep a separate Cargo target per checkout. Lightweight checks and ordinary
builds can run concurrently. Run latency and throughput measurements without
competing CPU or disk workloads. Local `scripts/check` and `scripts/mutations` commands share a build
lock across worktrees. `scripts/benchmark-build` takes the exclusive timing
lock automatically. Wrap other commands with the corresponding lock.

```sh
./scripts/with-resources build ./scripts/with-sccache cargo test --locked --lib
./scripts/with-resources timing ./scripts/benchmark-mutations --run pair
```

A timing run waits for active builds. New builds wait for the timing run
to exit. Schedule benchmark runs before long campaigns when possible.
Leave the internal `VEDB_COMPUTE_SLOT` marker unset. Direct commands outside
the launchers do not participate. Acquire the compute slot before taking
a container slot when both are needed.

The archive and pressure launchers acquire the same local advisory lock
throughout container builds, workload execution and cleanup. To include a
manual container command in that schedule, use the same wrapper.

```sh
./scripts/with-resources container podman build -t vedb-pressure:local -f tests/pressure.Dockerfile .
```

Checkouts sharing a home directory coordinate through
`~/.cache/vedb/locks/container`. A waiting command reports that path and
exits after 1,800 seconds by default. Set `VEDB_RESOURCE_TIMEOUT` in seconds,
or use `--timeout 0` before `container` for immediate failure on contention.
The OS releases the lock on exit. Nested launchers inherit the slot. Leave
the internal `VEDB_RESOURCES` marker unset in the calling shell.

## Compare build and test costs

`./scripts/benchmark-build` creates a clean local clone at a committed
revision for each configuration. It keeps the Cargo target inside that
temporary checkout. A cold trial builds the mutation targets. Each warm
trial changes a test-only probe, rebuilds those targets and times three
test selections at the same seed and 100 Hegel cases. The temporary clone
is removed afterwards. The original source and Cargo outputs stay intact.

```sh
./scripts/benchmark-build --revision cc94f50 --profile ci --repeat 3
./scripts/benchmark-build --profile full --profile lean --profile no-incremental --build-only
./scripts/benchmark-build --profile ci --link-arg=-fuse-ld=lld --build-only
```

Use a linker argument supported by the host compiler. For Apple Silicon
with the matching Rust toolchain installed, one option is
`--link-arg="-fuse-ld=$(rustc --print sysroot)/lib/rustlib/aarch64-apple-darwin/bin/gcc-ld/ld64.lld"`.
Each linker comparison includes the default linker as a control.
For a cache experiment, repeat with `./scripts/with-sccache` and record
cache state between runs. Keep other environment settings fixed.

Each JSON line records elapsed seconds and identifies the commit, seed,
toolchain, linker argument and profile. `ci` uses line tables, `full` includes
full debug information and `lean` omits debug information. `no-incremental`
uses line tables with incremental compilation disabled. Compare the
`secondary` filter, the suite `without_recycling` and the `full` suite to
estimate the cost of the WAL recycling simulation. Tests can overlap,
so subtracting elapsed times only estimates the critical path. These
filters apply to the benchmark alone. Keep the full suite in CI.

### Mutation build reuse

Mutation shards restore the CI `test` job's Rust dependency cache read-only.
The two jobs use the same debug profile. Jobs without an assigned
[mutation shard](testing.md#ci-and-replay) skip the download after discovery. A cache
miss only affects build time.

The cache action disables incremental compilation. The mutation command
enables it again for the lifetime of the shard so successive mutants can
reuse local compiler state. To isolate that effect, run the following
comparison with the worktree tools on PATH.

```sh
PATH="$PWD/.venv/bin:$PATH" ./scripts/benchmark-build --build-only --repeat 5 --profile no-incremental --profile ci
```

At `1d07e94` on Apple Silicon with Rust 1.101.0, median warm rebuild time
fell from 6.35 to 2.20 seconds. Cold builds took 50.08 and 50.86 seconds
respectively. This measures a test probe edit, excluding test execution.

### Observed local costs

A single trial on Apple Silicon at `cc94f50` with Rust 1.101.0, seed
52785727126 and the CI profile took 129.46 seconds for the cold target
and 4.60 seconds for an edit. After the edit, the secondary filter ran
25 tests in 0.57 seconds. Omitting `recycled_batches` ran 312 tests in
22.29 seconds and the full selection ran 313 tests in 78.44 seconds.
The last two counts include the probe. Other builds and simulations
were active on this host. These observations motivate running focused
tests first. Repeat under controlled load before changing CI limits.

Separate build-only trials with the same compiler and seed took
62.00 seconds cold and 4.20 seconds after an edit with the CI profile
and Rust's `ld64.lld` at `cc94f50`. The lean profile with the default
linker at `ef5159f` (identical Rust sources and dependencies) took
51.86 and 2.76 seconds. Background load varied between those trials.
