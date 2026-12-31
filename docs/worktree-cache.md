# Reuse Rust dependencies across worktrees

Local `scripts/check`, `scripts/mutations` and doctor bootstrap builds
use the launcher automatically when sccache is installed. For repeated edits, keep the same worktree and use
`cargo check --locked` for early feedback. Run [the checks](testing.md)
before handoff.

## Setup

Install [sccache](https://github.com/mozilla/sccache) on your PATH.
The supported setup uses 0.23.0 on macOS with local disk storage.
For example, with Homebrew run `brew install sccache` and check
`sccache --version`. To install the tested version with Cargo, run
`cargo install sccache --version 0.23.0 --locked`.

For direct Cargo commands, prefix each invocation or start a shell for an agent.

```sh
./scripts/with-sccache cargo test --locked --lib --bins --no-run
./scripts/with-sccache ./scripts/check
./scripts/with-sccache "$SHELL"
```

For an agent that launches its own shells, prefix the agent process
(e.g. `./scripts/with-sccache codex`) or prefix each build command.
Environment changes in a one-time worktree setup script expire when
that script exits.

The launcher sets `RUSTC_WRAPPER=sccache` for its child processes.
It runs the command unchanged if sccache is missing or if `CI`,
`RUSTC_WRAPPER`, `RUSTC_WORKSPACE_WRAPPER` or either corresponding
`CARGO_BUILD_*` wrapper variable is set, even to an empty string.
The launcher also recognizes ordinary wrapper assignments in ancestor
and Cargo home configuration files. For custom configurations set
`VEDB_NO_SCCACHE=1` to bypass automatic wrapping.
Environment variables take precedence over those files.

Keep Cargo's default per-checkout `target/`. Never point multiple
worktrees at one target or build directory. Fixtures execute
`target/debug/vedb` directly and checks create private histories there.
Leave workspace incremental compilation enabled. Use matching toolchains,
features, profiles and flags for [cacheable Rust builds](https://github.com/mozilla/sccache/blob/main/docs/Rust.md).
No path rewriting is required.

## Inspect and clean up

The launcher uses a per-user Unix socket at
`~/.cache/vedb/sccache.sock` so an unrelated running daemon keeps its
own configuration. The disk cache at `~/.cache/vedb/sccache` has a
10 GiB limit. This excludes each worktree's Cargo outputs. Select the socket
explicitly so management commands reach the VEDB daemon even when a
wrapper variable is already set.

```sh
SCCACHE_SERVER_UDS="$HOME/.cache/vedb/sccache.sock" sccache --show-stats
du -sh ~/.cache/vedb/sccache target
```

Check the reported cache location and maximum size. Compare Rust hits,
misses and non-cacheable calls before and after a build. Counters cover
all users of this daemon since startup or reset. A fresh Cargo target
can get hits even though Cargo prints `Compiling`. An up-to-date target
may make no compiler requests.

Exit the wrapped shell or omit the prefix to opt out. After all agents
finish, stop the dedicated daemon if running and remove only its cache.

```sh
SCCACHE_SERVER_UDS="$HOME/.cache/vedb/sccache.sock" sccache --stop-server
rm -rf "$HOME/.cache/vedb/sccache"
```

Use `cargo clean` separately in any worktree whose local outputs you
want to discard.

## Measurements

On an eight-core Apple M1 Pro at `a940592` with Rust 1.101.0,
protoc 3.21.11 and sccache 0.23.0, a second checkout used **35% less
CPU time** and finished **34% sooner** on average than building without
a wrapper. Filling an empty cache cost about nine extra seconds.

| Build | Elapsed s | CPU s | Target MiB | Cache MiB | Rust hits / misses |
| --- | ---: | ---: | ---: | ---: | ---: |
| Off, A | 62.13 | 257.08 | 2392 | — | — |
| Off, B | 57.41 | 248.42 | 2392 | — | — |
| Cold A, trial 1 | 68.45 | 319.22 | 2392 | 276 | 0 / 254 |
| Warm B, trial 1 | 39.59 | 162.34 | 2202 | 371 | 223 / 31 |
| Cold A, trial 2 | 68.67 | 320.14 | 2392 | 276 | 0 / 254 |
| Warm B, trial 2 | 39.84 | 166.34 | 2202 | 371 | 223 / 31 |

To repeat, create two detached worktrees at the same commit, run
`cargo fetch --locked` first and keep the default profile, features,
flags and job count. In each disposable checkout run `cargo clean`
before timing `cargo test --locked --lib --bins --no-run`.
Run both baselines without a wrapper. For each trial, give A and B
the same isolated empty `SCCACHE_DIR`, dedicated server address,
10 GiB limit and `RUSTC_WRAPPER=sccache`. Run A then B. Restart the
daemon between builds, retaining the disk cache within each trial.

Elapsed time covers Cargo. CPU sums user and system time from
`/usr/bin/time -p` for Cargo and the separately timed foreground
server (`SCCACHE_START_SERVER=1 SCCACHE_NO_DAEMON=1 sccache`).
Read `sccache --show-stats` before stopping each server. Disk figures
use `du -sk` after shutdown, rounded to MiB. Cache size is cumulative.

In both trials total compilations fell from 650 to 32. Besides Rust,
B hit 134 assembler and 261 C/C++ entries with one C/C++ miss.
Each build had 67 non-cacheable calls in trial 1 and 66 in trial 2.
Reasons were binaries (33), procedural macros (18), missing input
(6 then 5), `-` (3), incremental (3), `-o` (2) and cdylib (2).
Each also reported three non-compilation calls and three compilation
failures despite Cargo succeeding.

### Choosing when to warm the cache

Two simultaneous clean builds with an empty cache took 107.39 s
wall time together (24 Rust hits, 484 misses). Cleaning both targets
and repeating concurrently with both worktrees' entries already cached
took 36.40 s (508 Rust hits, zero misses). This second run includes
reuse from each checkout's own previous build.

Using A's build as the warm-up and then building B took 108.04 and
108.51 s total, including the warm-up. For two cold starts there was
no time saving from staggering them. Keep normal concurrency. Use
an existing warm cache when available.

### Local edits and debug information

After building A, changing one bootstrap error string in `src/main.rs`
and repeating the test build took 1.50 s. Preparing the same original
source with `CARGO_INCREMENTAL=0` and repeating the edit under that
setting took 2.99 s. Neither edit got a hit.

Separately, a clean uncached build with
`CARGO_PROFILE_DEV_DEBUG=line-tables-only` took 49.98 s and 218.97 CPU s
with a 1824 MiB target. This saves about 24% of target space at the cost
of debugger detail. The timing includes compilation and linking together.
The launcher leaves debug information unchanged.

### Worktree isolation

For a separate check, temporarily instrument each server's `main`
to append a distinct compiled-in letter to a worktree-local file
on startup. Run `./scripts/with-sccache ./scripts/check test` in both
worktrees concurrently. Both suites passed. Each file recorded 37
launches, all with its own letter. Neither suite reported a build
directory lock wait. Cargo did report package cache lock waits during
the separate simultaneous cold benchmark.

After removing A and reverting B's marker, B rebuilt and passed
the default `./scripts/check` through the launcher with sccache absent
from PATH.
