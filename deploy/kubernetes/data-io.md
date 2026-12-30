# Compare data file I/O on a dedicated volume

## Local Linux control

Run `./scripts/data-io` with a running Podman engine and cgroup v2.
Allow 6 GiB for the build. Measurements use a 1 GiB limit and a 768 MiB
engine threshold for the full WAL prefix.
It builds [the test image](DataIO.Containerfile), verifies recovery and
runs both modes in separate one-CPU containers with fresh anonymous
volumes. Pass an existing local image name to reuse a build. Keep the
host idle for timings. Record the engine, filesystem and kernel. The
test profile has debug assertions and excludes debug symbols. Compare
only results from the same binary. A local volume cannot validate a CSI
StorageClass.

## Kubernetes procedure

Use the [deployment prerequisites](README.md#prepare) and the same CSI
StorageClass as the voters. Never mount a voter claim. Run one standalone
engine at a time on the same isolated node, alternating modes across at
least three pairs of fresh 10 GiB ReadWriteOncePod claims. Keep the node
type, kernel, filesystem, mount flags, storage parameters and image digest
fixed. Record these, the Git SHA, run order and the actual StorageClass.
Exclude other performance and fault tests throughout each pair.

Use the [Job template](data-io.yaml) with generic ephemeral volumes,
swap disabled and an isolated cgroup v2 namespace. Build once using
`podman build --ignorefile deploy/kubernetes/ignore -f deploy/kubernetes/DataIO.Containerfile -t vedb-data-io:local .`.
Supply the pinned image digest from the test registry, isolated node name
and actual CSI class in both indicated fields. Use a dedicated namespace.
Run each prepared file with `kubectl create -f FILE -o name`, then use
`kubectl logs -f JOB` and `kubectl wait --for=condition=complete --timeout=30m JOB`
with the returned name. Retain the output before removing each test Job.
The ephemeral volume claim follows the test Pod lifetime.

First run the test executable with arguments
`--exact database::heap_file::tests::secondary_repair_survives_another_crash --nocapture`.
It exercises both modes and fails if direct I/O is unavailable. Record
unsupported combinations separately. In particular macOS and Linux
volumes lacking compatible reported direct alignment cannot pass this
gate. Check for the expected one passing test in the outer harness.

For timings use fresh claims and arguments
`--ignored --exact database::heap_file::volume::matched_volume --nocapture`.
Change only `VEDB_DATA_IO` to `direct` in the paired run. Collect the JSON
from each Job. Compare commits per second, p50, p99 and maximum
autocommit latency, and the same latency statistics for commits that
replaced the checkpoint inode. The latter include the synchronous pause
and ordinary commit work. The fixed workload warms up with 2,048 inserts
then measures 32,768 single-row inserts with a 256-byte payload and checks
the final key after restart. Throughput includes sampling overhead.

The shared 1 GiB cgroup cap charges anonymous and file cache memory.
Compare sampled maxima of `memory.current`, `anon` and `file` at 128-insert
intervals. Peaks can occur at different times. Never add those maxima or
interpret file cache as heap-only bytes. Report per-run values and the
median paired differences. These single-engine measurements isolate
local storage costs and exclude network and quorum latency.

## Local observation on 2026-12-30

`./scripts/data-io vedb-io-97:local` ran a single buffered/direct pair
on anonymous XFS volumes under Podman 6.2.1, Linux 7.2.11-300.fc45.aarch64,
one CPU, 1 GiB and zero swap. The test binary used Rust 1.101.0 with
debug assertions. Both modes passed the torn index and interrupted repair
test, then each completed 32,768 measured commits and 32 checkpoints.

| Mode | Commits/s | Commit p50 / p99 (ms) | Checkpoint commit p50 / max (ms) | Peak anon / file / total (bytes) |
| --- | ---: | ---: | ---: | ---: |
| Buffered | 2481 | 0.317 / 0.789 | 32.39 / 108.97 | 162402304 / 165068800 / 328867840 |
| Direct | 2274 | 0.327 / 0.959 | 35.56 / 149.68 | 162406400 / 154796032 / 318267392 |

Direct mode used about 10 MiB less sampled file cache in this pair.
Commit p99 increased and throughput fell. This short local control
includes VM and development-build costs. It leaves CSI timings and
storage-specific cache bypass unverified. Keep buffered mode as the
default until the target volume has been tested.
