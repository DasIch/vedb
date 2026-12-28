# ADR 023: Observability

Status: Accepted · Area: Operations

## Decision and rationale

Expose PostgreSQL-compatible activity and lock views for clients. Keep Raft and archive observations distinct: quorum-committed position, locally applied position, and verified contiguous archived position describe different guarantees. Interpret positions within a history, with node attribution and observation freshness. Represent unknown values explicitly.

Export metrics and distributed traces with OpenTelemetry (OTLP) by default. Own a small, versioned VEDB telemetry vocabulary: measurements, units, timing boundaries, bounded dimensions and causal relationships. Keep this vocabulary independent of SDK instrument types, span handles and wire formats. The imperative shell supplies timing, context propagation, sampling and export; the functional core returns domain facts. Map those facts to standard semantic conventions where they fit and document VEDB-specific fields otherwise. Replacing the exporter or adopting another standard must not require changes to query execution or consensus logic.

Export asynchronously with bounded queues; telemetry backpressure must not block database progress. Expose dropped telemetry locally. Keep unbounded identifiers and raw SQL out of metric labels; avoid sensitive payloads in traces by default.

## Alternatives considered

A single health flag hides independent failure modes. Embedding OpenTelemetry SDK calls throughout the core couples engine interfaces to one standard. Building a proprietary monitoring protocol shifts integration costs onto operators.

## Review gate

Pause replica replay and archive uploads separately; distinguish stale reads from archive lag. Run the same scripted workload with an in-memory adapter and an OTLP test collector; compare measurement semantics and trace causality. Disconnect the collector and verify bounded resource use and continued commits.

## References

- <https://www.postgresql.org/docs/18/monitoring-stats.html>
- <https://opentelemetry.io/docs/specs/otlp/>
- <https://opentelemetry.io/docs/specs/semconv/>

## VEDB telemetry vocabulary v1

The shell owns observation clocks, sampling and transport. After startup,
sample local state every second plus the preceding export time. Each gauge
point's `timeUnixNano` is the UTC observation time. Use its age to detect
stale data, including a stalled exporter. This is the time the node sampled
its frontiers, not a promise of recent contact with peers or S3. Compare
positions only within a cluster and history. Treat missing samples as unknown.

| Gauge | Unit | Meaning |
|---|---|---|
| `vedb.raft.committed` | `{entry}` | Locally known Raft commit index after persistence and Ready advancement |
| `vedb.raft.applied` | `{entry}` | Last contiguous index applied to the local state machine |
| `vedb.archive.known` | `1` | Zero until archive initialization and any retained base verification succeed |
| `vedb.archive.verified` | `{entry}` | Local uploader's contiguous readback frontier from its verified anchor, omitted while unknown |
| `vedb.recovery.replayed` | `{entry}` | Preexisting entries replayed at open, excluding the restored prefix, fresh campaign and loser cleanup |
| `vedb.recovery.seeded` | `1` | One for recovery directly from a cluster seed, zero otherwise |
| `vedb.recovery.checkpoint` | `{entry}` | Applied index restored from a local checkpoint, zero otherwise |
| `vedb.recovery.duration` | `us` | Monotonic elapsed time from opening the member through startup replay and synchronous cleanup, before service |
| `vedb.telemetry.dropped` | `{record}` | Cumulative rejected or unconfirmed points and spans since startup |

Archive verification does not imply a retained backup or a usable restore
target. Check those separately with `archive-position`. A replica can
archive committed WAL ahead of local application. The two lags are independent.

Instrumentation scope `vedb` version `1` emits no data-point labels.
Resource attributes carry `service.name=vedb`, a random per-open
`service.instance.id`, `vedb.member` (full member ID),
`vedb.cluster` and `vedb.history` (archive history). Missing identities
are `unknown`. Without archiving, use unique cluster IDs across incarnations.
Keep resource identities out of metric labels when configuring backends.

For each committed entry delivered by Raft, a leader's `vedb.raft.commit`
is the parent of `vedb.raft.receive_commit` on followers,
`vedb.raft.apply` on each member, and `vedb.archive.observe` on sampled
archive advances. These are zero-duration observation spans at Ready
delivery, successful application and observation of an advanced frontier,
respectively. They carry only `vedb.raft.index`. Do not infer cross-host
latency from unsynchronized clocks. Derive shared trace and parent IDs from
the cluster, history and immutable committed index, using process scope
when the cluster is unknown. A missing parent is possible after restart,
sampling loss or leadership changes. No SQL, row data, credentials, peer
addresses or client identifiers enter the vocabulary.

The sole exporter thread drains at most 128 queued events per cycle plus
one archive observation. Fixed atomic gauge slots remain current even when
the queue fills. Drop new events on overflow. Bound each of the two serial
requests to 500 ms and each response body to 4096 bytes. Do not retry
failed batches. Count collector rejections and unconfirmed delivery locally.
Shutdown is best effort, with no flush on the database path.
