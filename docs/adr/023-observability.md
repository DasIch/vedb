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
