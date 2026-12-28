# ADR 015: Execution model

Status: Accepted · Area: Execution

## Question

Tuple iterator or batches?

## Recommendation and rationale

Use one pull interface with cheap single-row and vector representations. Return indexed point results immediately without mandatory allocation or row-to-vector copying. Batch repeated scan, filter, projection and aggregation work using reusable buffers and selection vectors. Keep scalar evaluation available; preserve guarded expressions, NULLs and observable volatile-expression behavior. Tune batch sizes empirically.

## Alternatives not recommended now

Tuple-at-a-time is simpler but incurs per-row overhead; mandatory JIT adds startup latency and compiler dependencies.

## Review gate

Compare with tuple-at-a-time execution on identical plans, heap, indexes and memory budget. Measure time to first row for ordered LIMIT, warm point lookup latency, scan/aggregate throughput on CPU- and I/O-bound inputs, CPU per row, peak memory and OLTP p99 under concurrent reporting. Compare guarded expressions, NULLs and volatile evaluation against PostgreSQL 18.

## References

- <https://duckdb.org/docs/stable/internals/vector>
- <https://doi.org/10.1109/69.273032>
- <https://www.postgresql.org/docs/18/jit.html>
- <https://www.postgresql.org/docs/18/executor.html>
- <https://learn.microsoft.com/en-us/sql/relational-databases/query-processing-architecture-guide?view=sql-server-ver17>
- <https://www.vldb.org/pvldb/vol4/p539-neumann.pdf>

## Typed pull contract

A result carries ordered fields with names and PostgreSQL type IDs.
An empty ordering list promises no sort order. Each row has one scalar
per field, including explicit NULLs. A scan freezes its relation, bound
projection, writer, visibility frontier and page and slot limits at Bind.
A portal keeps that state through suspension and never probes beyond
the Execute limit.

`ResultSet::pull_rows` fills a nonempty caller buffer in output order.
Each step visits at most one page and evaluates at most 128 visible inputs.
`Some(n)` reports the initialized prefix, `Some(0)` means permanent EOF
and `None` asks the caller to yield. Drop the result on cancellation or
error. SQL diagnostics fail the statement and storage failures terminate
the connection. The shell checks cancellation between complete frames.
A suspended portal retains neither a page pin nor the heap lock.
