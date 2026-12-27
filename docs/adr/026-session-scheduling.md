# ADR 026: Session scheduling

Status: Accepted · Area: Execution

## Question

Process per connection or shared runtime?

## Recommendation and rationale

Represent sessions as Tokio tasks in the Rust imperative shell, multiplexed on bounded runtime worker threads rather than assigning a process or OS thread to each connection. Await socket I/O and lock notifications; isolate blocking operations behind bounded admission so they cannot occupy async workers. Budget CPU-bound query work and yield between chunks. Keep transaction and lock ownership attached to the session rather than the worker. Share caches but budget memory per query; a process crash affects all sessions on that node.

## Alternatives not recommended now

PG processes isolate crashes but grow per-connection overhead; one thread per connection also risks oversubscription.

## Review gate

Suspend many lock waiters and verify that the lock holder can run COMMIT. Mix idle clients, a slow result consumer, cancellation and a spilling sort with short OLTP requests; measure p99 latency, cancellation latency and memory as connections grow.

## References

- <https://www.postgresql.org/docs/18/connect-estab.html>
- <https://www.postgresql.org/docs/18/runtime-config-resource.html>
- <https://docs.rs/tokio/latest/tokio/task/>
