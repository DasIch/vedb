# ADR 016: Plan search

Status: Accepted · Area: Execution

## Decision and rationale

Fast-path simple cases such as single-table primary-key equality. Use cost-based dynamic programming on small join graphs and deterministic bounded beam search on larger graphs. Retain alternatives with useful physical properties such as ordering. Budget candidate expansions; calibrate thresholds and beam width with measurements. Greedy search is the width-one baseline.

## Implementation boundary

Keep optimization in the Rust functional core. Separate logical query semantics and legality checks, cardinality estimation, physical plan costing, and search policy. Give a strategy an immutable planning context (query, catalog/statistics snapshot, required physical properties and budget); return an executable physical plan in a common representation plus search diagnostics. The executor consumes that representation independently of the strategy. Keep strategy-specific bookkeeping such as DP tables, beam frontiers or future memos private. Select strategies explicitly in tests and benchmarks; this internal seam does not require a public plugin ABI or an end-user tuning interface.

## PostgreSQL EXPLAIN compatibility

Support PostgreSQL 18 EXPLAIN options, field meanings and text, JSON,
XML and YAML formats. Report the actual VEDB plan. Operator choices,
plan shape, costs, estimates, timings and execution statistics can differ.
Validate format, fields and internal consistency, including actual row
counts under ANALYZE. Compare query results and side effects independently.
Record plan-specific differences per [ADR 001](001-compatibility-boundary.md)
without suppressing other assertions in the same script.

## Alternatives considered

A width-one greedy fallback spends less CPU but can discard useful paths early. PostgreSQL's genetic search explores more diverse orders; memo-based rule exploration offers broader transformations at greater implementation cost. Preserve the ability to evaluate either independently of executor changes.

## Review gate

Run competing strategies against identical queries, statistics, costing and physical capabilities. Verify legal plans and equivalent SQL results. Measure planning time, expansions, peak planning memory and execution time separately across point queries, skewed joins and large join graphs. On small graphs compare against exhaustive enumeration under the same model to isolate search error; execute alternative plans and compare estimates to actual rows to diagnose estimation error. Report estimated and actual cardinalities by operator.

## References

- <https://www.postgresql.org/docs/18/planner-optimizer.html>
- <https://www.postgresql.org/docs/18/geqo.html>
- <https://sqlite.org/queryplanner-ng.html>
- <https://www.cockroachlabs.com/docs/stable/cost-based-optimizer>
