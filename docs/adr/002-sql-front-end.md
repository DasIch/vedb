# ADR 002: SQL front end

Status: Accepted · Area: Contract

## Decision and rationale

Implement VEDB’s scanner, parser and binder in native Rust. PostgreSQL 18 defines the target SQL dialect under [ADR 001](001-compatibility-boundary.md). Use its versioned scanner and grammar as references when implementing quoting, tokenization, precedence and source positions. Owning the parser gives VEDB a Rust syntax tree and makes tracking upstream syntax changes a maintenance responsibility.

Keep parsing and binding in the functional core. Parsing takes SQL text and lexical settings and returns a syntax tree with source spans or a diagnostic. Binding takes the tree, an immutable catalog view and session settings; it resolves identifiers, operators, casts and overloads. The imperative shell obtains the inputs and translates results and diagnostics into protocol messages. This makes both stages testable with explicit inputs.

## Alternatives considered

- Embedding PostgreSQL’s C parser would deliver upstream syntax behavior directly but add an FFI and tree-conversion boundary.
- Defining a new SQL dialect would simplify selected grammar rules at the cost of application portability.

## Review gate

Run property-based differential tests through libpq against PostgreSQL 18 and VEDB. For syntax tests, generate valid and malformed expressions using self-contained queries; compare values and types for successes and SQLSTATE and cursor position for syntax errors. Cover quoted identifiers, dollar quoting, operator precedence and multibyte input. For binding tests, generate catalog fixtures with shadowed names and overloaded functions. Compare resolution results and ambiguity diagnostics. Record seeds and shrink failures.

## References

- [PostgreSQL 18 lexical structure](https://www.postgresql.org/docs/18/sql-syntax-lexical.html)
- [PostgreSQL 18 scanner](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/parser/scan.l) and [grammar](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/parser/gram.y)
- [PostgreSQL 18 type conversion](https://www.postgresql.org/docs/18/typeconv.html)
