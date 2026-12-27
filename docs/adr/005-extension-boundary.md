# ADR 005: Extension boundary

Status: Accepted · Area: Contract

## Decision and rationale

VEDB provides a fixed set of built-in SQL capabilities. PostgreSQL extensions are outside the compatibility contract. This keeps the execution surface under VEDB's control and avoids tying the Rust engine to PostgreSQL backend internals. Applications whose migrations install extensions or whose queries depend on extension objects have a migration blocker.

## Alternatives considered

Loading PostgreSQL native modules would require compatibility with backend memory management and execution hooks. Reimplementing individual extensions behind their SQL interfaces would create a separate compatibility and upgrade obligation for each extension.

## Review gate

Through libpq, attempt CREATE EXTENSION and CREATE EXTENSION IF NOT EXISTS. Verify that both return a feature-not-supported error (SQLSTATE 0A000) and that after rollback the catalog is unchanged.

## References

- <https://www.postgresql.org/docs/18/extend.html>
