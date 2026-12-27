# ADR 003: Values and ordering

Status: Accepted · Area: Contract

## Question

Which type semantics constrain storage?

## Recommendation and rationale

Match PG numerics, NULL logic, timestamps and casts for admitted types. Version collation metadata and block use of stale ordered indexes until rebuilt.

## Alternatives not recommended now

Host-language coercions lose precision; byte ordering alone changes ORDER BY and uniqueness.

## Review gate

Compare NaN, DST folds, NULL uniqueness and locale upgrades.

## References

- <https://www.postgresql.org/docs/18/datatype.html>
- <https://www.postgresql.org/docs/18/collation.html>
