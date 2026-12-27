# ADR 003: Values and ordering

Status: Accepted · Area: Contract

## Question

Which type semantics constrain storage?

## Recommendation and rationale

Match PG numerics, NULL logic, timestamps and casts for admitted types. Use the same comparison semantics for SQL and indexes. For fixed bytewise ordering, the bytes fully determine the order. For locale-aware ordering, pin the comparison rules and locale data across replicas and record their version with each dependent index. Change the active rules through an explicit upgrade.

After a rule-version mismatch, route reads through valid access paths and enforce uniqueness under the active rules or block affected writes. Rebuild and validate the index before marking it usable with the new version.

## Alternatives not recommended now

Host-language coercions lose precision; byte ordering alone changes ORDER BY and uniqueness.

## Review gate

Compare NaN, DST folds and NULL uniqueness against PostgreSQL 18. Exercise a collation upgrade with changed ordering and equality: verify range results against a full scan, detect newly conflicting unique keys, and keep bytewise indexes usable throughout.

## References

- <https://www.postgresql.org/docs/18/datatype.html>
- <https://www.postgresql.org/docs/18/collation.html>
