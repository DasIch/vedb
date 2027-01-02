# ADR 003: Extension boundary

Status: Accepted · Area: Contract · Amended 2027-01-02

## Decision and rationale

[ADR 001](001-compatibility-boundary.md) covers first-party extensions
shipped with PostgreSQL 18 subject to the exclusions below. Applications can depend on these extensions
during provisioning, migrations and ordinary queries. This amendment
supersedes the original blanket rejection of CREATE EXTENSION.

Use the PostgreSQL source release as the authority. For 18.7 the
[extension inventory](../../tests/catalog/extensions.tsv) contains 60
primary control files from contrib and src/pl. Include optional builds,
procedural languages and transforms even when a distribution packages them
separately. Review the inventory on every upstream version change.
Internal regression fixtures under src/test do not define shipped extensions.
Account for their results under ADR 001.

### Storage exclusions

Of the 60 shipped extensions, 49 are required. Exclude exactly these 11
because they operate on PostgreSQL-specific storage, cache or log state.

- Page and index internals include `amcheck`, `pageinspect`,
  `pg_freespacemap`, `pg_surgery`, `pg_visibility`, `pgrowlocks` and `pgstattuple`.
- Cache operations include `pg_buffercache` and `pg_prewarm`.
- Log inspection includes `pg_logicalinspect` and `pg_walinspect`.

Keep all 60 in the inventory. Test rejection of each excluded extension
with SQLSTATE `0A000`. The exclusions do not apply to `pg_stat_statements`.

### Implementation boundary

Reject arbitrary user-defined LANGUAGE C functions. Never load a supplied
shared library. For upstream fixtures, provide equivalent behavior in
Rust where applicable and verify the dependent tests independently.
Document any remaining internal differences under ADR 001.

Match the SQL interface, privileges, dependencies, configuration and
observable behavior of each required extension. Preserve the distinction between
an available extension and an installation in one database. Match the
initial installation of plpgsql in a fresh PostgreSQL database. Replicate
catalog changes and recover them together with their member objects.

VEDB owns the implementations. No PostgreSQL backend ABI or loading of
arbitrary third-party native modules is required. Third-party extensions
remain outside the contract. Reject their installation with SQLSTATE
`0A000`, including IF NOT EXISTS. While a required extension is missing,
report that gap and keep its compatibility checks failing. Never advertise
an installation or acknowledge CREATE without the corresponding behavior.

## Review gate

- Reconcile the inventory with the pinned source and compare availability
  and installed versions through libpq against PostgreSQL 18.7 with all
  optional components. Missing prerequisites block verification.
- Exercise CREATE, duplicate creation, IF NOT EXISTS, ALTER, version
  transitions, DROP, dependencies, ownership, permissions and rollback.
  Compare member objects, types, results and SQLSTATEs. Verify isolation
  between databases, restart, failover and restore.
- Run each required extension's upstream tests and the stock SQLAlchemy
  provisioning and reflection paths. Include positive behavior checks
  for extensions without their own suites. Require zero failures.
- Verify that arbitrary LANGUAGE C declarations fail without creating functions.
- Attempt to install each excluded extension and an unknown third-party extension with and without
  IF NOT EXISTS. Verify the error, failed transaction state and unchanged
  catalog after rollback.

## References

- [PostgreSQL 18.7 contrib](https://github.com/postgres/postgres/tree/REL_18_7/contrib)
- [PostgreSQL 18.7 procedural languages](https://github.com/postgres/postgres/tree/REL_18_7/src/pl)
