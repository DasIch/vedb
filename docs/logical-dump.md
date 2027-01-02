# PostgreSQL 18 logical migration checks

Use PostgreSQL 18 client and server binaries with the citext extension files
on the same machine. From the repository root, run

```sh
./scripts/doctor --bootstrap --check visibility
.venv/bin/python -m pytest -v tests/diff_dump.py tests/logical_dump.py
```

The visibility suite includes the seven controls in `diff_dump.py`. Six
restore PostgreSQL dumps into fresh PostgreSQL databases. One loads an
independent SQL file with stock psql on both servers and compares binary
values, NULLs, duplicates and result metadata.

Run `logical_dump.py` explicitly for [ADR 001](adr/001-compatibility-boundary.md)
release evidence. All 16 cases must pass on the same revision. Keep the
pytest case IDs, stdout, stderr and failures with the release report.
A passing control alone gives no migration guarantee.

- `to-vedb` starts with PostgreSQL and restores into VEDB.
  `from-vedb` reverses the endpoints.
- `plain` uses psql with error stopping. `custom` uses pg_restore with
  immediate exit on error. Neither path rewrites the dump.
- The twelve migration cases combine both directions and formats with
  schema-only, data-only and full dumps. Each destination receives roles
  first. Data-only restores also require the original schema. The reference
  for a schema-only restore has empty tables and a restarted sequence.
- Four minimal cases use a single table so client startup and restore
  failures remain visible even if the richer fixture cannot be provisioned.

The reference queries resolve object names instead of comparing allocated
identifiers. They inspect owners, effective privileges, columns, defaults,
constraints, citext, rows and sequence behavior. Invalid writes must return
the PostgreSQL SQLSTATE for each violated constraint.
