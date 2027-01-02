# PostgreSQL 18 logical migration checks

Use PostgreSQL 18 client and server binaries with the citext extension files
on the same machine. From the repository root, run

```sh
./scripts/doctor --bootstrap --check visibility
.venv/bin/python -m pytest -v tests/diff_dump.py tests/logical_dump.py
```

The visibility suite includes the sixteen controls in `diff_dump.py`. Six
restore PostgreSQL dumps into fresh PostgreSQL databases. One loads an
independent SQL file with stock psql on both servers and compares binary
values, NULLs, duplicates and result metadata. Two compare startup settings,
empty search paths, schema visibility and transaction outcomes on both
servers through simple and extended libpq queries. Two more generate
112 statements per protocol with seed 336. They compare quoted values,
SESSION and DEFAULT, schema selection, and SQLSTATE and cursor position
for malformed commands.

All dump transfers use authenticated servers, verified TLS and SCRAM
with required channel binding. Two schema-only controls use the same
transfer path as the release checks. Both restore a populated PostgreSQL
table into VEDB and compare the empty result and field metadata against
the source before insertion. The reader must get SQLSTATE 42501 on both
servers.

Two additional restores use stock pg_dump with `--inserts`. Plain SQL goes through psql and the
custom archive through pg_restore. Both preserve schema-qualified
`ALTER TABLE ... OWNER TO` and `GRANT SELECT ON TABLE` commands. The
reader can drop the transferred table and read the other table, including
duplicate rows, NULLs and binary data. Attempts to insert into or drop
the read-only table must return SQLSTATE 42501. These controls isolate
ownership and grants from role creation and COPY support.

With seed 336, a separate comparison generates qualified GRANT, REVOKE
and ownership changes while the search path resolves the same table
name in a different schema. It checks reader access after each change
and compares SQLSTATE and cursor position for unterminated comments.

The PostgreSQL 18.7 tools can apply their session defaults on VEDB. For
example, zero disables each timeout and UTF8 preserves the wire encoding.
The server rejects unsupported settings such as a nonzero statement
timeout or a different client encoding. The qualified `set_config` call
for `search_path` accepts an empty path or one simple lowercase schema
name with `is_local = false`. An empty path hides unqualified public
tables. Commit, rollback and savepoints govern the changes.

Setting `row_security` to off leaves table privileges in force. VEDB
does not support row policies or user function definitions. These controls
also leave migration blockers visible. Minimal restores now apply ownership
changes and reach `COPY public.sample (id) FROM stdin`, which VEDB rejects
in both formats. Minimal exports reach the `pg_settings` query for
`restrict_nonsystem_relation_kind`. The richer cases still require role
creation and citext provisioning.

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
