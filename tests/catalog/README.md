# PostgreSQL 18 catalog matrix

From a [visibility-ready checkout](../../docs/environment.md) run
`.venv/bin/python -m pytest -q tests/diff_catalog_matrix.py`. The visibility
CI job runs the same selection through `tests/diff_*.py` and publishes
`target/catalog-matrix/`. The comparison runs as postgres on two fresh
servers and has a 90 second query budget. It does not certify access by
other roles.

[baseline.tsv](baseline.tsv) groups columns by outcome and relation
(`r` table, `v` view), followed by query outcomes and exclusions. In
PostgreSQL 18.7 the two schemas contain 215 relations with 2,119 ordinary
columns. On VEDB at 5d86610, 54 fields match across 11 relations.
199 relations return 42P01. Five information schema helper views give
syntax errors. Among the 11 partially available relations, 175 fields
are missing and four have the wrong type.

The inventory includes declared PostgreSQL types. For each column we
compare the name, wire type OID and type modifier via libpq Describe,
so a domain exposed as its base type is compared on equal terms.
A passing description says nothing about row coverage. For example,
the initial inventory could describe pg_type.oid while missing the int4 row.

`observations.txt` records versions, statements, field metadata, SQLSTATE
and raw rows for the query cases. We compare unordered rows with
multiplicity, retaining NULLs. A PostgreSQL-only padding table shifts
allocation before both servers create public.matrix_tbl(id int). Resolve
table and row type by name in that fresh database, check their links
in both directions and check the attribute owner before replacing those
OIDs with identities. Built-in OIDs stay exact. Empty consistency
results require positive controls for the catalogs they cover.

Any failing catalog group or change to the checked outcomes fails the comparison, including
a new exclusion, a missing case or an improvement. Inspect
`diff -u tests/catalog/baseline.tsv target/catalog-matrix/matrix.tsv`
and review observations before committing a deliberate baseline update.
The negative controls cover lost rows, changed types, duplicates, NULLs
and omitted cases.

## Upstream selection

The SQL excerpts come from [PostgreSQL REL_18_7](https://github.com/postgres/postgres/tree/f5c41f6681c910b3f69951bf6fb97c6d74605d25/src/test/regress/sql)
at f5c41f6681c910b3f69951bf6fb97c6d74605d25. See [COPYRIGHT](COPYRIGHT).
The matrix uses the excerpts below. The independent [core regression gate](../diff_pg_regress.py) runs the full schedule.

| File and lines | Fixture | Expected PostgreSQL result |
| --- | --- | --- |
| type_sanity.sql 25–32 | Fresh catalogs | No illegal type rows |
| sanity_check.sql 9–15 | Fresh catalogs | No missing unique OID indexes |
| opr_sanity.sql 25–38 | Fresh catalogs | No illegal routines |
| oidjoins.sql 4–49, adapted | matrix_tbl | No dangling attribute type references |
| updatable_views.sql 36–39 | One DISTINCT view ro_view1 over matrix_tbl | One row, ro_view1 and NO |

[exclusions.tsv](exclusions.tsv) records category, source location,
statement, fixture, expected result and reason under that same tag.
The reduced view fixture is attempted separately. DDL failure records a
gap even when the reference SELECT works. Unrecognized errors, reference
failures and missing required setup fail the run.

## Built-in type discovery

The [inventory script](../../src/sql/typed/parser/metadata/builtin/inventory.sql)
selects PostgreSQL 18 bootstrap identities for the supported SQL and wire
types, their arrays, routine signatures, casts, operators and collations.
Regenerate the TSV files in that directory with
`psql -X -v ON_ERROR_STOP=1 -f inventory.sql` against a fresh PostgreSQL 18
database. The last query must return zero missing type references. Files
are ordered by OID for joins. The server reads these immutable rows from
its binary. Existing transactional relation identities supply composite
and array OIDs in each database.

Wire metadata includes descriptor-only and pseudo-types such as float4
for enum ordering and cstring for routine arguments. These rows do not
enable new stored column types, casts or extension installation. The
enum and range providers describe empty results. User-defined domains,
enums and ranges and the full SQLAlchemy reflection sequence remain
outside this probe.

Run `python -m pytest -q tests/diff_builtin_types.py tests/diff_catalog_matrix.py`.
The pgJDBC and Debezium queries use the PostgreSQL 18 trace after role
verification. Compare every advertised built-in row by exact OID, retaining
NULLs and the distinction between arrays and ordinary types. The tests
also check regproc and regtype binary values, explicit catalog precedence,
and user type links across rename. The int4 and boolin controls accompany
the type_sanity, opr_sanity and attribute type checks.
