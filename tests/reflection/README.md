# SQLAlchemy reflection

Build the server and run the [comparison](../diff_reflection.py) from the
repository root with PostgreSQL 18.7 on PATH.

```sh
./scripts/doctor --bootstrap --check visibility
.venv/bin/python -m pytest -q tests/diff_reflection.py
```

The visibility job publishes the JSON reports and pytest logs under
`target/reflection/` as the `sqlalchemy-reflection` artifact. The first run
downloads the SQLAlchemy 2.0.59 source distribution from PyPI. The runner
checks its SHA-256 on every run. To run offline, put that same archive at
`target/reflection/sqlalchemy-2.0.59.tar.gz`. The client is psycopg 3.3.11.

The focused and full reflection runs each create new PostgreSQL and VEDB data
directories, a private PostgreSQL socket and an ephemeral VEDB port.
Both create test_schema and test_schema_2. The harness runs
`python -m pytest --dburi "$URL" test/dialect/postgresql/test_reflection.py`
from the extracted source tree using postgresql+psycopg, with the reporting
plugin and a 120-second subprocess timeout. The required run adds
`-k test_get_table_oid`. Each outer test has a five-minute deadline.
Temporary servers and source files are removed on exit.

## Required checks

- The original ReflectionTest.test_get_table_oid must pass on both servers
  alone and in the full module. It distinguishes same-named tables in two
  schemas and checks the Inspector cache before and after dropping a table.
- A separate fresh pair compares ordered schema names, table membership,
  column order, type and identity options, primary keys, indexes and unique
  constraints. The normal columns have no sequence. The generated identity
  uses its own table. The unique smallint key follows a text column and
  must link back to its index through duplicates_constraint. The Inspector
  JSON includes the driver SQL and parameter OIDs for the vector expansion,
  access method, operator class and identity lookups.
- Initialization failure, missing tests, unexpected skips and failed
  reference tests fail the comparison. When PostgreSQL lacks btree_gist,
  only the two upstream tests requiring it may skip. VEDB allows no skips.

On fa33158, get_schema_names failed with 42601 on its single parameter.
The 0A000 parameter limit separately blocked get_table_oid, get_table_names,
has_table and get_columns. The current gate requires all five operations.

## Full-module gate

PostgreSQL 18.7 passed 140 tests with btree_gist. VEDB passed 41 on the
initial run. All 99 remaining failures block CI. Unsupported DDL
blocked 97 cases including class fixtures for arrays, domains, intervals
and multiple constraints. Two extension checks initially failed reading pg_extension. They now skip
because btree_gist is absent. Both skips still block CI.
The full run requires every collected VEDB case to pass. Some tests exercise client-side parsing only.

The setup JSON records extension installation separately. The PostgreSQL
test harness normally installs citext and hstore at startup and warns
about idle transactions via pg_backend_pid() before dropping tables.
VEDB rejects those operations. For VEDB the plugin uses SQLAlchemy's
default provisioning callbacks for those two hooks after recording
extension attempts. The source, dialect and test assertions are unchanged.

The full JSON preserves upstream node IDs and the failing phase, including
shared setup failures. When psycopg returns an error the plugin replays
the wire SQL and original parameter OIDs, formats and bytes through
libpq in a fresh transaction and rolls it back. The two SQLSTATEs can
differ when fixture changes are uncommitted. Review the pytest log for
assertion failures without a database error.
