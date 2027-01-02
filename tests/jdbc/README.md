# Stock pgJDBC metadata comparison

Run from the root of a [visibility-ready checkout](../../docs/environment.md)
with a JDK, PostgreSQL 18 tools, OpenSSL and the unmodified pgJDBC 42.7.7 jar.
The runner checks the hash before invoking Java.

```sh
./scripts/doctor --bootstrap --check visibility
mkdir -p target/jdbc
curl -fsSL https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.7/postgresql-42.7.7.jar -o target/jdbc/driver.jar
.venv/bin/python tests/jdbc/check.py target/jdbc/driver.jar
.venv/bin/python -m pytest -q tests/diff_builtin_types.py tests/diff_catalog_matrix.py
```

The runner creates a fresh PostgreSQL 18 cluster and three loopback VEDB
voters. Both use generated SCRAM credentials. Set the driver's minimum
server version to 18 to send the application name in startup. The client
compares labels, JDBC type names, values, column nullability, defaults,
key positions and index metadata. A wildcard decoy distinguishes the
escaped underscore from a match on any character. The escaped percent
must match no table. A single connection observes a rolled-back rename
and a committed rename. New connections repeat discovery as administrator
and as a login with SELECT only on public.visible.

VEDB currently hides ungranted tables from catalog scans. PostgreSQL still
lists them. This is a known gap under [ADR 022](../../docs/adr/022-access-control.md). The comparison
removes precisely the east and west rows from the restricted PostgreSQL
result and requires the public grant to remain visible.

The initial PostgreSQL pass writes its single-line extended SELECTs and
the missing-type bind to `target/jdbc/statements.txt`. Replaying these
25 queries via libpq compares SQLSTATE, tags, field descriptors, NULLs
and rows. Only results without ORDER BY ignore order. The
[catalog matrix](../catalog/README.md) independently checks the captured
getColumns query against the same schema, table, column and type OIDs.
The built-in type comparison covers the bulk JDBC and Debezium type
queries, enum aggregation and typed empty enum and domain results.
[Connector progress](../../docs/debezium.md) tracks replication separately.

This covers the supported single-column primary key on an empty table.
The pg_class estimates are initial logical values. An ordinary logical
index reports one page and zero tuples. They do not measure VEDB storage
or track changes after writes or statistics collection. Catalog regex
support here is limited to anchored literal alphanumeric and underscore
prefixes. The window supports one row_number over a single partition key
and ascending sort key without set-returning projections. Catalog star
expansion requires a single derived table. UNION ALL in derived tables
requires matching column counts and types. Apply ORDER BY and LIMIT
in the enclosing SELECT.
