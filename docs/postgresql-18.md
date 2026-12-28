# Migrating from PostgreSQL 18

## VEDB 0.1.0 development build ae8011e

Use this snapshot for trusted local workloads only. Block migration if your
application needs authenticated connections, prepared statements, multiple
columns or SERIALIZABLE isolation. Treat any unverified requirement as a
blocker until you reproduce it on the target build.

The checks used PostgreSQL, psql and libpq **18.7** with psycopg **3.3.11**.
Only visibility compares both servers. Other checks exercise VEDB directly.

| Area | Observations and limits | Evidence |
| --- | --- | --- |
| Startup | Primary and follower accept protocol 3.0 startup for `postgres` even with another user. Omitting the database uses the user name. A missing database gives `3D000` and disconnects. Accepted cases check the first response only. | [Election, check_database](../tests/election.py) |
| Protocol | Single statements work through simple query. Two SELECTs in one request give `0A000`. Extended queries, binary parameters, authentication and TLS are outside this verified subset. | [psql](../tests/psql.sh), [probe](#probe) |
| Types and SQL | `SELECT 42` reports int4 (OID 23). CREATE TABLE, INSERT, named and star scans work with one integer column. Its name and value survive a killed server. NULL and text literal probes give `0A000`. | [psql](../tests/psql.sh), [probe](#probe) |
| Errors | `SELECT 1 + 1` gives `0A000`, then the same session returns 42. Missing relation and column cases match PostgreSQL for SQLSTATE and cursor position. General expressions and catalog discovery remain unverified. | [psql](../tests/psql.sh), [visibility, check_relation_errors](../tests/visibility.py) |
| READ COMMITTED | Two sessions see their own inserts and subsequent statements see intervening commits. Row multisets, command tags, errors and transaction state match across commits, rollbacks and failed transactions. No ordering guarantee or coverage of conflicting updates. | [Visibility, seeds 0–31](../tests/visibility.py) |
| Other isolation | Explicit REPEATABLE READ and SERIALIZABLE give `0A000`. Block migration until each required level passes differential tests. Savepoint recovery remains unverified. | [Probe](#probe) |
| Extensions | Both tested CREATE EXTENSION forms give `0A000`. Extension dependencies are [excluded](adr/003-extension-boundary.md). Catalog state after rollback remains unverified. | [Probe](#probe) |
| Replica reads | A paused follower returns older results. A write there gives `25006`, then a read gives `25P02` until rollback. Use the primary for fresh reads. | [Election, lagging_replica](../tests/election.py) |
| Reconnect | A new connection to the elected primary sees an acknowledged insert. Cutting the COMMIT reply allows either both subsequent inserts or neither, including after restart. Reconnect and reconcile before retrying. Blind replay can duplicate writes. Session resumption is unverified. | [Election, cut_commit and failover sequence](../tests/election.py) |

## Reproduce

Check out the revision above. Follow the [build prerequisites](../README.md)
and run as a non-root user with the PostgreSQL 18 tools on PATH and
`psycopg[binary]==3.3.11` in the active Python environment.

```sh
git rev-parse HEAD
psql --version
initdb --version
python -c 'import psycopg as p; print(p.__version__, p.pq.version())'
cargo build --locked
bash tests/psql.sh
python tests/visibility.py
python tests/election.py
```

All three suites passed. The psql script deliberately triggers an error and
kills a process. Visibility completed seeds 0 through 31. Replay one with
`python tests/visibility.py 7`. Election ran once on loopback with three
voters. It checks the allowed outcomes without forcing both to occur.

### Probe

Run from the same directory. The first query printed 23 and every
remaining query printed `b'0A000'`.

```sh
PYTHONPATH=tests python -B <<'PY'
from visibility import servers, pq
with servers() as (_, target):
    conn = pq.PGconn.connect(f"{target} user=postgres dbname=postgres sslmode=disable".encode())
    for sql in ("SELECT 42", "SELECT 1; SELECT 2", "BEGIN ISOLATION LEVEL SERIALIZABLE",
                "BEGIN ISOLATION LEVEL REPEATABLE READ", "CREATE EXTENSION hstore",
                "CREATE EXTENSION IF NOT EXISTS hstore", "SELECT NULL", "SELECT 'text'"):
        result = conn.exec_(sql.encode())
        print(sql, result.error_field(pq.DiagnosticField.SQLSTATE) or result.ftype(0))
    conn.finish()
PY
```

## Updating for a release

1. Preserve the previous snapshot and record the candidate tag or commit,
   package version, PostgreSQL tools, libpq and psycopg versions.
2. Run the suites and probe on that revision. Record failures, skipped
   checks and failing seeds. Link each new claim to a reproducible case.
3. Reassess blockers under the [compatibility contract](adr/001-compatibility-boundary.md)
   and [SQL front end decision](adr/002-sql-front-end.md). Keep exclusions
   separate from untested cases. Update the README link for the release.
