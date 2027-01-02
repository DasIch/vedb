"""Measure the selected REL_18_7 cases and the live PostgreSQL 18 catalog surface."""
from collections import Counter, defaultdict
from difflib import unified_diff
from pathlib import Path
import subprocess
import sys

import pytest
from psycopg import pq

from comparison import observe
from sessions import session


ROOT = Path(__file__).with_name("catalog")
REPORT = Path("target/catalog-matrix")
INVENTORY = """
SELECT quote_ident(n.nspname) || '.' || quote_ident(c.relname),
       c.relkind, quote_ident(a.attname), format_type(a.atttypid, a.atttypmod)
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_attribute a ON a.attrelid = c.oid
WHERE n.nspname IN ('pg_catalog', 'information_schema')
  AND c.relkind IN ('r', 'v', 'm', 'f', 'p')
  AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY n.nspname COLLATE "C", c.relname COLLATE "C", a.attnum
"""
ERRORS = {
    b"42P01": "missing-relation", b"42703": "missing-column",
    b"42883": "missing-operator-or-function", b"42501": "privilege",
    b"0A000": "unsupported-sql", b"42601": "syntax",
}


def state(result):
    code = result.error_field(pq.DiagnosticField.SQLSTATE)
    if code and code not in ERRORS:
        pytest.fail(f"unexpected SQLSTATE {code}: {result.error_message}")
    return code


def describe(conn, sql):
    result = conn.prepare(b"", sql.encode())
    if not state(result):
        result = conn.describe_prepared(b"")
    if code := state(result):
        return code, ()
    assert result.status == pq.ExecStatus.COMMAND_OK and result.nfields == 1, sql
    return None, (result.fname(0), result.ftype(0), result.fmod(0))


def inventory(pg, vedb):
    result = pg.exec_(INVENTORY.encode())
    assert result.status == pq.ExecStatus.TUPLES_OK and result.ntuples, result.error_message
    groups = defaultdict(list)
    for row in observe(result)[-1]:
        relation, kind, column, declared = (value.decode() for value in row)
        sql = f"SELECT {column} FROM {relation}"
        error, expected = describe(pg, sql)
        assert not error, (sql, error)
        error, actual = describe(vedb, sql)
        if error:
            status = f"{ERRORS[error]} {error.decode()}"
        elif expected != actual:
            status = f"wrong-field {expected!r} -> {actual!r}"
        else:
            status = "pass"
        groups[status, kind, relation].append(f"{column}:{declared}")
    return [f"{status}\t{kind} {name}\t{', '.join(columns)}"
            for (status, kind, name), columns in sorted(groups.items())]


def query(conn, sql):
    result = conn.exec_(sql.encode())
    if code := state(result):
        return code, [], []
    assert result.status == pq.ExecStatus.TUPLES_OK, (sql, result.error_message)
    _, _, _, fields, rows = observe(result)
    return None, fields, [tuple(row) for row in rows]


def compare(expected, actual):
    code, fields, rows = actual
    if code != expected[0]:
        return f"{ERRORS[code]} {code.decode()}" if code else "missing-error"
    if fields != expected[1]:
        return "wrong-fields"
    if Counter(rows) != Counter(expected[2]):
        return "wrong-rows"
    return "pass"


def identities(conn):
    # Resolve each allocated OID independently by name before checking either link.
    ids = {}
    for kind, source, name in (("table", "pg_class", "relname"), ("type", "pg_type", "typname")):
        code, fields, rows = query(conn, f"SELECT oid FROM {source} WHERE {name}='matrix_tbl'")
        assert not code and fields[0][1] == 26 and len(rows) == 1, (source, code, fields, rows)
        oid = rows[0][0]
        assert int(oid) >= 16384, (source, oid)
        ids[kind] = oid
    return ids


def cases(pg, vedb, details):
    targets = (pg, vedb)
    # Force different allocation histories so direct OID equality would fail.
    padding = pg.exec_(b"CREATE TABLE pg_padding_for_matrix (a int)")
    assert padding.status == pq.ExecStatus.COMMAND_OK, padding.error_message
    for conn in targets:
        result = conn.exec_(b"CREATE TABLE matrix_tbl (id int)")
        assert result.status == pq.ExecStatus.COMMAND_OK, result.error_message
    ids = [identities(conn) for conn in targets]
    status = {}

    def check(name, sql, *, links=(), count=1, requires=(), expected_code=None):
        pair = []
        for conn, identity in zip(targets, ids):
            statement = sql.format(table=int(identity["table"]))
            code, fields, rows = query(conn, statement)
            server = "PG" if conn is pg else "VEDB"
            details.append(f"{server} {name} {statement!r} {(code, fields, rows)!r}")
            for index, kind in links:
                for row in rows:
                    assert row[index] == identity[kind], (statement, row, identity)
                rows = [row[:index] + (kind,) + row[index+1:] for row in rows]
            pair.append((code, fields, rows))
        assert pair[0][0] == expected_code and len(pair[0][2]) == count, (name, pair[0])
        outcome = compare(*pair)
        if outcome == "pass" and any(status[key] != "pass" for key in requires):
            outcome = "missing-positive-control"
        if name == "regex-operator" and outcome.startswith("unsupported-sql"):
            outcome = "unsupported-operator 0A000"
        status[name] = outcome

    check("int4", "SELECT oid,typname FROM pg_type WHERE typname='int4'")
    check("public", "SELECT oid,nspname FROM pg_namespace WHERE nspname='public'")
    check("table", "SELECT relname,relnamespace,reltype FROM pg_class WHERE relname='matrix_tbl'",
          links=[(2, "type")])
    check("row-type", "SELECT typname,typrelid FROM pg_type WHERE typname='matrix_tbl'",
          links=[(1, "table")])
    check("attribute", "SELECT attrelid,atttypid FROM pg_attribute WHERE attrelid={table} AND attname='id'",
          links=[(0, "table")])
    check("columns", "SELECT table_name,column_name FROM information_schema.columns WHERE table_name='matrix_tbl'")
    check("unknown-column", "SELECT no_such_field FROM pg_class", count=0, expected_code=b"42703")
    check("regex-operator", "SELECT relname FROM pg_class WHERE relname ~ '^matrix_.*'")
    check("proc", "SELECT oid,proname FROM pg_proc WHERE oid=1242")
    check("system-table", "SELECT oid,relname FROM pg_class WHERE oid=1259")
    check("system-attribute", "SELECT attname,atttypid FROM pg_attribute WHERE attrelid=1259 AND attname='oid'")
    check("index", "SELECT indexrelid FROM pg_index WHERE indexrelid=2662")
    check("oidjoins", "SELECT a.attname FROM pg_attribute a WHERE a.attrelid={table} "
          "AND NOT EXISTS (SELECT 1 FROM pg_type t WHERE t.oid=a.atttypid)",
          count=0, requires=("attribute", "int4"))
    for source, controls in [
        ("type_sanity", ("int4",)),
        ("sanity_check", ("public", "system-table", "system-attribute", "index")),
        ("opr_sanity", ("proc",)),
    ]:
        check(source, (ROOT / f"{source}.sql").read_text(), count=0, requires=controls)

    view_sql = (ROOT / "updatable_views.sql").read_text()
    for conn in targets:
        result = conn.exec_(b"CREATE VIEW ro_view1 AS SELECT DISTINCT id FROM matrix_tbl")
        if code := state(result):
            assert conn is vedb, result.error_message
            expected = query(pg, view_sql)
            assert not expected[0] and expected[2] == [(b"ro_view1", b"NO")], expected
            details.append(f"updatable_views {view_sql!r} {expected!r}")
            details.append(f"updatable_views fixture {result.error_message!r}")
            reason = "unsupported-fixture-ddl" if code == b"0A000" else ERRORS[code]
            status["updatable_views"] = f"{reason} {code.decode()}"
            break
        assert result.status == pq.ExecStatus.COMMAND_OK, result.error_message
    else:
        check("updatable_views", view_sql)
    for conn in targets:
        for ddl in [b"create schema east", b"create table east.a_b (id int primary key)",
                    b"alter table east.a_b add column v int default 5"]:
            result = conn.exec_(ddl)
            assert result.status == pq.ExecStatus.COMMAND_OK, result.error_message
    columns = (ROOT / "jdbc_columns.sql").read_text()
    for conn in targets:
        code, _, rows = query(conn, columns)
        assert not code and [row[1:5] for row in rows] == [
            (b"east", b"a_b", b"id", b"23"), (b"east", b"a_b", b"v", b"23")]
    check("jdbc-columns", columns, count=2)
    return [f"{outcome}\tcase {name}" for name, outcome in sorted(status.items())]


def gate(expected, actual):
    if actual != expected:
        pytest.fail("\n".join(unified_diff(expected, actual, "baseline", "observed", lineterm="")))


def measure(targets):
    REPORT.mkdir(parents=True, exist_ok=True)
    with session(targets[0]) as pg, session(targets[1]) as vedb:
        assert 180000 <= pg.server_version < 190000, pg.server_version
        details = [f"REL_18_7 PG={pg.server_version} VEDB={vedb.server_version}"]
        matrix = inventory(pg, vedb)
        matrix.extend(cases(pg, vedb, details))
    for exclusion in (ROOT / "exclusions.tsv").read_text().splitlines():
        category, location, statement, fixture, expected, reason = exclusion.split("\t")
        assert all((category, location, statement, fixture, expected, reason))
        matrix.append(f"excluded {category}\t{location}")
    (REPORT / "observations.txt").write_text("\n".join(details) + "\n")
    (REPORT / "matrix.tsv").write_text("\n".join(matrix) + "\n")


def test_matrix(targets):
    # Bound even blocking libpq calls. The parent owns both disposable servers.
    subprocess.run([sys.executable, __file__, *targets], check=True, timeout=90)
    actual = (REPORT / "matrix.tsv").read_text().splitlines()
    gate((ROOT / "baseline.tsv").read_text().splitlines(), actual)
    gaps = [line for line in actual if not line.startswith(("pass\t", "excluded "))]
    assert not gaps, f"{len(gaps)} failing groups, see {REPORT}/matrix.tsv"


@pytest.mark.parametrize("fields,rows", [
    ([26], [(b"2200",)]), ([23], [(b"2200",), (None,)]),
    ([26], [(b"2200",), (b"2200",)]), ([26], [(b"2200",), (b"",)]),
])
def test_regression(fields, rows):
    reference = (None, [26], [(b"2200",), (None,)])
    with pytest.raises(pytest.fail.Exception):
        gate(["pass"], [compare(reference, (None, fields, rows))])


def test_skip():
    with pytest.raises(pytest.fail.Exception):
        gate(["pass", "missing-column"], ["pass"])


def test_sqlstates():
    assert compare((None, [], []), (b"42501", [], [])) == "privilege 42501"
    assert compare((None, [], []), (b"42883", [], [])) == "missing-operator-or-function 42883"


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("catalog verification requires assertions")
    measure(sys.argv[1:])
