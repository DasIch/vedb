"""PostgreSQL reference observations for differential tests."""
from psycopg import pq


def observe(result):
    fields = [(result.fname(i), result.ftype(i), result.fsize(i), result.fmod(i),
               result.fformat(i)) for i in range(result.nfields)]
    return (result.status, result.command_status, result.error_field(pq.DiagnosticField.SQLSTATE),
            fields, [[result.get_value(i, j) for j in range(result.nfields)]
                     for i in range(result.ntuples)])


def extended_result(conn, result):
    fields = [(result.fname(i), result.ftype(i), result.fsize(i), result.fmod(i),
               result.fformat(i)) for i in range(result.nfields)]
    return (result.status, result.command_status, result.error_field(pq.DiagnosticField.SQLSTATE),
            [result.param_type(i) for i in range(result.nparams)], fields,
            [result.get_value(i, 0) for i in range(result.ntuples)], conn.transaction_status)


def query_result(conn, sql):
    result = conn.exec_(sql.encode())
    fields = [(result.fname(i), result.ftype(i), result.fsize(i), result.fmod(i),
               result.fformat(i)) for i in range(result.nfields)]
    return (result.status, result.command_status, result.error_field(pq.DiagnosticField.SQLSTATE),
            result.error_field(pq.DiagnosticField.STATEMENT_POSITION), fields,
            [[result.get_value(i, j) for j in range(result.nfields)] for i in range(result.ntuples)])


def check(conns, sql, seed):
    def compare(candidate):
        return [query_result(c, candidate) for c in conns]

    pg, vedb = compare(sql)
    if pg == vedb:
        return
    original = sql
    # Delete one code point at a time, retaining the SELECT prefix and the
    # mismatch class (including SQLSTATEs for position-only mismatches).
    for i in reversed(range(len("SELECT "), len(sql))):
        candidate = sql[:i] + sql[i+1:]
        p, v = compare(candidate)
        if p != v and (p[2], v[2]) == (pg[2], vedb[2]):
            sql, pg, vedb = candidate, p, v
    raise AssertionError(f"seed={seed} original={original!r} shrunk={sql!r} PG={pg} VEDB={vedb}")
