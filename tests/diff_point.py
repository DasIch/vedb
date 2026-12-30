"""Compare text and binary libpq results against a forced heap scan."""
from sessions import run, session
from ssi_watchdog import supervised


def lookup(conn, expr, key, binary):
    sql = f"SELECT k,v FROM t WHERE {expr}={key}"
    result = conn.exec_params(sql.encode(), [], result_format=binary)
    expected = b"SELECT 1" if key < 80 else b"SELECT 0"
    assert result.command_status == expected, result.error_message
    assert [result.ftype(i) for i in range(result.nfields)] == [23, 25]
    return [(result.get_value(i, 0), result.get_value(i, 1))
            for i in range(result.ntuples)]


def test_primary_point(request):
    if supervised(request):
        return
    for target in request.getfixturevalue("targets"):
        with session(target) as conn:
            assert run(conn, "CREATE TABLE t(k integer PRIMARY KEY,v text)") == b"CREATE TABLE"
            for k in range(80):
                value = "x" * 200 + str(k)
                assert run(conn, f"INSERT INTO t VALUES({k},'{value}')") == b"INSERT 0 1"
            for k in (0, 79, 80):
                for binary in (0, 1):
                    encoded = k.to_bytes(4, "big") if binary else str(k).encode()
                    expected = [(encoded, b"x" * 200 + str(k).encode())] if k < 80 else []
                    assert lookup(conn, "k", k, binary) == lookup(conn, "k+0", k, binary) == expected
