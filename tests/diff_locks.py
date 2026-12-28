"""Compare table lock conflicts and synchronized wait schedules via libpq."""
import itertools
import select
import time
from contextlib import contextmanager, ExitStack

from psycopg import pq
from visibility import servers


MODES = ("ACCESS SHARE", "ROW SHARE", "ROW EXCLUSIVE", "SHARE UPDATE EXCLUSIVE",
         "SHARE", "SHARE ROW EXCLUSIVE", "EXCLUSIVE", "ACCESS EXCLUSIVE")


@contextmanager
def session(target):
    conn = pq.PGconn.connect(f"{target} user=postgres dbname=postgres sslmode=disable".encode())
    assert conn.status == pq.ConnStatus.OK, conn.error_message
    try:
        yield conn
    finally:
        conn.finish()


def run(conn, sql, extended=False):
    result = conn.exec_params(sql.encode(), []) if extended else conn.exec_(sql.encode())
    return outcome(result)


def outcome(result):
    code = result.error_field(pq.DiagnosticField.SQLSTATE)
    if code:
        return code
    if result.ntuples:
        return result.get_value(0, 0)
    return result.command_status


def send(conn, sql, extended):
    if extended:
        conn.send_query_params(sql.encode(), [])
    else:
        conn.send_query(sql.encode())


def finish(conn):
    deadline = time.monotonic() + 5
    while conn.is_busy():
        remaining = max(0, deadline - time.monotonic())
        assert select.select([conn.socket], [], [], remaining)[0], "query timeout"
        conn.consume_input()
    result = conn.get_result()
    assert conn.get_result() is None
    return outcome(result)


def matrix(target, extended):
    with session(target) as holder, session(target) as waiter:
        def execute(c, sql):
            return run(c, sql, extended)

        yield execute(waiter, "SHOW lock_timeout")
        yield execute(waiter, "LOCK TABLE a")
        yield execute(waiter, "SET lock_timeout = '20ms'")
        for left, right in itertools.product(MODES, repeat=2):
            assert execute(holder, "BEGIN") == b"BEGIN"
            assert execute(holder, f"LOCK TABLE a IN {left} MODE") == b"LOCK TABLE"
            assert execute(waiter, "BEGIN") == b"BEGIN"
            yield left, right, execute(waiter, f"LOCK TABLE a IN {right} MODE NOWAIT")
            assert execute(waiter, "ROLLBACK") == b"ROLLBACK"
            assert execute(holder, "ROLLBACK") == b"ROLLBACK"
        assert execute(holder, "BEGIN") == b"BEGIN"
        assert execute(holder, "LOCK TABLE a IN SHARE MODE") == b"LOCK TABLE"
        yield execute(waiter, "SELECT * FROM a")
        yield execute(waiter, "INSERT INTO a VALUES (1)")
        assert execute(holder, "LOCK TABLE a") == b"LOCK TABLE"
        yield execute(waiter, "SHOW lock_timeout")
        start = time.monotonic()
        code = execute(waiter, "SELECT * FROM a")
        assert time.monotonic() - start >= 0.015
        yield code
        yield execute(holder, "COMMIT")


def wait_for(observer, waiter, blocker, pg):
    name = "pg_blocking_pids" if pg else "vedb_blocking_pids"
    deadline = time.monotonic() + 5
    while True:
        actual = run(observer, f"SELECT {name}({waiter.backend_pid})").strip(b"{}")
        if str(blocker.backend_pid).encode() in actual.split(b","):
            return
        assert time.monotonic() < deadline, (actual, waiter.backend_pid, blocker.backend_pid)
        time.sleep(0.005)


def deadlock(target, extended, pg):
    with session(target) as a, session(target) as b, session(target) as observer:
        for i, (conn, table) in enumerate([(a, "a"), (b, "b")]):
            assert run(conn, "BEGIN", extended) == b"BEGIN"
            assert run(conn, f"LOCK TABLE {table}", extended) == b"LOCK TABLE"
            assert run(conn, f"INSERT INTO {table} VALUES ({i})", extended) == b"INSERT 0 1"
        send(a, "LOCK TABLE b", extended)
        wait_for(observer, a, b, pg)
        send(b, "LOCK TABLE a", extended)
        codes = [finish(a), finish(b)]
        assert sorted(codes) == [b"40P01", b"LOCK TABLE"], codes
        for conn, code in zip((a, b), codes):
            if code == b"40P01":
                assert run(conn, "SELECT 1", extended) == b"25P02"
                assert run(conn, "ROLLBACK", extended) == b"ROLLBACK"
            else:
                assert run(conn, "COMMIT", extended) == b"COMMIT"
        for table, code in zip(("a", "b"), codes):
            assert run(observer, f"SELECT * FROM {table}") == (
                b"SELECT 0" if code == b"40P01" else (b"0" if table == "a" else b"1"))


def progress(target, extended):
    with session(target) as holder, session(target) as observer, ExitStack() as clients:
        assert run(holder, "BEGIN") == b"BEGIN"
        assert run(holder, "LOCK TABLE a") == b"LOCK TABLE"
        waiters = [clients.enter_context(session(target)) for _ in range(32)]
        for conn in waiters:
            send(conn, "SELECT * FROM a", extended)
        for waiter in waiters:
            wait_for(observer, waiter, holder, False)
        cancel = waiters[0].cancel_conn()
        cancel.blocking()
        cancel.finish()
        assert finish(waiters[0]) == b"57014"
        assert run(observer, f"SELECT vedb_blocking_pids({waiters[0].backend_pid})") == b""
        pid = waiters[1].backend_pid
        waiters[1].finish()
        deadline = time.monotonic() + 5
        while run(observer, f"SELECT vedb_blocking_pids({pid})"):
            assert time.monotonic() < deadline, "disconnected waiter still queued"
        wait_for(observer, waiters[2], holder, False)
        assert run(holder, "COMMIT", extended) == b"COMMIT"
        for waiter in waiters[2:]:
            assert finish(waiter) in (b"SELECT 0", b"0")

        # A disconnect while waiting also releases earlier grants.
        with session(target) as doomed:
            for conn, table in ((holder, "a"), (doomed, "b")):
                assert run(conn, "BEGIN", extended) == b"BEGIN"
                assert run(conn, f"LOCK TABLE {table}", extended) == b"LOCK TABLE"
            send(doomed, "LOCK TABLE a", extended)
            wait_for(observer, doomed, holder, False)
            send(waiters[2], "SELECT * FROM b", extended)
            wait_for(observer, waiters[2], doomed, False)
        assert finish(waiters[2]) in (b"SELECT 0", b"1")
        assert run(holder, "ROLLBACK", extended) == b"ROLLBACK"


if __name__ == "__main__":
    for extended in (False, True):
        with servers() as targets:
            for target in targets:
                with session(target) as c:
                    for table in ("a", "b"):
                        assert run(c, f"CREATE TABLE {table} (v int)") == b"CREATE TABLE"
            for left, right in zip(*(matrix(t, extended) for t in targets), strict=True):
                assert left == right, (left, right)
            for i, target in enumerate(targets):
                deadlock(target, extended, i == 0)
            progress(targets[1], extended)
