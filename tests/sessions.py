"""libpq sessions and synchronization for concurrent SQL tests."""
from contextlib import contextmanager
import select
import time

from psycopg import pq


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


def wait_for(observer, waiter, blocker, pg):
    name = "pg_blocking_pids" if pg else "vedb_blocking_pids"
    deadline = time.monotonic() + 5
    while True:
        actual = run(observer, f"SELECT {name}({waiter.backend_pid})").strip(b"{}")
        if str(blocker.backend_pid).encode() in actual.split(b","):
            return
        assert time.monotonic() < deadline, (actual, waiter.backend_pid, blocker.backend_pid)
        time.sleep(0.005)
