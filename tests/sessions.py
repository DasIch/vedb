"""libpq sessions and synchronization for concurrent SQL tests."""
from contextlib import contextmanager
import select
import socket
import struct
import time

from psycopg import pq
from wire import packet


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


@contextmanager
def suspended_column(conn, query):
    """Fetch one non-null text field, then append remaining rows on exit."""
    assert run(conn, "BEGIN") == b"BEGIN"
    assert conn.prepare(b"scan", query).status == pq.ExecStatus.COMMAND_OK
    # libpq has no Execute(maxRows). Keep the transaction open after Sync
    # for a fresh READ COMMITTED statement on the same connection.
    with socket.fromfd(conn.socket, socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(4)
        with sock.makefile("rb") as stream:
            def receive(tag):
                actual = stream.read(1)
                size, = struct.unpack("!I", stream.read(4))
                data = stream.read(size - 4)
                assert actual == tag, (actual, tag, data)
                return data

            def value():
                data = receive(b"D")
                assert struct.unpack_from("!Hi", data) == (1, len(data) - 6)
                return data[6:]

            sock.sendall(packet(b"B", b"p\0scan\0" + bytes(6))
                         + packet(b"E", b"p\0" + struct.pack("!i", 1)) + packet(b"H"))
            receive(b"2")
            values = [value()]
            receive(b"s")
            yield values
            sock.sendall(packet(b"E", b"p\0" + bytes(4)) + packet(b"S"))
            while stream.peek(1)[:1] == b"D":
                values.append(value())
            receive(b"C")
            assert receive(b"Z") == b"T"
