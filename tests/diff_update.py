"""Synchronize READ COMMITTED row waits and suspended portals with PG18."""
import random
import socket
import struct
import pytest

from sessions import finish, run, send, session, wait_for
from wire import packet


def schedule(target, pg, extended, isolation, outcome):
    with session(target) as a, session(target) as b, session(target) as c:
        assert run(a, "CREATE TABLE t(v int)") == b"CREATE TABLE"
        assert run(a, "INSERT INTO t VALUES (1)") == b"INSERT 0 1"
        for conn in [a, b]:
            assert run(conn, f"BEGIN ISOLATION LEVEL READ {isolation}") == b"BEGIN"
        assert run(a, "UPDATE t SET v=2 WHERE v=1", extended) == b"UPDATE 1"
        assert run(a, "SELECT v FROM t") == b"2"
        assert run(b, "SELECT v FROM t") == b"1"
        send(b, "UPDATE t SET v=3 WHERE v=1", extended)
        wait_for(c, b, a, pg)
        # New matches during the wait do not join B's statement snapshot.
        assert run(c, "INSERT INTO t VALUES (1)") == b"INSERT 0 1"
        assert run(a, outcome) == outcome.encode()
        tag = finish(b)
        assert tag == (b"UPDATE 0" if outcome == "COMMIT" else b"UPDATE 1"), tag
        assert run(b, "COMMIT") == b"COMMIT"
        rows = c.exec_(b"SELECT * FROM t")
        assert sorted(rows.get_value(i, 0) for i in range(rows.ntuples)) == [
            b"1", b"2" if outcome == "COMMIT" else b"3"]
        assert run(c, "DROP TABLE t") == b"DROP TABLE"


def generated(target):
    rng = random.Random(76)
    with session(target) as conn:
        assert run(conn, "CREATE TABLE t(a int, b int)") == b"CREATE TABLE"
        for k in range(10):
            assert run(conn, f"INSERT INTO t VALUES ({k}, NULL)") == b"INSERT 0 1"
        for _ in range(32):
            a, b = rng.sample(["a", "b", "NULL", str(rng.randint(-9, 9))], 2)
            cond = rng.choice(["a IS NULL", "a IS NOT NULL", "a=b", "b IS NULL",
                               f"a < {rng.randint(-5, 5)}", "missing=0"])
            sql = f"UPDATE t SET a={a}, b={b} WHERE {cond}"
            yield sql, run(conn, sql, rng.choice([False, True]))
            rows = conn.exec_(b"SELECT a,b FROM t")
            assert rows.ntuples == 10
            yield sql, sorted(repr((rows.get_value(i, 0), rows.get_value(i, 1))) for i in range(10))
        assert run(conn, "DROP TABLE t") == b"DROP TABLE"


def portal(target):
    with session(target) as a, session(target) as b:
        assert run(a, "CREATE TABLE t(k int, v text)") == b"CREATE TABLE"
        for k in (1, 2):
            assert run(a, f"INSERT INTO t VALUES ({k},'old')") == b"INSERT 0 1"
        assert run(a, "BEGIN") == b"BEGIN"
        assert a.prepare(b"scan", b"SELECT v FROM t").command_status is not None
        with socket.fromfd(a.socket, socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(4)
            with sock.makefile("rb") as stream:
                sock.sendall(packet(b"B", b"p\0scan\0" + bytes(6)))
                for expected in [b"s", b"C"]:
                    sock.sendall(packet(b"E", b"p\0" + struct.pack("!i", int(expected == b"s")))
                                 + packet(b"H"))
                    values = []
                    while True:
                        tag = stream.read(1)
                        data = stream.read(struct.unpack("!I", stream.read(4))[0] - 4)
                        assert tag != b"E", data
                        if tag == b"D":
                            values.append(data[6:])
                        if tag == expected:
                            break
                    assert values == [b"old"], values
                    if expected == b"s":
                        for k in (1, 2):
                            assert run(b, f"UPDATE t SET v='{'x' * 3000}' WHERE k={k}") == b"UPDATE 1"


def repeatable_batches(target):
    with session(target) as reader, session(target) as writer:
        def check(conn, start):
            rows = conn.exec_(b"SELECT k FROM batch_rows")
            assert rows.ntuples == 70, rows.error_message
            assert sorted(int(rows.get_value(i, 0)) for i in range(70)) == list(range(start, start + 70))

        assert run(writer, "CREATE TABLE batch_rows(k int)") == b"CREATE TABLE"
        for k in range(70):
            assert run(writer, f"INSERT INTO batch_rows VALUES ({k})") == b"INSERT 0 1"
        assert run(reader, "BEGIN ISOLATION LEVEL REPEATABLE READ") == b"BEGIN"
        check(reader, 0)
        for outcome in ("ROLLBACK", "COMMIT"):
            assert run(writer, "BEGIN") == b"BEGIN"
            assert run(writer, "UPDATE batch_rows SET k=k+100") == b"UPDATE 70"
            check(writer, 100)
            check(reader, 0)
            assert run(writer, outcome) == outcome.encode()
            check(reader, 0)
            check(writer, 100 if outcome == "COMMIT" else 0)
        # A conflicting row in the second physical batch must fail the statement.
        assert run(reader, "UPDATE batch_rows SET k=0 WHERE k=69") == b"40001"
        assert run(reader, "ROLLBACK") == b"ROLLBACK"
        check(reader, 100)


def test_generated_updates(targets):
    for pg, vedb in zip(*(generated(t) for t in targets), strict=True):
        assert pg == vedb


@pytest.mark.parametrize("isolation", ["COMMITTED", "UNCOMMITTED"])
@pytest.mark.parametrize("outcome", ["COMMIT", "ROLLBACK"])
def test_update_after_wait(targets, extended, isolation, outcome):
    for i, target in enumerate(targets):
        schedule(target, i == 0, extended, isolation, outcome)


def test_repeatable_batches(targets):
    for target in targets:
        repeatable_batches(target)


def test_suspended_portal(targets):
    for target in targets:
        portal(target)
