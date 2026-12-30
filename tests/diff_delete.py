"""Compare DELETE command tags and rechecks after waiting for another writer."""
import pytest

from sessions import finish, run, send, session, suspended_column, wait_for


def recheck(target, pg, extended, outcome):
    with session(target) as writer, session(target) as waiter, session(target) as observer:
        assert run(writer, "CREATE TABLE t(v int)") == b"CREATE TABLE"
        assert run(writer, "INSERT INTO t VALUES (1)") == b"INSERT 0 1"
        assert run(writer, "BEGIN") == b"BEGIN"
        assert run(writer, "UPDATE t SET v=2 WHERE v=1") == b"UPDATE 1"
        send(waiter, "DELETE FROM t WHERE v=1", extended)
        wait_for(observer, waiter, writer, pg)
        assert run(observer, "INSERT INTO t VALUES (1)") == b"INSERT 0 1"
        assert run(writer, outcome) == outcome.encode()
        tag = finish(waiter)
        assert tag == (b"DELETE 0" if outcome == "COMMIT" else b"DELETE 1"), tag
        rows = observer.exec_(b"SELECT v FROM t ORDER BY v")
        assert [rows.get_value(i, 0) for i in range(rows.ntuples)] == (
            [b"1", b"2"] if outcome == "COMMIT" else [b"1"])
        assert run(observer, "DROP TABLE t") == b"DROP TABLE"


def batches(target):
    with session(target) as reader, session(target) as writer:
        assert run(writer, "CREATE TABLE t(k int)") == b"CREATE TABLE"
        for k in range(70):
            assert run(writer, f"INSERT INTO t VALUES ({k})") == b"INSERT 0 1"
        assert run(reader, "BEGIN ISOLATION LEVEL REPEATABLE READ") == b"BEGIN"
        assert reader.exec_(b"SELECT k FROM t").ntuples == 70
        for outcome in ("ROLLBACK", "COMMIT"):
            assert run(writer, "BEGIN") == b"BEGIN"
            assert run(writer, "DELETE FROM t", True) == b"DELETE 70"
            assert run(writer, "DELETE FROM t") == b"DELETE 0"
            assert run(writer, outcome) == outcome.encode()
            assert reader.exec_(b"SELECT k FROM t").ntuples == 70
            assert writer.exec_(b"SELECT k FROM t").ntuples == (70 if outcome == "ROLLBACK" else 0)
        assert run(reader, "DELETE FROM t WHERE k=69") == b"40001"


@pytest.mark.parametrize("outcome", ["COMMIT", "ROLLBACK"])
def test_delete_recheck(targets, extended, outcome):
    for i, target in enumerate(targets):
        recheck(target, i == 0, extended, outcome)


def test_delete_batches(targets):
    for target in targets:
        batches(target)


@pytest.mark.parametrize("outcome", ["COMMIT", "ROLLBACK"])
def test_delete_unread_row(targets, outcome):
    indexed = b"SELECT k FROM t WHERE k>=1"
    heap = b"SELECT k FROM t WHERE k+0>=1"
    original = [b"1", b"2", b"3"]
    for target in targets:
        with session(target) as a, session(target) as b, session(target) as writer:
            assert run(writer, "CREATE TABLE t(k int)") == b"CREATE TABLE"
            for k in range(4):
                assert run(writer, f"INSERT INTO t VALUES ({k})") == b"INSERT 0 1"
            with suspended_column(a, indexed) as keys, suspended_column(b, heap) as rows:
                # The two scans may return different first rows without ORDER BY.
                unread = next(k for k in original if k not in keys + rows)
                assert run(writer, "BEGIN") == b"BEGIN"
                assert run(writer, f"DELETE FROM t WHERE k={int(unread)}") == b"DELETE 1"
                assert run(writer, outcome) == outcome.encode()
            assert sorted(keys) == sorted(rows) == original
            expected = [k for k in original if outcome == "ROLLBACK" or k != unread]
            for conn, query in [(a, indexed), (b, heap)]:
                result = conn.exec_(query)
                assert sorted(result.get_value(i, 0) for i in range(result.ntuples)) == expected
                assert run(conn, "ROLLBACK") == b"ROLLBACK"
