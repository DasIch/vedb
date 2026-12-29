"""Compare DELETE command tags and rechecks after waiting for another writer."""
from diff_locks import finish, run, send, session, wait_for
from visibility import servers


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


if __name__ == "__main__":
    with servers() as targets:
        for i, target in enumerate(targets):
            for extended in [False, True]:
                for outcome in ["COMMIT", "ROLLBACK"]:
                    recheck(target, i == 0, extended, outcome)
            batches(target)
