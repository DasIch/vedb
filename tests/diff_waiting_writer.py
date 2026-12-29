"""Run cargo build --locked then python3 -m pytest tests/diff_waiting_writer.py."""
import pytest

from sessions import finish, run, send, session, wait_for


def race(target, pg, isolation, end):
    with session(target) as a, session(target) as b, session(target) as observer:
        assert run(a, "CREATE TABLE t(v int)") == b"CREATE TABLE"
        assert run(a, "INSERT INTO t VALUES (0)") == b"INSERT 0 1"
        for conn in (a, b):
            assert run(conn, f"BEGIN ISOLATION LEVEL {isolation}") == b"BEGIN"
            assert run(conn, "SELECT v FROM t") == b"0"
        assert run(a, "UPDATE t SET v=1 WHERE v=0") == b"UPDATE 1"
        send(b, "UPDATE t SET v=2 WHERE v=0", False)
        wait_for(observer, b, a, pg)
        assert run(a, end) == end.encode()
        update = finish(b)
        tag = run(b, "ROLLBACK" if update == b"40001" else "COMMIT")
        rows = observer.exec_(b"SELECT v FROM t")
        assert rows.ntuples == 1, rows.error_message
        return update, tag, rows.get_value(0, 0)


@pytest.mark.parametrize("isolation", ["READ COMMITTED", "REPEATABLE READ"])
@pytest.mark.parametrize("end", ["COMMIT", "ROLLBACK"])
def test_waiting_writer(targets, isolation, end):
    pg, vedb = targets
    expected = race(pg, True, isolation, end)
    actual = race(vedb, False, isolation, end)
    assert actual == expected
    if end == "ROLLBACK":
        assert actual == (b"UPDATE 1", b"COMMIT", b"2")
    elif isolation == "READ COMMITTED":
        assert actual == (b"UPDATE 0", b"COMMIT", b"1")
    else:
        assert actual == (b"40001", b"ROLLBACK", b"1")
