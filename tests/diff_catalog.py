"""Compare transactional catalog visibility, stale bindings and DDL waits."""
from diff_extended import observe
from diff_locks import finish, run, send, session, wait_for
from visibility import servers


def schedule(target, extended, pg):
    with session(target) as writer, session(target) as peer, session(target) as observer:
        def execute(c, sql):
            return observe(c, c.exec_params(sql.encode(), []) if extended else c.exec_(sql.encode()))

        for conn, sql in [
            (peer, "SET lock_timeout = '50ms'"),
            (writer, "BEGIN"),
            (writer, "CREATE TABLE t(v int)"),
            (writer, "INSERT INTO t VALUES (1)"),
            (writer, "SELECT * FROM t"),
            (peer, "SELECT * FROM t"),
            (writer, "ALTER TABLE t RENAME TO private_name"),
            (peer, "SELECT * FROM t"),
            (peer, "SELECT * FROM private_name"),
            (writer, "ROLLBACK"),
            (peer, "SELECT * FROM t"),
            (writer, "BEGIN"),
            (writer, "CREATE TABLE t(v int)"),
            (writer, "INSERT INTO t VALUES (2)"),
            (writer, "COMMIT"),
            (peer, "SELECT * FROM t"),
        ]:
            yield sql, execute(conn, sql)
        yield "prepare", observe(peer, peer.prepare(b"scan", b"SELECT * FROM t"))
        for outcome in ("ROLLBACK", "COMMIT"):
            for conn, sql in [
                (writer, "BEGIN"),
                (writer, "ALTER TABLE t RENAME TO u"),
                (writer, "INSERT INTO u VALUES (3)"),
                (writer, "SELECT * FROM u"),
                (peer, "SELECT * FROM u"),
                (peer, "SELECT * FROM t"),
                (writer, outcome),
                (peer, "SELECT * FROM u"),
            ]:
                yield sql, execute(conn, sql)
            yield "prepared", observe(peer, peer.exec_prepared(b"scan", []))
        for conn, sql in [
            (writer, "BEGIN"),
            (writer, "DROP TABLE u"),
            (writer, "SELECT * FROM u"),
            (writer, "COMMIT"),
            (peer, "SELECT * FROM u"),
            (writer, "BEGIN"),
            (writer, "DROP TABLE u"),
            (writer, "CREATE TABLE t(v int)"),
            (writer, "INSERT INTO t VALUES (4)"),
            (writer, "COMMIT"),
            (peer, "SELECT * FROM u"),
        ]:
            yield sql, execute(conn, sql)
        yield "rebound", observe(peer, peer.exec_prepared(b"scan", []))
        assert run(peer, "RESET lock_timeout") == b"RESET"
        for cancel in (True, False):
            assert run(writer, "BEGIN") == b"BEGIN"
            assert run(writer, "LOCK TABLE t IN ACCESS SHARE MODE") == b"LOCK TABLE"
            send(peer, "ALTER TABLE t RENAME TO u", extended)
            wait_for(observer, peer, writer, pg)
            if cancel:
                handle = peer.cancel_conn()
                handle.blocking()
                handle.finish()
                assert finish(peer) == b"57014"
            assert run(writer, "ROLLBACK") == b"ROLLBACK"
            if not cancel:
                assert finish(peer) == b"ALTER TABLE"
        yield "after wait", execute(peer, "SELECT * FROM u")
        yield "incompatible", execute(writer, "CREATE TABLE t(other int)")
        yield "describe", observe(peer, peer.describe_prepared(b"scan"))
        yield "execute", observe(peer, peer.exec_prepared(b"scan", []))


if __name__ == "__main__":
    for extended in (False, True):
        with servers() as targets:
            pg, vedb = (schedule(t, extended, i == 0) for i, t in enumerate(targets))
            for expected, actual in zip(pg, vedb, strict=True):
                assert actual == expected, (extended, expected, actual)
