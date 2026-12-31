"""Compare every simple-query response and the final ReadyForQuery via libpq."""
import random

from sessions import session, run, wait_for
from psycopg import pq


def batch(c, sql):
    c.send_query(sql.encode())
    return drain(c)


def drain(c):
    events = []
    while (r := c.get_result()) is not None:
        events.append((pq.ExecStatus(r.status).name, r.command_status, r.error_field(pq.DiagnosticField.SQLSTATE),
                       r.error_field(pq.DiagnosticField.STATEMENT_POSITION),
                       [r.get_value(i, 0) for i in range(r.ntuples)]))
    return events, pq.TransactionStatus(c.transaction_status).name


def check(target, pg):
    with session(target) as holder, session(target) as waiter, session(target) as observer:
        assert run(holder, "CREATE TABLE a(v int)") == b"CREATE TABLE"
        assert run(holder, "CREATE TABLE b(v int)") == b"CREATE TABLE"
        assert run(holder, "BEGIN") == b"BEGIN"
        assert run(holder, "LOCK TABLE b") == b"LOCK TABLE"
        waiter.send_query(b"INSERT INTO a VALUES (1); LOCK TABLE b; SELECT 9")
        wait_for(observer, waiter, holder, pg)
        yield "provisional", batch(observer, "SELECT * FROM a")
        cancel = waiter.cancel_conn()
        cancel.blocking()
        cancel.finish()
        yield "cancel", drain(waiter)
        assert run(holder, "ROLLBACK") == b"ROLLBACK"
        yield "after cancel", batch(observer, "SELECT * FROM a")

    with session(target) as c:
        for sql in [
            ";; ;",
            ";SELECT 1;;",
            "SELECT 'π;' AS \"a;b\"; /* ; */ SELECT * FROM absent",
            "SELECT 'π'; -- ;\n SELECT 1+;",
            "SELECT 1; SELECT 'unfinished",
            "SELECT 1; SET lock_timeout = -1",
            "SET LOCAL lock_timeout='5ms'; SHOW lock_timeout",
            "SHOW lock_timeout",
            "SELECT 'a;b';; SELECT $tag$;$tag$;",
            "CREATE TABLE t(v int); INSERT INTO t VALUES (1); SELECT * FROM t ORDER BY v",
            "LOCK TABLE t; SELECT 1",
            "SELECT 1; CREATE TABLE t(v int)",
            "INSERT INTO t VALUES (2); SELECT 1/0; SELECT 99",
            "SELECT * FROM t ORDER BY v",
            "INSERT INTO t VALUES (3); COMMIT; SELECT 1/0",
            "INSERT INTO t VALUES (4); ROLLBACK; SELECT * FROM t ORDER BY v",
            "INSERT INTO t VALUES (5); BEGIN; SELECT 1/0",
            "SELECT 2; COMMIT",
            "COMMIT; SELECT * FROM t ORDER BY v",
            "CREATE TABLE u(v int); INSERT INTO u VALUES (7); SELECT 1/0",
            "SELECT * FROM u",
            "CREATE TABLE u(v text); INSERT INTO u VALUES('bad'); SELECT v::int FROM u; COMMIT",
            "SELECT * FROM u",
            "INSERT INTO t VALUES (6); COMMIT; SELECT (",
            "SELECT * FROM t ORDER BY v",
            "BEGIN; INSERT INTO t VALUES (8); COMMIT; INSERT INTO t VALUES (9); SELECT 1/0",
            "SELECT * FROM t ORDER BY v",
            "BEGIN; INSERT INTO t VALUES (10)",
        ]:
            yield sql, batch(c, sql)
    with session(target) as peer:
        yield "disconnected", batch(peer, "SELECT * FROM t ORDER BY v")

    with session(target) as c:
        for seed in range(64):
            rng = random.Random(seed)
            parts = rng.choices([
                "BEGIN", "COMMIT", "ROLLBACK", "", "SELECT 1/0",
                f"INSERT INTO t VALUES ({seed})", "SELECT * FROM t ORDER BY v",
                "SELECT 'π;''x'", "SELECT $test$a;b$test$", "SELECT 1+)",
            ], k=rng.randrange(2, 9))
            sql = "; /* ; */ ".join(parts)
            yield seed, sql, batch(c, sql)
            yield seed, batch(c, "ROLLBACK; SELECT * FROM t ORDER BY v")


def test_batches(targets):
    postgres, vedb = targets
    for expected, actual in zip(check(postgres, True), check(vedb, False), strict=True):
        assert actual == expected, (expected, actual)
