"""Compare table access through authenticated libpq sessions before and after transfer."""
from contextlib import ExitStack
import os
from pathlib import Path
import random
import socket
import subprocess
import tempfile
import time

from psycopg import pq
from comparison import extended_result as observe


BINARY = Path("target/debug/vedb").resolve()


def wait(probe):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if result := probe():
            return result
        time.sleep(0.05)
    raise AssertionError("timed out waiting for voter")


def compare(pg, clients, sql, *, prepared=False):
    def execute(conn):
        result = conn.exec_prepared(b"scan", []) if prepared else conn.exec_(sql)
        return observe(conn, result) + ([[result.get_value(i, j) for j in range(result.nfields)]
                                       for i in range(result.ntuples)],)

    expected = execute(pg)
    for client in clients:
        actual = execute(client)
        assert expected == actual, (sql, expected, actual)
    return expected[2]



def diagnose(endpoint, holder, waiter, observer, restricted):
    from sessions import finish, send, run

    def rows(conn, query):
        result = conn.exec_params(query.encode(), [])
        assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
        return [tuple(result.get_value(i, j) for j in range(result.nfields))
                for i in range(result.ntuples)]

    def locks(conn, pid):
        return rows(conn, f"SELECT mode, granted FROM pg_catalog.pg_locks "
                          f"WHERE locktype='relation' AND pid={pid}")

    def activity(conn, pid):
        row, = rows(conn, f"SELECT usename, state, wait_event_type, wait_event, query "
                          f"FROM pg_stat_activity WHERE pid={pid}")
        return row

    a, b = holder.backend_pid, waiter.backend_pid
    assert run(holder, "BEGIN") == b"BEGIN"
    assert run(holder, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE") == b"LOCK TABLE"
    send(waiter, "SELECT * FROM t", True)
    try:
        wait(lambda: locks(observer, b) == [(b"AccessShareLock", b"f")])
        assert locks(observer, a) == [(b"AccessExclusiveLock", b"t")]
        assert activity(observer, b)[1:4] == (b"active", b"Lock", b"relation")
        assert rows(observer, "SELECT granted, count(*) AS n FROM pg_locks "
                    f"WHERE locktype='relation' AND (pid={a} OR pid={b}) "
                    "GROUP BY granted ORDER BY granted LIMIT 1") == [(b"f", b"1")]
        # A stock psql client must be able to identify the waiter without a join.
        result = subprocess.check_output(
            ["psql", "-XAt", "-v", "ON_ERROR_STOP=1",
             "-d", endpoint + " user=postgres dbname=postgres",
             "-c", f"SELECT pid FROM pg_locks WHERE NOT granted AND pid={b}",
             "-c", f"SELECT wait_event FROM pg_stat_activity WHERE pid={b}"],
            timeout=10)
        assert result.splitlines() == [str(b).encode(), b"relation"], result
        data = [(activity(conn, a), activity(conn, b), locks(conn, a), locks(conn, b))
                for conn in [observer, restricted]]
    finally:
        cancel = waiter.cancel_conn()
        cancel.blocking()
        cancel.finish()
    assert finish(waiter) == b"57014"
    assert not locks(observer, b)
    assert locks(observer, a) == [(b"AccessExclusiveLock", b"t")]
    assert run(holder, "COMMIT") == b"COMMIT"
    assert not locks(observer, a)
    return data


def exercise(root, postgres, connections):
    def connect(target, user, database="postgres"):
        conn = pq.PGconn.connect(f"{target} user={user} dbname={database} connect_timeout=3".encode())
        connections.callback(conn.finish)
        assert conn.status == pq.ConnStatus.OK, conn.error_message
        return conn

    pg = connect(postgres, "postgres")
    assert pg.server_version // 10000 == 18
    assert pg.exec_(b"CREATE ROLE app LOGIN").command_status == b"CREATE ROLE"
    assert pg.exec_(b"CREATE ROLE reader LOGIN").command_status == b"CREATE ROLE"
    assert pg.exec_(b"GRANT CREATE ON SCHEMA public TO app, reader").command_status == b"GRANT"
    pg_owner = connect(postgres, "app")
    pg_reader = connect(postgres, "reader")
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", "sql.key", "-out", "sql.pem"], cwd=root, capture_output=True, check=True)
    with (root / "roles").open("wb") as file:
        file.write(b"VEDB-SQL-1 42\n")
        for i, user in enumerate([b"postgres", b"reader", b"app"], 1):
            verifier = pg.encrypt_password(b"test", user, b"scram-sha-256")
            file.write(str(i).encode() + b" " + user + b" " + verifier +
                       (b" admin\n" if user == b"postgres" else b"\n"))

    with ExitStack() as stack:
        ports = [stack.enter_context(socket.create_server(("127.0.0.1", 0))).getsockname()[1]
                 for _ in range(9)]
    for i in range(3):
        env = dict(os.environ, VEDB_CLUSTER_ID="42", VEDB_BOOTSTRAP="1", VEDB_NODE_ID=str(i+1),
                   VEDB_DATA_DIR=str(i), VEDB_TRANSFER="1", VEDB_PEERS=",".join(map(str, ports[6:])),
                   VEDB_PORT=str(ports[i]), VEDB_REPLICA_PORT=str(ports[i+3]),
                   VEDB_SQL_CERT="sql.pem", VEDB_SQL_KEY="sql.key", VEDB_SQL_ROLES="roles")
        voter = connections.enter_context(subprocess.Popen([BINARY], cwd=root, env=env))
        connections.callback(voter.kill)

    def target(i):
        return (f"host=127.0.0.1 port={ports[i]} password=test sslmode=verify-full "
                f"sslrootcert={root}/sql.pem channel_binding=require gssencmode=disable")

    def ready(i):
        conn = pq.PGconn.connect(f"{target(i)} user=app dbname=postgres connect_timeout=3".encode())
        try:
            return conn.status == pq.ConnStatus.OK and conn.exec_(b"select 1").ntuples == 1
        finally:
            conn.finish()

    leader, = wait(lambda: [i for i in range(3) if ready(i)])
    follower = (leader + 1) % 3
    wait(lambda: ready(follower + 3))
    admin = connect(target(leader), "postgres")
    owner = connect(target(leader), "app")
    readers = [connect(target(i), "reader") for i in (leader, follower+3)]

    def alter_wait(endpoint, holder, observer):
        from sessions import finish, run, send, wait_for

        waiter = connect(endpoint, "app")
        query = "ALTER TABLE pending ALTER v TYPE bigint"
        for extended in (False, True):
            assert run(holder, "CREATE TABLE pending(k int)") == b"CREATE TABLE"
            assert run(holder, "BEGIN") == b"BEGIN"
            assert run(holder, "ALTER TABLE pending ADD v integer DEFAULT 1") == b"ALTER TABLE"
            assert run(waiter, "SET lock_timeout='100ms'") == b"SET"
            assert run(waiter, query, extended) == b"55P03"
            assert run(waiter, "SET lock_timeout='5s'") == b"SET"
            send(waiter, query, extended)
            wait_for(observer, waiter, holder, endpoint == postgres)
            assert run(holder, "COMMIT") == b"COMMIT"
            assert finish(waiter) == b"ALTER TABLE"
            assert run(holder, "DROP TABLE pending") == b"DROP TABLE"
        waiter.finish()

    alter_wait(postgres, pg_owner, pg)
    alter_wait(target(leader), owner, admin)

    def catch_up():
        def position(c):
            return int(c.exec_(b"SHOW vedb_applied_index").get_value(0, 0))

        barrier = position(owner)
        wait(lambda: position(readers[1]) >= barrier)

    def discovery():
        catch_up()
        for query in (
            b"SELECT table_name, table_type FROM information_schema.tables "
            b"WHERE table_schema='public' ORDER BY table_name",
            b"SELECT table_name, column_name, data_type, ordinal_position "
            b"FROM information_schema.columns WHERE table_schema='public' ORDER BY ordinal_position",
        ):
            assert compare(pg_reader, readers, query) is None

    scan = b"SELECT * FROM t"
    for sql in [b"CREATE TABLE t(v int, data text, flag bool)", b"INSERT INTO t VALUES (1, 'hello', NULL)"]:
        assert compare(pg_owner, [owner], sql) is None
    catch_up()
    discovery()
    assert compare(pg_reader, readers, scan) == b"42501"
    assert compare(pg_reader, [readers[0]], b"DROP TABLE t") == b"42501"
    assert compare(pg_owner, [owner], b"ALTER TABLE t OWNER TO reader") == b"42501"
    assert compare(pg_owner, [owner], b"GRANT SELECT ON t TO absent") == b"42704"
    for privilege in [b"SELECT", b"INSERT", b"ALL"]:
        assert compare(pg_owner, [owner], b"GRANT %s ON t TO reader" % privilege) is None
        for mode in [b"ACCESS SHARE", b"ROW SHARE", b"ROW EXCLUSIVE", b"SHARE UPDATE EXCLUSIVE",
                     b"SHARE", b"SHARE ROW EXCLUSIVE", b"EXCLUSIVE", b"ACCESS EXCLUSIVE"]:
            assert compare(pg_reader, [readers[0]], b"BEGIN") is None
            compare(pg_reader, [readers[0]], b"LOCK TABLE t IN %s MODE" % mode)
            assert compare(pg_reader, [readers[0]], b"ROLLBACK") is None
        assert compare(pg_owner, [owner], b"REVOKE ALL ON t FROM reader") is None
    assert compare(pg_owner, [owner], b"GRANT SELECT ON TABLE t TO reader") is None
    catch_up()
    discovery()
    for sql in (b"ALTER TABLE t RENAME TO renamed", b"ALTER TABLE renamed RENAME TO t"):
        assert compare(pg_owner, [owner], sql) is None
        discovery()
    expected = diagnose(postgres, pg_owner, pg_reader, pg, connect(postgres, "app"))
    actual = diagnose(target(leader), owner, readers[0], admin, connect(target(leader), "app"))
    assert actual == expected, (actual, expected)
    for conn in [pg_reader, *readers]:
        assert conn.prepare(b"scan", scan).status == pq.ExecStatus.COMMAND_OK
    assert compare(pg_reader, readers, scan, prepared=True) is None
    assert compare(pg_owner, [owner], b"REVOKE SELECT ON t FROM reader") is None
    catch_up()
    discovery()
    assert compare(pg_reader, readers, scan, prepared=True) == b"42501"

    rng = random.Random(71)
    for _ in range(16):
        privilege = rng.choice([b"SELECT", b"INSERT", b"ALL", b"SELECT, INSERT"])
        command = rng.choice([b"GRANT %s ON t TO reader", b"REVOKE %s ON t FROM reader"])
        assert compare(pg_owner, [owner], command % privilege) is None
        compare(pg_reader, [readers[0]], b"INSERT INTO t VALUES (3, NULL, true)")
        catch_up()
        compare(pg_reader, readers, scan, prepared=True)
    assert compare(pg_owner, [owner], b"GRANT ALL ON t TO reader") is None
    for sql in [b"DROP TABLE t", b"CREATE TABLE t(v int, data text, flag bool)", b"INSERT INTO t VALUES (9, 'new', false)"]:
        assert compare(pg_owner, [owner], sql) is None
    catch_up()
    assert compare(pg_reader, readers, scan, prepared=True) == b"42501"
    assert compare(pg, [admin], b"ALTER TABLE t OWNER TO reader") is None
    catch_up()
    assert compare(pg_reader, readers, scan, prepared=True) is None
    assert compare(pg_owner, [owner], scan) == b"42501"
    def namespace_round(endpoint):
        def command(conn, sql):
            result = conn.exec_(sql)
            assert result.status == pq.ExecStatus.COMMAND_OK, (sql, result.error_message)

        def warm(conn, value):
            assert conn.prepare(b"warm", scan).status == pq.ExecStatus.COMMAND_OK
            assert conn.exec_prepared(b"warm", []).get_value(0, 0) == value

        control = connect(endpoint, "postgres")
        untouched = connect(endpoint, "reader")
        warm(untouched, b"9")
        command(control, b"CREATE DATABASE sandbox")
        other = connect(endpoint, "postgres", "sandbox")
        peer = connect(endpoint, "reader", "sandbox")
        command(other, b"CREATE TABLE t(v int)")
        command(other, b"INSERT INTO t VALUES (7)")
        command(other, b"GRANT SELECT ON t TO reader")
        warm(peer, b"7")
        command(untouched, b"BEGIN")
        command(untouched, b"LOCK TABLE t IN ACCESS EXCLUSIVE MODE")
        command(other, b"BEGIN")
        command(other, b"LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT")
        command(other, b"ROLLBACK")
        command(untouched, b"ROLLBACK")
        drop = b"DROP DATABASE sandbox"
        assert control.exec_(drop).error_field(pq.DiagnosticField.SQLSTATE) == b"55006"
        other.finish()
        peer.finish()

        def disconnected():
            result = control.exec_(drop)
            if result.error_field(pq.DiagnosticField.SQLSTATE) == b"55006":
                return False
            assert result.command_status == b"DROP DATABASE", result.error_message
            return True

        wait(disconnected)
        command(control, b"CREATE DATABASE sandbox")
        fresh = connect(endpoint, "postgres", "sandbox")
        denied = connect(endpoint, "reader", "sandbox")
        command(fresh, b"CREATE TABLE t(v int)")
        assert denied.exec_(scan).error_field(pq.DiagnosticField.SQLSTATE) == b"42501"
        assert untouched.exec_prepared(b"warm", []).get_value(0, 0) == b"9"
        fresh.finish()
        denied.finish()
        wait(disconnected)

    namespace_round(postgres)
    namespace_round(target(leader))
    subprocess.run([BINARY, "transfer-leadership", str(leader), str(follower+1)],
                   cwd=root, timeout=10, check=True)
    for i in (follower, leader + 3):
        wait(lambda: ready(i))
        assert compare(pg_reader, [connect(target(i), "reader")], scan) is None
        assert compare(pg_owner, [connect(target(i), "app")], scan) == b"42501"

    namespace_round(target(follower))


def test_access(targets):
    postgres, _ = targets
    with tempfile.TemporaryDirectory() as work, ExitStack() as stack:
        exercise(Path(work), postgres, stack)
