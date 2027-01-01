"""Replay the Debezium login check against PostgreSQL 18 and VEDB."""
from pathlib import Path
import ctypes
import select
import subprocess
import tempfile
import time

from psycopg import pq

from compare import HERE, postgres, setup
from frames import reader
from voters import exchange, execute, voters


LOGIN = (HERE / "login.sql").read_bytes().strip()
MEMBERS = (b"SELECT oid, ARRAY(SELECT b.rolname FROM pg_catalog.pg_auth_members m "
           b"JOIN pg_catalog.pg_roles b ON (m.roleid = b.oid) WHERE m.member = r.oid) AS names, "
           b"pg_has_role(current_user,oid,'member') AS self_member, "
           b"pg_has_role('postgres','member') AS admin_member, "
           b"has_database_privilege(current_database(),'connect') AS connected, "
           b"pg_has_role(null,'member') AS unknown_member FROM pg_roles r WHERE rolname=current_user")


UNKNOWN = (b"SELECT pg_has_role(999999::oid,'member'),pg_has_role(41::oid,1::oid,'member'),"
           b"pg_has_role(41::oid,41::oid,'member'),pg_has_role(41::oid,41::oid,'set'),"
           b"pg_has_role(41::oid,41::oid,'usage'),pg_has_role(null::oid,'member'),"
           b"has_database_privilege(999999::oid,'connect')")


def replication(root, port, password, cluster, allowed, readable):
    tls = f"sslmode=verify-full sslrootcert={root}/sql.pem" if cluster else "sslmode=disable"
    params = (f"host=127.0.0.1 port={port} user=cdc password={password} dbname=postgres "
              f"replication=database gssencmode=disable {tls}")
    if not allowed:
        # A startup error has no PGresult. libpq's verbose mode includes
        # its SQLSTATE even when the connection never reaches ReadyForQuery.
        libdir = subprocess.check_output(["pg_config", "--libdir"], text=True).strip()
        library = next(p for p in Path(libdir).glob("libpq.*") if p.suffix in (".so", ".dylib"))
        lib = ctypes.CDLL(str(library))
        pointer = ctypes.c_void_p
        lib.PQconnectStart.argtypes = [ctypes.c_char_p]
        lib.PQconnectStart.restype = pointer
        lib.PQsetErrorVerbosity.argtypes = [pointer, ctypes.c_int]
        lib.PQconnectPoll.argtypes = [pointer]
        lib.PQsocket.argtypes = [pointer]
        lib.PQerrorMessage.argtypes = [pointer]
        lib.PQerrorMessage.restype = ctypes.c_char_p
        lib.PQfinish.argtypes = [pointer]
        lib.PQfinish.restype = None
        client = lib.PQconnectStart(params.encode())
        assert client
        try:
            lib.PQsetErrorVerbosity(client, 2)
            deadline = time.monotonic() + 10
            while True:
                status = lib.PQconnectPoll(client)
                if status in (pq.PollingStatus.OK, pq.PollingStatus.FAILED):
                    break
                fd = lib.PQsocket(client)
                r, w = ([fd], []) if status == pq.PollingStatus.READING else ([], [fd])
                remaining = deadline - time.monotonic()
                assert remaining > 0 and any(select.select(r, w, [], remaining))
            assert status == pq.PollingStatus.FAILED, (status, lib.PQerrorMessage(client))
            message = lib.PQerrorMessage(client)
            assert b"42501" in message, message
        finally:
            lib.PQfinish(client)
        return
    conn = pq.PGconn.connect((params + " connect_timeout=5").encode())
    try:
        assert conn.status == pq.ConnStatus.OK, conn.error_message
        result = execute(conn, b"IDENTIFY_SYSTEM")
        if cluster and not readable:
            assert result.error_field(pq.DiagnosticField.SQLSTATE) == b"55000", result.error_message
            assert b"requires SELECT" in result.error_message
        else:
            assert result.get_value(0, 3) == b"postgres"
    finally:
        conn.finish()


def probe(root, port, password, cluster, allowed, readable):
    with reader(root, port, password, cluster) as conn:
        observations = []
        for invalid in (b"SELECT pg_has_role(true,'member')",
                        b"SELECT has_database_privilege('cdc','postgres',false)"):
            error = exchange(conn, conn.send_prepare, b"", invalid)
            assert error.error_field(pq.DiagnosticField.SQLSTATE) == b"42883", error.error_message
        for sql in (LOGIN, MEMBERS, UNKNOWN):
            simple = execute(conn, sql)
            assert simple.status == pq.ExecStatus.TUPLES_OK, simple.error_message
            assert exchange(conn, conn.send_prepare, b"", sql).status == pq.ExecStatus.COMMAND_OK
            desc = exchange(conn, conn.send_describe_prepared, b"")
            bound = exchange(conn, conn.send_query_prepared, b"", [])
            fields = [(desc.fname(i), desc.ftype(i)) for i in range(desc.nfields)]
            for result in (simple, bound):
                assert result.ntuples == 1, result.error_message
                assert [(result.fname(i), result.ftype(i)) for i in range(result.nfields)] == fields
                values = [result.get_value(0, i) for i in range(result.nfields)]
                if sql == LOGIN:
                    assert values == [b"t", b"t" if allowed else b"f"] + [b"f"] * 4, values
                elif sql == UNKNOWN:
                    assert values == [b"f", b"f", b"t", b"t", b"t", None, None], values
                else:
                    oid = values.pop(0)
                    assert int(oid) > 0 and (not cluster or oid == b"2")
                    assert values == [b"{}", b"t", b"f", b"t", None], values
                observations.append((fields, values))
        result = execute(conn, b"SELECT id FROM cdc_a")
        if readable:
            assert result.get_value(0, 0) == b"1"
        else:
            assert result.error_field(pq.DiagnosticField.SQLSTATE) == b"42501", result.error_message
    replication(root, port, password, cluster, allowed, readable)
    return oid, observations


def compare(root, pg, port, password, db):
    setup(pg, False)
    setup(db, True)
    for server in (pg, db):
        server.execute("ROLLBACK")
    registry = db.root / "roles"
    published = registry.read_text()
    identities = None
    for stage in ("permitted", "sql-only", "revoked", "promoted"):
        if stage == "sql-only":
            pg.execute("ALTER ROLE cdc NOREPLICATION")
            registry.write_text(db.roles + "\n")
        if stage == "revoked":
            pg.execute("ALTER ROLE cdc REPLICATION")
            registry.write_text(published)
            for server in (pg, db):
                server.execute("REVOKE SELECT ON cdc_a FROM cdc")
        if stage == "promoted":
            db.transfer()
        flags = stage != "sql-only", stage in ("permitted", "sql-only")
        pg_id, control = probe(root, port, password, False, *flags)
        vedb_id, observed = probe(db.root, db.port, db.password, True, *flags)
        assert observed == control, (observed, control)
        identities = identities or (pg_id, vedb_id)
        assert identities == (pg_id, vedb_id)
        print(stage, "passed")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("comparison requires Python assertions")
    with tempfile.TemporaryDirectory(dir="/tmp") as tmp, postgres(Path(tmp)) as config:
        directory = Path(tmp) / "voters"
        directory.mkdir()
        with voters(directory, config[0]) as db:
            compare(Path(tmp), *config, db)
