"""Compare v1 pgoutput row bytes at the replication boundary independently of JDBC."""
from contextlib import contextmanager
from pathlib import Path
import select
import struct
import tempfile
import time

from psycopg import pq

from compare import KEYS, ddl, invalidate, large, postgres, purge, setup
from discovery import discover, reject_lsn_casts
from voters import execute, voters


@contextmanager
def stream(root, port, password, slot, position=0, expired=False):
    tls = (f"sslmode=verify-full sslrootcert={root}/sql.pem"
           if (root / "sql.pem").exists() else "sslmode=disable")
    params = (f"host=127.0.0.1 port={port} user=cdc password={password} dbname=postgres "
              f"replication=database connect_timeout=5 gssencmode=disable {tls}")
    conn = pq.PGconn.connect(params.encode())
    try:
        assert conn.status == pq.ConnStatus.OK, conn.error_message
        if not expired:
            assert execute(conn, b"IDENTIFY_SYSTEM").get_value(0, 3) == b"postgres"
            assert execute(conn, b"BEGIN").command_status == b"BEGIN"
            assert execute(conn, b"select pg_is_in_recovery()").get_value(0, 0) == b"f"
            query = b"SELECT puballtables FROM pg_publication WHERE pubname = 'vedb_pub'"
            assert execute(conn, query).get_value(0, 0) == b"f"
            assert execute(conn, b"COMMIT").command_status == b"COMMIT"
        lsn = f"{position >> 32:X}/{position & 0xFFFFFFFF:X}"
        command = (f'START_REPLICATION SLOT "{slot}" LOGICAL {lsn} '
                   """("proto_version" '1', "publication_names" 'vedb_pub', "messages" 'true')""")
        result = execute(conn, command.encode(), terminal=True)
        if expired:
            assert result.status == pq.ExecStatus.FATAL_ERROR
            assert any(msg in result.error_message for msg in
                       [b"logical slot expired", b"can no longer access replication slot"]), result.error_message
        else:
            assert result.status == pq.ExecStatus.COPY_BOTH, result.error_message
        yield conn
    finally:
        conn.finish()


def read(conn):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        n, data = conn.get_copy_data(1)
        if n == 0:
            if select.select([conn.socket], [], [], 1)[0]:
                conn.consume_input()
            continue
        assert n > 0, conn.error_message
        frame = bytes(data)
        if frame.startswith(b"k"):
            continue
        assert frame.startswith(b"w") and n > 25
        return frame[25:]
    raise TimeoutError("no XLogData")


def transactions(conn, counts):
    # Compare complete relation descriptors and tuples. OIDs, timestamps,
    # transaction IDs, LSNs and relation cache hit rates differ by server.
    relations = {}
    output = []
    end = 0
    for count in counts:
        begin = read(conn)
        tag, final, timestamp, xid = struct.unpack("!cQQI", begin)
        assert tag == b"B" and xid > 0 and final >= end
        changes = []
        # At most one descriptor per row plus one commit. Fail even if a
        # broken peer keeps sending otherwise valid descriptors forever.
        for _ in range(2 * count + 1):
            data = read(conn)
            if data.startswith(b"C"):
                _, flags, commit, end, at = struct.unpack("!cBQQQ", data)
                assert flags == 0 and final == commit <= end and at == timestamp
                break
            oid = data[1:5]
            if data.startswith(b"R"):
                relations[oid] = data[5:]
            else:
                assert data[:1] in (b"I", b"U", b"D"), data[:1]
                changes.append((relations[oid], data[:1], data[5:]))
        else:
            raise AssertionError(f"missing commit after {count} expected changes")
        assert len(changes) == count, len(changes)
        output.append(changes)
    return end, output


@contextmanager
def reader(root, port, password, cluster):
    tls = (f"sslmode=verify-full sslrootcert={root}/sql.pem" if cluster else "sslmode=disable")
    params = (f"host=127.0.0.1 port={port} user=cdc password={password} dbname=postgres "
              f"connect_timeout=5 gssencmode=disable {tls}")
    conn = pq.PGconn.connect(params.encode())
    try:
        assert conn.status == pq.ConnStatus.OK, conn.error_message
        yield conn
    finally:
        conn.finish()


def snapshot(root, port, password, cluster):
    with reader(root, port, password, cluster) as conn:
        if cluster:
            result = execute(conn, b"SELECT * FROM vedb_slot_snapshot()")
        else:
            assert execute(conn, b"BEGIN ISOLATION LEVEL REPEATABLE READ").command_status == b"BEGIN"
            result = execute(conn, b"SELECT pg_current_wal_lsn()")
        assert result.command_status == b"SELECT 1", result.error_message
        high, low = result.get_value(0, 0).split(b"/")
        for table, expected in [(b"cdc_a", [b"1", b"11", b"empty"]), (b"cdc_b", [b"2", b"22"])]:
            result = execute(conn, b"SELECT * FROM " + table)
            assert result.ntuples == 1, result.error_message
            assert [result.get_value(0, i) for i in range(result.nfields)] == expected
        assert execute(conn, b"COMMIT").command_status == b"COMMIT"
        return (int(high, 16) << 32) + int(low, 16)


def confirmed(root, port, password, cluster, slot, saved):
    with reader(root, port, password, cluster) as conn:
        query = f"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='{slot}'"
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            reply = execute(conn, query.encode())
            assert reply.ntuples == 1, reply.error_message
            high, low = reply.get_value(0, 0).split(b"/")
            actual = (int(high, 16) << 32) + int(low, 16)
            if actual == saved:
                return
            time.sleep(.05)
        raise TimeoutError(f"confirmed_flush_lsn {actual} did not reach {saved}")


def run(root, db, port, password, reference=None):
    cluster = reference is not None
    slot = setup(db, cluster)
    def inspect(**state):
        with reader(root, port, password, cluster) as catalog:
            return discover(catalog, cluster, slot, **state)

    initial = inspect()
    start = snapshot(root, port, password, cluster)
    with stream(root, port, password, slot, start) as conn:
        inspect(active=True)
        db.execute("COMMIT")
        ddl(db.execute)
        saved, first = transactions(conn, [3, 1])
        status = struct.pack("!cQQQQB", b"r", saved, saved, saved, 0, 1)
        assert conn.put_copy_data(status) == 1
        assert conn.flush() == 0
        confirmed(root, port, password, cluster, slot, saved)
        assert saved > initial
        inspect(active=True, saved=saved)
    large(db.execute)
    with stream(root, port, password, slot, saved) as conn:
        inspect(active=True, saved=saved)
        _, delivered = transactions(conn, [len(KEYS)])
        # Disconnect without feedback for this transaction.
    purge(db, cluster)
    if cluster:
        port = db.port
    confirmed(root, port, password, cluster, slot, saved)
    inspect(saved=saved)
    with stream(root, port, password, slot) as conn:
        inspect(active=True, saved=saved)
        _, replay = transactions(conn, [len(KEYS)] + [1] * 32)
        assert delivered == replay[:1]
    if cluster:
        for i, (actual, expected) in enumerate(zip(first + replay, reference, strict=True)):
            assert actual == expected, f"different pgoutput transaction {i}"
        print("Matched PG18 pgoutput descriptors, row bytes, boundaries and replay", flush=True)
    invalidate(db.execute, cluster)
    inspect(expired=True)
    with stream(root, port, password, slot, saved, expired=True):
        pass
    if cluster:
        with reader(root, port, password, cluster) as conn:
            query = ("SELECT wal_status, invalidation_reason FROM pg_replication_slots "
                     f"WHERE slot_name='{slot}'").encode()
            reply = execute(conn, query)
            assert reply.ntuples == 1, reply.error_message
            assert reply.get_value(0, 0) == b"lost"
            assert reply.get_value(0, 1) == b"wal_removed"
            assert db.execute(f"SELECT vedb_drop_logical_slot('{slot}')") == "t"
            reply = execute(conn, query)
            assert reply.status == pq.ExecStatus.TUPLES_OK and reply.ntuples == 0
            reject_lsn_casts(conn)
    return first + replay


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("comparison requires Python assertions")
    with tempfile.TemporaryDirectory(dir="/tmp") as tmp, postgres(Path(tmp)) as config:
        reference = run(Path(tmp), *config)
        print("PG18 replication control passed", flush=True)
        root = Path(tmp) / "voters"
        root.mkdir()
        with voters(root, config[0]) as db:
            run(root, db, db.port, db.password, reference)
        print("Matched explicit expiry rejection")
