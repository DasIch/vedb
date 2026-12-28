"""Compare extended-query results and protocol state with PostgreSQL 18."""
import random
import socket
import struct
import sys

from psycopg import pq
from visibility import servers


def observe(conn, result):
    fields = [(result.fname(i), result.ftype(i), result.fsize(i), result.fmod(i),
               result.fformat(i)) for i in range(result.nfields)]
    return (result.status, result.command_status, result.error_field(pq.DiagnosticField.SQLSTATE),
            [result.param_type(i) for i in range(result.nparams)], fields,
            [result.get_value(i, 0) for i in range(result.ntuples)], conn.transaction_status)


def libpq(conn, seed):
    rng = random.Random(seed)
    yield observe(conn, conn.exec_(b"CREATE TABLE t(v int)"))
    for name, query in [(b"expr", b'SELECT 2+3*4 AS "MixedCase"'),
                        (b"quoted", b'SELECT $q$a;$1$q$ AS "Text"'),
                        (b"runtime", b"SELECT 1 / 0")]:
        yield observe(conn, conn.prepare(name, query))
        yield observe(conn, conn.describe_prepared(name))
        yield observe(conn, conn.exec_prepared(name, []))
    yield observe(conn, conn.prepare(b"put", b"INSERT INTO t VALUES ($1)"))
    yield observe(conn, conn.describe_prepared(b"put"))
    yield observe(conn, conn.prepare(b"echo", b"SELECT $1", [23]))
    yield observe(conn, conn.describe_prepared(b"echo"))
    yield observe(conn, conn.prepare(b"echo", b"SELECT 1"))
    for n in [-2**31, 0, 2**31 - 1] + [rng.randrange(-2**31, 2**31) for _ in range(32)]:
        binary = rng.randrange(2)
        value = struct.pack("!i", n) if binary else str(n).encode()
        out = rng.randrange(2)
        yield observe(conn, conn.exec_prepared(b"echo", [value], [binary], out))
        yield observe(conn, conn.exec_params(b"SELECT $1::int4", [value], None, [binary], out))
    for value in (b"1", b"2", b"3"):
        yield observe(conn, conn.exec_prepared(b"put", [value]))
    yield observe(conn, conn.prepare(b"scan", b"SELECT v FROM t"))
    yield observe(conn, conn.describe_prepared(b"scan"))
    yield observe(conn, conn.exec_prepared(b"scan", [], None, 1))
    yield observe(conn, conn.close_prepared(b"echo"))
    yield observe(conn, conn.exec_prepared(b"echo", [b"0"]))
    for value in (b"1x", b"2147483648", b"", b"-2147483649"):
        yield observe(conn, conn.exec_params(b"SELECT $1", [value], [23]))
    for size in range(6):
        yield observe(conn, conn.exec_params(b"SELECT $1", [bytes(size)], [23], [1]))
    yield observe(conn, conn.exec_params(b"BEGIN", []))
    yield observe(conn, conn.exec_prepared(b"put", [b"4"]))
    yield observe(conn, conn.exec_prepared(b"put", [b"bad"]))
    yield observe(conn, conn.exec_prepared(b"put", [b"5"]))
    yield observe(conn, conn.exec_params(b"COMMIT", []))
    conn.enter_pipeline_mode()
    for value in (b"6", b"bad", b"7"):
        conn.send_query_prepared(b"put", [value])
    conn.pipeline_sync()
    for _ in range(3):
        yield observe(conn, conn.get_result())
        assert conn.get_result() is None
    yield observe(conn, conn.get_result())
    conn.exit_pipeline_mode()
    yield observe(conn, conn.exec_params(b"SELECT * FROM t", []))


def packet(tag, body=b""):
    return tag + struct.pack("!I", len(body) + 4) + body


def portals(conn):
    # libpq has no Execute(maxRows) API. Take over the negotiated socket.
    assert conn.exec_(b"BEGIN").command_status == b"BEGIN"
    with socket.fromfd(conn.socket, socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(4)
        with sock.makefile("rb") as stream:
            for request, last in [
                (packet(b"B", b"p\0scan\0" + bytes(6)) + packet(b"D", b"Pp\0")
                 + packet(b"E", b"p\0" + struct.pack("!i", 2)) + packet(b"H"), b"s"),
                (packet(b"C", b"Sscan\0") + packet(b"S"), b"Z"),
                (packet(b"E", b"p\0" + struct.pack("!i", 2)) + packet(b"C", b"Pp\0")
                 + packet(b"S"), b"Z"),
                (packet(b"E", b"p\0" + bytes(4)) + packet(b"D", b"Sput\0")
                 + packet(b"S"), b"Z"),
                (packet(b"Q", b"ROLLBACK\0"), b"Z"),
                (packet(b"P", b"\0INSERT INTO t VALUES (9)" + bytes(3))
                 + packet(b"B", bytes(8)) + packet(b"E", bytes(5)) * 2 + packet(b"S"), b"Z"),
            ]:
                sock.sendall(request)
                while True:
                    tag = stream.read(1)
                    body = stream.read(struct.unpack("!I", stream.read(4))[0] - 4)
                    if tag == b"T":
                        # Table OIDs are cluster-local. Compare the type and format.
                        body = body[:4] + body[10:]
                    if tag == b"E":
                        body = next(f for f in body.split(b"\0") if f.startswith(b"C"))
                    yield tag, body
                    if tag == last:
                        break


def run(target, seed):
    conn = pq.PGconn.connect(f"{target} user=postgres dbname=postgres sslmode=disable".encode())
    try:
        assert conn.server_version // 10000 == 18
        yield from libpq(conn, seed)
        yield from portals(conn)
    finally:
        conn.finish()


if __name__ == "__main__":
    seed = int(sys.argv[1]) if len(sys.argv) > 1 else 62
    with servers() as targets:
        streams = [run(t, seed) for t in targets]
        for i, (pg, vedb) in enumerate(zip(*streams, strict=True)):
            assert pg == vedb, f"seed={seed} step={i} PostgreSQL={pg} VEDB={vedb}"
