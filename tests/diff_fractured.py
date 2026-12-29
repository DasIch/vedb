"""Run cargo build && python -m pytest -v tests/diff_fractured.py.

Pytest captures the deterministic inputs, scan results and replay boundaries on failure.
"""
from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import socket
import struct
import subprocess
import time

from psycopg import pq
import pytest

from sessions import run, session
from wire import packet

SCAN = b"SELECT k,v FROM t"
KEYS = range(128)
NODES = (1, 2, 3)
BINARY = Path("target/debug/vedb").resolve()


def check(rows, version):
    assert sorted(rows) == [(key, version) for key in KEYS]


def test_fracture_controls():
    old = [(key, 0) for key in KEYS]
    check(old, 0)
    for broken in (old[:-1], old[:-1] + [(127, 1)], old[:-1] + [old[0]]):
        with pytest.raises(AssertionError):
            check(broken, 0)


def scan(conn, version):
    result = conn.exec_(SCAN)
    assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
    rows = [(int(result.get_value(i, 0)), int(result.get_value(i, 1)))
            for i in range(result.ntuples)]
    print("simple", conn.port, conn.backend_pid, rows)
    check(rows, version)
    return sorted(rows)


def seed(writer):
    assert run(writer, "CREATE TABLE t(k int, v int)") == b"CREATE TABLE"
    assert run(writer, "BEGIN") == b"BEGIN"
    for key in KEYS:
        assert run(writer, f"INSERT INTO t VALUES ({key},0)") == b"INSERT 0 1"
    assert run(writer, "COMMIT") == b"COMMIT"


def update(writer, readers):
    assert run(writer, "BEGIN") == b"BEGIN"
    for predicate in ("k < 64", "k >= 64"):
        print("updating", predicate)
        assert run(writer, f"UPDATE t SET v=1 WHERE {predicate}") == b"UPDATE 64"
        for reader in readers:
            scan(reader, 0)


def fetch(sock, stream, limit, rows):
    sock.sendall(packet(b"E", b"p\0" + struct.pack("!i", limit)) + packet(b"H"))
    start = len(rows)
    while True:
        header = stream.read(5)
        if len(header) != 5:
            raise EOFError(header)
        tag, length = struct.unpack("!cI", header)
        data = stream.read(length - 4)
        if len(data) != length - 4:
            raise EOFError(data)
        if tag == b"D":
            count, a, key, b, version = struct.unpack("!hiiii", data)
            assert (count, a, b) == (2, 4, 4)
            rows.append((key, version))
            assert version == 0 and key in KEYS, rows
            assert len(rows) - start <= limit and len(rows) <= len(KEYS)
        elif tag in (b"s", b"C"):
            print("execute", limit, tag, rows[start:])
            if tag == b"s":
                assert len(rows) - start == limit
            return tag
        else:
            assert tag == b"2", (tag, data)


@contextmanager
def suspended(target):
    # libpq has no Execute(maxRows). Request binary int4 pairs on its socket.
    with session(target) as conn:
        assert run(conn, "BEGIN") == b"BEGIN"
        assert conn.prepare(b"scan", SCAN).status == pq.ExecStatus.COMMAND_OK
        with socket.fromfd(conn.socket, socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(5)
            with sock.makefile("rb") as stream:
                print("portal", target, conn.backend_pid)
                sock.sendall(packet(b"B", b"p\0scan\0" + struct.pack("!hhhh", 0, 0, 1, 1)))
                rows = []
                assert fetch(sock, stream, 1, rows) == b"s"

                def resume(promotion=False):
                    try:
                        while fetch(sock, stream, 17, rows) == b"s":
                            pass
                    except (EOFError, ConnectionError) as error:
                        print("disconnected", target, error, rows)
                        if not promotion:
                            raise
                        return None
                    check(rows, 0)
                    return sorted(rows)

                yield resume


def healthy(target, outcome):
    final = int(outcome == "COMMIT")
    with session(target) as writer, session(target) as rc, session(target) as rr:
        assert writer.server_version // 10000 == 18
        seed(writer)
        assert run(rc, "BEGIN ISOLATION LEVEL READ COMMITTED") == b"BEGIN"
        assert run(rr, "BEGIN ISOLATION LEVEL REPEATABLE READ") == b"BEGIN"
        update(writer, (rc, rr))
        with suspended(target) as resume:
            assert run(writer, outcome) == outcome.encode()
            return resume(), scan(rr, 0), scan(rc, final)


@pytest.mark.parametrize("outcome", ["COMMIT", "ROLLBACK"])
def test_atomic_scan(targets, outcome):
    pg, vedb = targets
    assert healthy(pg, outcome) == healthy(vedb, outcome)


def wait(probe):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if result := probe():
            return result
        time.sleep(0.05)
    pytest.fail("cluster did not converge")


def available(target):
    conn = pq.PGconn.connect(f"{target} user=postgres dbname=postgres sslmode=disable".encode())
    try:
        return conn.status == pq.ConnStatus.OK and run(conn, "SELECT 1") == b"1"
    finally:
        conn.finish()


def reserve_ports():
    with ExitStack() as reservations:
        def port():
            sock = reservations.enter_context(socket.create_server(("127.0.0.1", 0)))
            return str(sock.getsockname()[1])

        peers = ",".join(port() for _ in NODES)
        primary = {i: port() for i in NODES}
        replica = {i: port() for i in NODES}
    return peers, primary, replica


@contextmanager
def cluster(ports, bootstrap):
    peers, primary, replica = ports
    with ExitStack() as processes:
        for i in NODES:
            env = dict(os.environ, VEDB_CLUSTER_ID="42", VEDB_NODE_ID=str(i),
                       VEDB_BOOTSTRAP=str(int(bootstrap)), VEDB_DATA_DIR=str(i),
                       VEDB_PEERS=peers, VEDB_PORT=primary[i], VEDB_REPLICA_PORT=replica[i],
                       VEDB_TRANSFER="1", VEDB_TEST_PAUSE_APPLY_FILE=f"{i}/pause")
            child = processes.enter_context(subprocess.Popen([BINARY], env=env))
            processes.callback(child.kill)
        targets = {i: f"host=127.0.0.1 port={primary[i]}" for i in NODES}
        leader = wait(lambda: next((i for i in NODES if available(targets[i])), None))
        follower = next(i for i in NODES if i != leader)
        print("leader", leader, "follower", follower)
        yield leader, follower, targets, f"host=127.0.0.1 port={replica[follower]}"


def applied(conn):
    index = int(run(conn, "SHOW vedb_applied_index"))
    print("applied", conn.port, index)
    return index


def exercise(leader, follower, primary, replica, outcome):
    final = int(outcome == "COMMIT")
    with session(primary[leader]) as writer, session(primary[leader]) as reader:
        seed(writer)
        seeded = applied(writer)
        wait(lambda: available(replica))
        with session(replica) as lagging, session(replica) as rr:
            wait(lambda: applied(lagging) >= seeded)
            assert run(rr, "BEGIN ISOLATION LEVEL REPEATABLE READ") == b"BEGIN"
            pause = Path(str(follower)) / "pause"
            pause.touch()
            update(writer, (reader, lagging, rr))
            with suspended(replica) as replay, suspended(replica) as promoted:
                before = applied(lagging)
                assert run(writer, outcome) == outcome.encode()
                scan(reader, final)
                scan(lagging, 0)
                assert applied(lagging) == before
                # Each primary SHOW can advance the log. Capture one fixed barrier.
                barrier = applied(writer)
                assert barrier > before
                pause.unlink()
                wait(lambda: applied(lagging) >= barrier)
                scan(lagging, final)
                scan(rr, 0)
                replay()
                subprocess.run([BINARY, "transfer-leadership", str(leader),
                                str(follower)], check=True, timeout=8)
                wait(lambda: available(primary[follower]))
                promoted(promotion=True)
                with session(primary[follower]) as fresh:
                    scan(fresh, final)


@pytest.mark.parametrize("outcome", ["COMMIT", "ROLLBACK"])
def test_atomic_replay(tmp_path, monkeypatch, outcome):
    # Keep the leadership transfer socket below the Unix path length limit.
    monkeypatch.chdir(tmp_path)
    ports = reserve_ports()
    final = int(outcome == "COMMIT")
    with cluster(ports, bootstrap=True) as routes:
        exercise(*routes, outcome)
    with cluster(ports, bootstrap=False) as (leader, _, primary, _):
        with session(primary[leader]) as fresh:
            scan(fresh, final)
