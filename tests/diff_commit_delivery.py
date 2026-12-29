"""cargo build --locked && python -m pytest -q tests/diff_commit_delivery.py

Replay a single case with its pytest node ID. See target/commit-delivery-*.json.
"""
from concurrent.futures import ProcessPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import socket
import subprocess
import time

from psycopg import pq
from psycopg.conninfo import conninfo_to_dict
import pytest

from sessions import run, session


HOST = "127.0.0.1"
ROOT = Path.cwd()
BINARY = ROOT / "target/debug/vedb"
CUTS = ("before", "forwarded", "observed", "delivered")
CREATE = "CREATE TABLE effects (attempt int, part int)"


@pytest.fixture
def history(request):
    build = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    events = [dict(build=build, case=request.node.nodeid, libpq=pq.version())]
    yield events
    path = ROOT / "target" / f"commit-delivery-{request.node.name}.json"
    path.write_text(json.dumps(events, indent=2) + "\n")


def frame(stream, startup=False):
    tag = b"" if startup else stream.read(1)
    size = stream.read(4)
    length = int.from_bytes(size, "big")
    assert 4 <= length <= 65536
    payload = stream.read(length - 4)
    assert len(payload) == length - 4
    return tag + size + payload


def relay(listener, address, cut, evidence):
    client, _ = listener.accept()
    with client, socket.socket(socket.AF_UNIX if isinstance(address, str) else socket.AF_INET) as server:
        server.settimeout(8)
        client.settimeout(8)
        server.connect(address)
        with client.makefile("rb") as requests, server.makefile("rb") as responses:
            server.sendall(frame(requests, startup=True))
            while True:
                packets = bytearray()
                # The client uses trust authentication and one simple query at a time.
                while True:
                    response = frame(responses)
                    if response[:1] == b"C" and response[5:] == b"COMMIT\0":
                        evidence["success"] = True
                        if cut == "observed":
                            return
                    packets.extend(response)
                    if response[:1] == b"Z":
                        client.sendall(packets)
                        break
                if evidence["success"]:
                    return
                query = frame(requests)
                assert query[:1] == b"Q"
                if query[5:] == b"COMMIT\0":
                    evidence["received"] += 1
                    if cut == "before":
                        return
                    server.sendall(query)
                    evidence["forwarded"] += 1
                    if cut == "forwarded":
                        return
                else:
                    server.sendall(query)


def target(port):
    return f"host={HOST} port={port} gssencmode=disable connect_timeout=3"


def client_submission(port, attempt):
    with session(target(port)) as conn:
        assert run(conn, "BEGIN") == b"BEGIN"
        for part in (1, 2):
            assert run(conn, f"INSERT INTO effects VALUES ({attempt},{part})") == b"INSERT 0 1"
        result = conn.exec_(b"COMMIT")
        return [pq.ConnStatus(conn.status).name, pq.ExecStatus(result.status).name,
                (result.command_status or b"").decode()]


def submit(address, attempt, cut, history):
    evidence = dict(received=0, forwarded=0, success=False)
    event = dict(attempt=attempt, cut=cut, proxy=evidence)
    history.append(event)
    with socket.create_server((HOST, 0)) as listener, ProcessPoolExecutor(1) as pool:
        listener.settimeout(8)
        client = pool.submit(client_submission, listener.getsockname()[1], attempt)
        relay(listener, address, cut, evidence)
        event["client"] = client.result()
    assert evidence == dict(received=1, forwarded=int(cut != "before"),
                            success=cut in ("observed", "delivered"))
    if cut == "delivered":
        assert event["client"] == ["OK", "COMMAND_OK", "COMMIT"]
    else:
        assert event["client"] == ["BAD", "FATAL_ERROR", ""]


def observe(endpoint, attempt, stage, history):
    with session(endpoint) as conn:
        # Wait for the submitting writer's relation lock to be released.
        assert run(conn, "BEGIN") == b"BEGIN"
        assert run(conn, "LOCK TABLE effects IN ACCESS EXCLUSIVE MODE") == b"LOCK TABLE"
        query = f"SELECT part FROM effects WHERE attempt={attempt}"
        result = conn.exec_(query.encode())
        assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
        parts = sorted(int(result.get_value(i, 0)) for i in range(result.ntuples))
        history.append(dict(attempt=attempt, stage=stage, parts=parts))
        assert run(conn, "COMMIT") == b"COMMIT"
        return parts


def check(cut, scans):
    allowed = {"before": [[]], "forwarded": [[], [1, 2]],
               "observed": [[1, 2]], "delivered": [[1, 2]]}
    assert scans[0] in allowed[cut]
    assert all(scan == scans[0] for scan in scans)


def test_checker():
    for scans in ([[1, 1, 2, 2]], [[1]], [[1, 2], []], [[], [1, 2]]):
        with pytest.raises(AssertionError):
            check("forwarded", scans)
    for parts in ([], [1, 2]):
        check("forwarded", [parts, parts])


@pytest.mark.parametrize("index", [0, 1], ids=["postgres", "vedb"])
def test_explicit_retry(targets, history, index):
    assert pq.version() // 10000 == 18
    endpoint = targets[index]
    with session(endpoint) as conn:
        if index == 0:
            assert conn.server_version // 10000 == 18
        assert run(conn, CREATE) == b"CREATE TABLE"
    info = conninfo_to_dict(endpoint)
    host, port = info["host"], int(info["port"])
    address = f"{host}/.s.PGSQL.{port}" if host.startswith("/") else (host, port)
    for attempt, cut in enumerate(("observed", "delivered"), 1):
        submit(address, attempt, cut, history)
        check(cut, [observe(endpoint, attempt, "settled", history)])
    submit(address, 1, "delivered", history)
    assert observe(endpoint, 1, "explicit retry", history) == [1, 1, 2, 2]


@pytest.mark.parametrize("loss", [False, True])
@pytest.mark.parametrize("cut", CUTS)
def test_recovery(tmp_path, monkeypatch, history, cut, loss):
    monkeypatch.chdir(tmp_path)
    nodes = range(3)
    with ExitStack() as stack:
        ports = [stack.enter_context(socket.create_server((HOST, 0))).getsockname()[1]
                 for _ in range(9)]
    processes = {}

    def start(i, bootstrap=False):
        env = dict(os.environ, VEDB_CLUSTER_ID="42", VEDB_NODE_ID=str(i+1),
                   VEDB_DATA_DIR=str(i), VEDB_TRANSFER="1",
                   VEDB_BOOTSTRAP=str(int(bootstrap)), VEDB_PEERS=",".join(map(str, ports[6:])),
                   VEDB_PORT=str(ports[i]), VEDB_REPLICA_PORT=str(ports[i+3]))
        processes[i] = subprocess.Popen([BINARY], env=env)

    def stop(i):
        proc = processes.pop(i)
        proc.kill()
        proc.wait()

    def primary():
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            for i in processes:
                params = f"{target(ports[i])} user=postgres dbname=postgres sslmode=disable"
                conn = pq.PGconn.connect(params.encode())
                try:
                    if conn.status == pq.ConnStatus.OK and run(conn, "SELECT 1") == b"1":
                        history.append(dict(primary=i+1))
                        return i
                finally:
                    conn.finish()
            time.sleep(.05)
        raise AssertionError("no primary")

    try:
        for i in nodes:
            start(i, bootstrap=True)
        leader = primary()
        with session(target(ports[leader])) as conn:
            assert run(conn, CREATE) == b"CREATE TABLE"
        attempt = 1 + CUTS.index(cut) + len(CUTS) * loss
        submit((HOST, ports[leader]), attempt, cut, history)
        if loss:
            stop(leader)
        current = primary()
        assert (current != leader) == loss
        scans = [observe(target(ports[current]), attempt, "settled", history)]
        successor = next(i for i in processes if i != current)
        if loss:
            start(leader)
        subprocess.run([BINARY, "transfer-leadership", str(current), str(successor+1)],
                       timeout=8, check=True)
        assert primary() == successor
        scans.append(observe(target(ports[successor]), attempt, "transfer", history))
        for i in nodes:
            stop(i)
        for i in nodes:
            start(i)
        scans.append(observe(target(ports[primary()]), attempt, "restart", history))
        check(cut, scans)
    finally:
        for i in list(processes):
            stop(i)
