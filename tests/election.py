"""Black-box failover with stock psql and loopback TCP fault injection."""
import os
import select
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path

HOST = "127.0.0.1"


def listener():
    return socket.create_server((HOST, 0))


def port(sock):
    return sock.getsockname()[1]


def relay(index, proxy, target, isolated):
    while True:
        conn, _ = proxy.accept()
        with conn:
            data = conn.makefile("rb").read()
            # Raft protobuf starts with msg_type, to and from (small varints).
            assert data[4:10:2] == b"\x08\x10\x18" and data[7] == index
            if index in isolated or data[9] in isolated:
                continue
            try:
                with socket.create_connection((HOST, target), timeout=1) as peer:
                    peer.sendall(data)
            except OSError:
                pass  # crashed voter


def sql(endpoint, *queries):
    args = ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", HOST, "-p", str(endpoint)]
    for query in queries:
        args.extend(["-c", query])
    return subprocess.run(args, env=dict(os.environ, PGSSLMODE="disable", PGGSSENCMODE="disable"),
                          timeout=5, capture_output=True, text=True)


def primary(nodes):
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        for i in nodes:
            if sql(ports[i], "select 1").stdout == "1\n":
                return i
        time.sleep(0.1)
    raise AssertionError("no primary")


def cut_commit(proxy, endpoint, forwarded):
    client, _ = proxy.accept()
    with client, socket.create_connection((HOST, endpoint), timeout=4) as server:
        request = b""
        while ready := select.select([client, server], [], [], 4)[0]:
            for src in ready:
                data = src.recv(65536)
                if not data:
                    return
                if src is client:
                    server.sendall(data)
                    request += data
                    if request.endswith(b"COMMIT\0"):
                        forwarded.set()
                        return  # never forward the reply
                else:
                    client.sendall(data)


def start(i):
    env = dict(os.environ, VEDB_NODE_ID=str(i), VEDB_PORT=str(ports[i]),
               VEDB_DATA_DIR=str(Path(root) / str(i)), VEDB_RAFT_PORT=str(targets[i]),
               VEDB_PEERS=",".join(str(port(p)) for p in proxies))
    processes[i] = subprocess.Popen(["target/debug/vedb"], env=env)


def kill(i):
    process = processes.pop(i)
    process.kill()
    process.wait()


nodes = range(1, 4)
isolated = set()
processes = {}
proxies = [listener() for _ in nodes]
reserved = [listener() for _ in range(6)]
ports = dict(zip(nodes, map(port, reserved)))
targets = dict(zip(nodes, map(port, reserved[3:])))
for sock in reserved:
    sock.close()
with tempfile.TemporaryDirectory() as root:
    try:
        for i in nodes:
            threading.Thread(target=relay, args=(i, proxies[i-1], targets[i], isolated),
                             daemon=True).start()
            start(i)
        leader = primary(nodes)
        read = "select * from t"
        sql(ports[leader], "create table t(v int)", "begin", "insert into t values (42)",
            "commit").check_returncode()
        kill(leader)
        successor = primary(processes)
        assert sql(ports[successor], read).stdout == "42\n"
        start(leader)
        isolated.add(successor)
        assert sql(ports[successor], "insert into t values (99)").returncode != 0
        assert sql(ports[successor], read).returncode != 0
        current = primary(set(nodes) - isolated)
        assert sql(ports[current], read).stdout == "42\n"
        isolated.clear()
        with listener() as proxy:
            forwarded = threading.Event()
            threading.Thread(target=cut_commit, args=(proxy, ports[current], forwarded),
                             daemon=True).start()
            result = sql(port(proxy), "begin", "insert into t values (7)",
                         "insert into t values (8)", "COMMIT")
            assert forwarded.is_set() and result.returncode != 0
        kill(current)
        winner = primary(processes)
        rows = sql(ports[winner], read).stdout
        assert rows in ("42\n", "42\n7\n8\n"), rows
        assert sql(ports[winner], read).stdout == rows
        for i in list(processes):
            kill(i)
        for i in nodes:
            start(i)
        assert sql(ports[primary(nodes)], read).stdout == rows
    finally:
        for i in list(processes):
            kill(i)
