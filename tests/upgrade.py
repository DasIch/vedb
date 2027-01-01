"""Exercise same-build format activation, leadership transfer and recovery."""
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

current, = sys.argv[1:]
host = "127.0.0.1"
members = range(3)
with tempfile.TemporaryDirectory() as root:
    root = Path(root)
    sockets = [socket.create_server((host, 0)) for _ in range(6)]
    ports = [str(sock.getsockname()[1]) for sock in sockets]
    for sock in sockets:
        sock.close()
    processes = {}

    def sql(i, query):
        return subprocess.run(
            ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", "postgres",
             "-h", host, "-p", ports[i], "-c", query],
            env=dict(os.environ, PGSSLMODE="disable", PGGSSENCMODE="disable"),
            timeout=5, capture_output=True, text=True,
        )

    def leader():
        for _ in range(100):
            for i in processes:
                if sql(i, "select 1").stdout == "1\n":
                    return i
            time.sleep(.05)
        raise AssertionError("no primary")

    def start(i, activate=False, bootstrap=False):
        env = dict(os.environ, VEDB_PORT=ports[i], VEDB_DATA_DIR=str(root / str(i + 1)))
        env.update(VEDB_PEERS=",".join(ports[3:]), VEDB_TRANSFER="1",
                   VEDB_BOOTSTRAP=str(int(bootstrap)), VEDB_CLUSTER_ID="57",
                   VEDB_NODE_ID=str(i + 1))
        if activate:
            for mode in ("FORMAT_2", "INDEX", "LOGICAL"):
                env[f"VEDB_ACTIVATE_{mode}_READER"] = current
        with (root / f"{i}.log").open("ab") as log:
            processes[i] = subprocess.Popen([current], env=env, stderr=log)

    def transfer(before, target):
        subprocess.run([current, "transfer-leadership", root / str(before + 1),
                        str(target + 1)], timeout=8, check=True)
        assert leader() == target

    def stop(i):
        proc = processes.pop(i)
        proc.kill()
        proc.wait()

    try:
        for i in members:
            start(i, bootstrap=True)
        primary = leader()
        sql(primary, "create table t(v int)").check_returncode()
        sql(primary, "insert into t values(1)").check_returncode()
        for i in members:
            stop(i)
        for i in members:
            start(i, activate=True)
        markers = ("applied format epoch 2", "applied secondary index format",
                   "applied logical capture")
        for _ in range(100):
            sql(leader(), "select 1").check_returncode()
            if all(marker in (root / f"{i}.log").read_text()
                   for i in members for marker in markers):
                break
            time.sleep(.05)
        else:
            raise AssertionError("missing activation record")
        primary = leader()
        sql(primary, "update t set v=2 where v=1").check_returncode()
        target = (primary + 1) % 3
        transfer(primary, target)
        assert sql(target, "select v from t where v=2").stdout == "2\n"
        for i in members:
            stop(i)
        for i in members:
            start(i)
        primary = leader()
        assert sql(primary, "select * from t").stdout == "2\n"
        sql(primary, "insert into t values(3)").check_returncode()
        assert sql(primary, "select v from t where v=3").stdout == "3\n"
    finally:
        for i in list(processes):
            stop(i)
