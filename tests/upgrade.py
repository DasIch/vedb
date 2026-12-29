"""Exercise rolling upgrades with real binaries. See ADR 024 for revisions and usage."""
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time

ved1, previous, current = sys.argv[1:]
sequence = ved1 == "--sequence"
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

    def start(i, binary, path=None, bootstrap=False):
        env = dict(os.environ, VEDB_PORT=ports[i], VEDB_DATA_DIR=str(path or root / str(i + 1)))
        if path is None:
            env.update(VEDB_PEERS=",".join(ports[3:]), VEDB_TRANSFER="1",
                       VEDB_BOOTSTRAP=str(int(bootstrap)), VEDB_CLUSTER_ID="57",
                       VEDB_NODE_ID=str(i + 1))
            if binary == current and ved1 != "--typed" and not sequence:
                env["VEDB_ACTIVATE_FORMAT_2_READER"] = current
        with (root / f"{i}.log").open("ab") as log:
            processes[i] = subprocess.Popen([binary], env=env, stderr=log)

    def transfer(before, target):
        subprocess.run([current, "transfer-leadership", root / str(before + 1),
                        str(target + 1)], timeout=8, check=True)
        assert leader() == target

    def stop(i):
        proc = processes.pop(i)
        proc.kill()
        proc.wait()

    def refused():
        proc = processes.pop(0)
        try:
            assert proc.wait(timeout=5) > 0
        finally:
            proc.kill()
            proc.wait()

    try:
        if ved1 == "--typed" or sequence:
            for i in members:
                start(i, current if i else previous, bootstrap=True)
            primary = leader()
            if primary != 0:
                transfer(primary, 0)
            sql(0, "create table t(v int)").check_returncode()
            sql(0, "insert into t values(1)").check_returncode()
            transfer(0, 1)
            create = "create sequence s cache 4" if sequence else "create table typed(a int, b text)"
            denied = sql(1, create)
            assert denied.returncode and "all voters must support" in denied.stderr, denied
            sql(1, "insert into t values(2)").check_returncode()
            transfer(1, 0)
            assert sql(0, "select * from t").stdout == "1\n2\n"
            transfer(0, 1)
            stop(0)
            start(0, current)
            for _ in range(100):
                result = sql(1, create)
                if result.returncode == 0:
                    break
                assert "all voters must support" in result.stderr, result
                time.sleep(.05)
            else:
                raise AssertionError("catalog change not enabled after upgrade")
            if sequence:
                assert sql(1, "select nextval('s')").stdout == "1\n"
            else:
                sql(1, "insert into typed values(NULL,'new')").check_returncode()
            transfer(1, 0)
            if sequence:
                assert sql(0, "select nextval('s')").stdout == "5\n"
            else:
                assert sql(0, "select * from typed").stdout == "|new\n"
            stop(0)
            start(0, previous)
            refused()
            log = (root / "0.log").read_text()
            assert ("invalid table descriptor" if sequence else "invalid catalog change") in log, log
            start(0, current)
            primary = leader()
            if primary != 0:
                transfer(primary, 0)
            assert sql(0, "select * from t").stdout == "1\n2\n"
            if sequence:
                assert sql(0, "select nextval('s')").stdout == "9\n"
            else:
                assert sql(0, "select * from typed").stdout == "|new\n"
            sys.exit(0)

        # Interrupt after a complete source frame. Verify both histories
        # on independent copies with their corresponding recovery binaries.
        old = root / "old"
        old.mkdir()
        wal = old / "0000000000000000.wal"
        fixture = Path("tests/fixtures/ved1.wal").read_bytes()
        wal.write_bytes(fixture + b"VED9")
        partial = root / "partial"
        assert subprocess.run([current, "upgrade", old, partial]).returncode != 0
        start(0, current, partial)
        refused()
        wal.write_bytes(fixture)
        new = root / "new"
        subprocess.run([current, "upgrade", old, new], check=True)
        for binary, source in [(ved1, old), (current, new)]:
            copy = shutil.copytree(source, root / (source.name + "-restore"))
            start(0, binary, copy)
            assert sql(leader(), "select * from t").stdout == "1\n2\n"
            stop(0)

        for i in members:
            start(i, current if i else previous, bootstrap=True)
        before = leader()
        sql(before, "create table t(v int)").check_returncode()
        target = 0 if before else 1
        transfer(before, target)
        sql(target, "insert into t values(1)").check_returncode()
        # The previous binary can restart and read the complete mixed WAL.
        stop(0)
        start(0, previous)
        primary = leader()
        if primary != 0:
            transfer(primary, 0)
        assert sql(0, "select * from t").stdout == "1\n"
        stop(0)
        start(0, current)
        for _ in range(100):
            sql(leader(), "select * from t").check_returncode()
            if all("applied format epoch 2" in (root / f"{i}.log").read_text()
                   for i in members):
                break
            time.sleep(.05)
        else:
            raise AssertionError("missing activation record")
        sql(leader(), "insert into t values(2)").check_returncode()
        stop(0)
        start(0, previous)
        refused()
        assert "invalid redo command" in (root / "0.log").read_text()
        start(0, current)
        assert sql(leader(), "select * from t").stdout == "1\n2\n"
    finally:
        for i in list(processes):
            stop(i)
