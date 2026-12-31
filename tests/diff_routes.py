"""Real SQL and peer connections. Substitute loopback ports and an in-memory Pod API."""
from contextlib import ExitStack
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

import pytest
from psycopg import pq

from serializable import Primary
from ssi_watchdog import supervised
from deploy.kubernetes import routes
from servers import servers

ROOT = Path.cwd()

BINARY = ROOT / "target/debug/vedb"
NAMES = routes.NAMES
PRIMARY, REPLICA = 5432, 5433


def credentials():
    with servers() as (postgres, _):
        admin = pq.PGconn.connect(f"{postgres} user=postgres dbname=postgres".encode())
        verifier = admin.encrypt_password(b"test", b"router", b"scram-sha-256")
        admin.finish()
    return verifier


def wait(check):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if result := check():
            return result
        time.sleep(0.1)
    raise AssertionError(f"routes failed to converge: {pods}")


def api(name, patch=None):
    pod = pods[name]
    if patch:
        meta = patch["metadata"]
        assert meta["resourceVersion"] == pod["metadata"]["resourceVersion"]
        pod["metadata"]["labels"].update(meta["labels"])
    return pod


def check(name, listener):
    return routes.probe("127.0.0.1", ports[name, listener])


def reconcile():
    routes.reconcile(api, check)
    return {name: pod["metadata"]["labels"].get(routes.ROLE) for name, pod in pods.items()}


def ready():
    labels = reconcile()
    if list(labels.values()).count("replica") == 2:
        return next(n for n, role in labels.items() if role == "primary")


def connect(name, listener):
    return pq.PGconn.connect(f"hostaddr=127.0.0.1 port={ports[name, listener]} dbname=postgres".encode())


def start(ids, bootstrap=False, restart=None, proxies=None):
    for i, name in enumerate(NAMES):
        if restart is not None and name != restart:
            continue
        member = ids[i]
        env = dict(os.environ, VEDB_CLUSTER_ID="42", VEDB_BOOTSTRAP=str(int(bootstrap)),
                   VEDB_NODE_ID=str(i + 1), VEDB_DATA_DIR=f"member-{member}", VEDB_TRANSFER="1",
                   VEDB_RAFT_HOST="127.0.0.1",
                   VEDB_PEERS=",".join(f"{m}@127.0.0.1:{ports[n, 5600]}" for m, n in zip(ids, NAMES)),
                   VEDB_PEER_CA="ca.pem", VEDB_PEER_CERT=f"{member}.pem", VEDB_PEER_KEY=f"{member}.key",
                   VEDB_PORT=str(ports[name, PRIMARY]), VEDB_REPLICA_PORT=str(ports[name, REPLICA]),
                   VEDB_SQL_CERT="sql.pem", VEDB_SQL_KEY="sql.key", VEDB_SQL_ROLES="roles",
                   VEDB_TEST_PAUSE_APPLY_FILE=f"pause-{name}")
        if proxies:
            env["VEDB_RAFT_PORT"] = str(ports[name, 5600])
            env["VEDB_PEERS"] = ",".join(
                f"{m}@127.0.0.1:{proxies[name, n]}" for m, n in zip(ids, NAMES))
        child = subprocess.Popen([BINARY], env=env)
        if restart is None:
            voters.append(child)
        else:
            voters[i] = child
        pods[name] = {"metadata": {"uid": name, "labels": {}, "resourceVersion": str(member)},
                      "status": {"podIP": name, "conditions": [{"type": "Ready", "status": "True"}]}}


def stop():
    for voter in voters:
        voter.kill()
        voter.wait()
    voters.clear()


def exercise():
    start([1, 2, 3], bootstrap=True)
    leader = wait(ready)
    old = connect(leader, PRIMARY)
    assert old.exec_(b"create table t (v int)").status == pq.ExecStatus.COMMAND_OK
    followers = [n for n in NAMES if n != leader]
    assert wait(ready) == leader
    replica = connect(followers[0], REPLICA)
    error = replica.exec_(b"begin isolation level serializable")
    assert error.error_field(pq.DiagnosticField.SQLSTATE) == b"0A000"
    assert replica.exec_(b"begin isolation level repeatable read").command_status == b"BEGIN"
    for name in followers:
        Path("pause-" + name).touch()
    assert old.exec_(b"insert into t values (42)").status == pq.ExecStatus.COMMAND_OK
    assert old.exec_(b"select * from t").get_value(0, 0) == b"42"
    assert reconcile() == {leader: "primary", **dict.fromkeys(followers)}
    assert replica.exec_(b"select * from t").ntuples == 0
    for name in followers:
        Path("pause-" + name).unlink()
    assert wait(ready) == leader

    fresh = connect(followers[0], REPLICA)
    wait(lambda: fresh.exec_(b"select * from t").ntuples == 1)
    fresh.finish()
    pinned = replica.exec_(b"select * from t")
    assert pinned.status == pq.ExecStatus.TUPLES_OK and pinned.ntuples == 0

    # Reserve an outcome without sending COMMIT to the old leader.
    epoch = Primary()
    approved = epoch.begin()
    writer = connect(leader, PRIMARY)
    assert writer.exec_(b"begin isolation level repeatable read").command_status == b"BEGIN"
    assert writer.exec_(b"insert into t values (99)").command_status == b"INSERT 0 1"
    approved.writes.add("t", (99, 99))
    assert epoch.reserve(approved) == b"COMMIT"

    # Leave the old selector results in place through a planned transfer.
    target = followers[0]
    subprocess.run([BINARY, "transfer-leadership", f"member-{NAMES.index(leader)+1}",
                    str(NAMES.index(target)+1)], timeout=8, check=True)
    wait(lambda: check(target, PRIMARY))
    epoch.lose_leadership()
    with pytest.raises(ConnectionError):
        epoch.publish(approved, lambda: pytest.fail("stale approval"))
    writer.finish()
    assert old.exec_(b"select * from t").status == pq.ExecStatus.FATAL_ERROR
    assert connect(leader, PRIMARY).status == pq.ConnStatus.BAD
    assert connect(target, REPLICA).status == pq.ConnStatus.BAD
    result = replica.exec_(b"insert into t values (99)")
    assert result.error_field(pq.DiagnosticField.SQLSTATE) == b"25006"
    old.finish()
    replica.finish()
    assert wait(ready) == target

    for ids in ([1, 2, 3], [1, 5, 3]):
        stop()
        assert not any(reconcile().values())
        start(ids)
        leader = wait(ready)
        for name in NAMES:
            conn = connect(name, PRIMARY if name == leader else REPLICA)
            result = conn.exec_(b"select * from t")
            assert result.ntuples == 1 and result.get_value(0, 0) == b"42"
            conn.finish()


def test_routes(request, tmp_path, monkeypatch):
    if not supervised(request):
        run_cluster(tmp_path, monkeypatch, exercise)


def run_cluster(tmp_path, monkeypatch, workload):
    global ports, voters, pods
    verifier = credentials()
    monkeypatch.chdir(tmp_path)
    subprocess.run([sys.executable, ROOT / "tests/peer_tls.py", "credentials"], check=True)
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt",
                    "ec_paramgen_curve:prime256v1", "-nodes", "-days", "1",
                    "-subj", "/CN=vedb", "-addext", "subjectAltName=DNS:vedb,DNS:vedb-repl",
                    "-keyout", "sql.key", "-out", "sql.pem"], capture_output=True, check=True)
    Path("roles").write_bytes(b"VEDB-SQL-1 42\n1 router " + verifier + b"\n")
    environment = dict(PGHOST="vedb", PGUSER="router", PGPASSWORD="test", PGSSLMODE="verify-full",
                       PGCHANNELBINDING="require", PGSSLROOTCERT="sql.pem", PGGSSENCMODE="disable")
    for key, value in environment.items():
        monkeypatch.setenv(key, value)
    with ExitStack() as stack:
        ports = {(name, port): stack.enter_context(socket.create_server(("127.0.0.1", 0))).getsockname()[1]
                 for name in NAMES for port in (PRIMARY, REPLICA, 5600)}
    voters, pods = [], {}
    try:
        workload()
    finally:
        stop()
