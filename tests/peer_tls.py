"""Three independent TCP voters, a dedicated CA and disposable key pairs."""
from contextlib import ExitStack
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

nodes = (1, 2, 3)


def openssl(*args):
    subprocess.run(["openssl", *args], check=True, capture_output=True)


def issue(member, name, ca="ca"):
    Path("ext").write_text(f"subjectAltName=DNS:peer.{member}.cluster-42.vedb\n"
                           "extendedKeyUsage=clientAuth,serverAuth\n")
    openssl("req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
            "-nodes", "-subj", f"/CN={member}", "-keyout", name + ".key", "-out", "request")
    openssl("x509", "-req", "-in", "request", "-CA", ca + ".pem", "-CAkey", ca + ".key",
            "-CAcreateserial", "-days", "1", "-extfile", "ext", "-out", name + ".pem")


def settings(slot, ids, cert, bootstrap=False):
    return dict(os.environ, VEDB_CLUSTER_ID="42", VEDB_NODE_ID=str(slot),
                VEDB_BOOTSTRAP=str(int(bootstrap)), VEDB_DATA_DIR=f"member-{ids[slot-1]}",
                VEDB_PORT=str(ports[slot]), VEDB_REPLICA_PORT=str(replicas[slot]),
                VEDB_PEERS=",".join(f"{n}@{addr}" for n, addr in zip(ids, addresses)),
                VEDB_PEER_CA="ca.pem", VEDB_PEER_KEY=cert + ".key", VEDB_PEER_CERT=cert + ".pem")


def start(slot, ids=nodes, cert=None, bootstrap=False):
    config = settings(slot, ids, cert or str(ids[slot - 1]), bootstrap)
    servers[slot] = subprocess.Popen([binary], env=config, stdout=subprocess.PIPE, text=True)
    assert "Listening" in servers[slot].stdout.readline()


def stop(slot):
    child = servers.pop(slot)
    child.terminate()
    child.wait(timeout=5)


def query(port, statement):
    return subprocess.run(["psql", "-XqAt", "-h", "127.0.0.1", "-p", str(port),
                           "-U", "postgres", "-d", "postgres", "-c", statement],
                          capture_output=True, timeout=5, text=True)


def wait_for(check):
    for _ in range(120):
        result = check()
        if result:
            return result
        time.sleep(0.1)
    raise AssertionError("TLS cluster failed to progress")


def primary():
    return wait_for(lambda: next((s for s in servers
                                 if query(ports[s], "SELECT 1").stdout == "1\n"), None))


def credentials():
    for ca in ("ca", "foreign"):
        openssl("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
                "-nodes", "-days", "1", "-subj", f"/CN={ca}", "-addext", "basicConstraints=critical,CA:TRUE",
                "-keyout", ca + ".key", "-out", ca + ".pem")
    for member in (*nodes, 5):
        issue(member, str(member))
    issue(2, "foreign2", ca="foreign")
    issue(2, "rotated")


def exercise():
    credentials()
    # Fail closed on an incorrect local identity and accidental plaintext.
    config = settings(1, nodes, "2", True)
    for peers, error in [(config["VEDB_PEERS"], "identity mismatch"),
                         ("6101,6102,6103", "TLS requires")]:
        result = subprocess.run([binary], env=config | {"VEDB_PEERS": peers},
                                capture_output=True, text=True, timeout=5)
        assert result.returncode and error in result.stderr, result

    start(1, bootstrap=True)
    start(2, cert="foreign2", bootstrap=True)
    time.sleep(2)
    assert all(query(ports[s], "SELECT 1").returncode for s in servers)
    stop(2)
    start(2)
    leader = primary()
    query(ports[leader], "CREATE TABLE rows (n int)").check_returncode()
    query(ports[leader], "INSERT INTO rows VALUES (42)").check_returncode()
    read = "SELECT n FROM rows"
    start(3, bootstrap=True)
    wait_for(lambda: query(replicas[3], read).stdout == "42\n")
    stop(2)
    start(2, cert="rotated")
    stop(3)
    assert query(ports[primary()], read).stdout == "42\n"

    # Preauthorize member 5 for slot 2. One remaining voter plus the new
    # certificate cannot form a quorum until voter 3 returns.
    stop(2)
    stop(1)
    replacement = (1, 5, 3)
    start(1, replacement)
    start(2, replacement)
    time.sleep(2)
    assert all(query(ports[s], "SELECT 1").returncode for s in servers)
    start(3, replacement)
    primary()
    wait_for(lambda: query(replicas[2], read).stdout == "42\n")
    stop(3)
    query(ports[primary()], "INSERT INTO rows VALUES (43)").check_returncode()

    # Even explicitly trusting the old certificate again cannot undo
    # retirement recorded in the journal.
    stop(2)
    stop(1)
    start(1)
    start(2)
    time.sleep(2)
    assert all(query(ports[s], "SELECT 1").returncode for s in servers)
    stop(2)
    stop(1)
    start(1, replacement)
    start(2, replacement)
    assert query(ports[primary()], read).stdout == "42\n43\n"


if sys.argv[1:] == ["credentials"]:
    credentials()
    sys.exit(0)

binary = Path(os.environ["VEDB_BIN"]).resolve()
with tempfile.TemporaryDirectory() as work:
    os.chdir(work)
    # Linux routes all of 127/8. macOS only provisions 127.0.0.1 by default.
    hosts = ["127.0.0.1", "127.0.0.2", "127.0.0.3"] if sys.platform == "linux" else [
        "127.0.0.1", "::1", "127.0.0.1"]
    with ExitStack() as stack:
        def reserve(host):
            family = socket.AF_INET6 if ":" in host else socket.AF_INET
            sock = stack.enter_context(socket.create_server((host, 0), family=family))
            return sock.getsockname()[1]

        addresses = [f"[{host}]:{reserve(host)}" if ":" in host else f"{host}:{reserve(host)}"
                     for host in hosts]
        ports = {s: reserve("127.0.0.1") for s in nodes}
        replicas = {s: reserve("127.0.0.1") for s in nodes}
    servers = {}
    try:
        exercise()
    finally:
        for slot in list(servers):
            stop(slot)
