"""Start three disposable loopback members for a single comparison."""
from argparse import ArgumentParser
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
from time import monotonic, sleep

from measure import connect, query, run

ROOT = Path(__file__).resolve().parents[2]
BINARY = ROOT / "target/debug/vedb"
NODES = range(3)


def patroni_config(i, ports, quorum, password):
    def addr(port):
        return f"127.0.0.1:{port}"
    sql, rest, raft = ports[i]
    return {
        "scope": "comparison", "name": f"member{i}",
        "restapi": {"listen": addr(rest), "connect_address": addr(rest)},
        "raft": {"self_addr": addr(raft), "data_dir": os.getcwd(),
                 "partner_addrs": [addr(ports[j][2]) for j in NODES if i != j]},
        "bootstrap": {
            "dcs": {"ttl": 20, "loop_wait": 2, "retry_timeout": 5,
                    "synchronous_mode": "quorum" if quorum else False,
                    "synchronous_mode_strict": quorum, "synchronous_node_count": 1,
                    "postgresql": {"parameters": {"synchronous_commit": "on", "fsync": "on"}}},
            "initdb": ["data-checksums", {"encoding": "UTF8"}, {"locale": "C"}],
            "pg_hba": ["local all all trust", "host replication replicator 127.0.0.1/32 scram-sha-256",
                       "host all all 127.0.0.1/32 scram-sha-256"]},
        "postgresql": {"listen": addr(sql), "connect_address": addr(sql),
                       "data_dir": str(Path(f"pg{i}").resolve()),
                       "parameters": {"unix_socket_directories": os.getcwd()},
                       "authentication": {
                           "replication": {"username": "replicator", "password": password},
                           "superuser": {"username": "postgres", "password": password}}}}


@contextmanager
def cluster(mode, archive):
    with ExitStack() as stack:
        ports = [[stack.enter_context(socket.create_server(("127.0.0.1", 0))).getsockname()[1]
                  for _ in NODES] for _ in NODES]
    patroni = mode != "vedb"
    password = secrets.token_hex(16)
    if not patroni:
        subprocess.run([sys.executable, ROOT / "tests/peer_tls.py", "credentials"],
                       timeout=20, check=True)
    if any(key.startswith(("PATRONI_", "VEDB_ARCHIVE_")) for key in os.environ):
        raise RuntimeError("remove inherited Patroni and archive configuration")
    if archive:
        os.environ.update(VEDB_ARCHIVE_BUCKET=os.environ["VEDB_TEST_ARCHIVE_BUCKET"],
                          VEDB_ARCHIVE_CLUSTER="42", VEDB_ARCHIVE_HISTORY="1")
    children = []
    try:
        for i, (sql, replica, _) in enumerate(ports):
            if patroni:
                path = Path(f"node{i}.yml")
                path.write_text(json.dumps(patroni_config(i, ports, mode == "quorum", password)))
                children.append(subprocess.Popen(["patroni", path], stdout=sys.stderr))
            else:
                peers = ",".join(f"{j+1}@127.0.0.1:{ports[j][2]}" for j in NODES)
                env = dict(os.environ, VEDB_CLUSTER_ID="42", VEDB_BOOTSTRAP="1",
                           VEDB_ACTIVATE_INDEX_READER=str(BINARY), VEDB_NODE_ID=str(i+1),
                           VEDB_DATA_DIR=f"member{i}", VEDB_PEERS=peers,
                           VEDB_PORT=str(sql), VEDB_REPLICA_PORT=str(replica),
                           VEDB_PEER_CA="ca.pem", VEDB_PEER_KEY=f"{i+1}.key",
                           VEDB_PEER_CERT=f"{i+1}.pem")
                children.append(subprocess.Popen([BINARY], env=env, stdout=sys.stderr))

        def endpoint(i, read=False):
            port = ports[i][int(read and not patroni)]
            return f"host=127.0.0.1 port={port} dbname=postgres user=postgres sslmode=disable password={password}"

        def probe(i, read=False):
            if children[i].poll() is not None:
                return False
            sql = "SELECT pg_is_in_recovery()" if patroni else "SHOW vedb_applied_index"
            cmd = ["psql", "-XAtqw", "-c", sql, "-h", "127.0.0.1", "-U", "postgres",
                   "-d", "postgres", "-p", str(ports[i][int(read and not patroni)])]
            try:
                reply = subprocess.run(cmd, capture_output=True, timeout=2, text=True,
                                       env=dict(os.environ, PGPASSWORD=password))
            except subprocess.TimeoutExpired:
                return False
            return reply.returncode == 0 and (not patroni or reply.stdout.strip() == ("t" if read else "f"))

        def discover(count):
            deadline = monotonic() + 90
            while monotonic() < deadline:
                if sum(p.poll() is None for p in children) < count + 1:
                    raise RuntimeError("cluster member exited")
                leaders = [i for i in NODES if probe(i)]
                if len(leaders) == 1:
                    followers = [i for i in NODES if i not in leaders and probe(i, True)]
                    if len(followers) == count:
                        return leaders[0], followers
                sleep(.25)
            raise RuntimeError("cluster failed to converge")

        leader, followers = discover(2)
        original = leader
        if patroni:
            with connect(lambda: endpoint(leader)) as conn:
                deadline = monotonic() + 30
                while True:
                    sync = query(conn, "SELECT sync_state FROM pg_stat_replication WHERE state='streaming'")
                    states = [sync.get_value(i, 0) for i in range(sync.ntuples)]
                    if states == ([b"quorum"] if mode == "quorum" else [b"async"]) * 2:
                        break
                    if monotonic() >= deadline:
                        raise RuntimeError("replication mode mismatch", states)
                    sleep(.2)

        def inject(fault):
            nonlocal leader, followers
            if fault == "archive":
                engine = os.environ.get("CONTAINER_ENGINE", "docker")
                container = os.environ["VEDB_TEST_EMULATOR_CONTAINER"]
                with connect(lambda: endpoint(leader)) as conn:
                    def applied():
                        return int(query(conn, "SHOW vedb_applied_index").get_value(0, 0))

                    subprocess.run([engine, "pause", container], check=True, timeout=10,
                                   stdout=sys.stderr)
                    try:
                        began = monotonic()
                        before = applied()
                        sleep(3)
                        after = applied()
                        ended = monotonic()
                    finally:
                        subprocess.run([engine, "unpause", container], check=True, timeout=10,
                                       stdout=sys.stderr)
                return began, ended, {"paused_at": before, "resumed_at": after}
            if fault == "leader":
                children[leader].kill()
                children[leader].wait(timeout=5)
                if patroni:
                    stop_postgres(leader)
                began = monotonic()
                reader_node = followers[0]
                leader, followers = discover(1)
                if original == leader:
                    raise RuntimeError("no promotion")
                return began, monotonic(), {"old_leader": original, "new_leader": leader,
                                            "reader_node": reader_node}
            else:
                targets = followers if fault == "quorum" else followers[-1:]
                pids = []
                for i in targets:
                    if patroni:
                        with connect(lambda: endpoint(i)) as conn:
                            receiver = query(conn, "SELECT pid FROM pg_stat_wal_receiver")
                            if receiver.ntuples != 1:
                                raise RuntimeError("WAL receiver unavailable")
                            pids.append(int(receiver.get_value(0, 0)))
                    else:
                        pids.append(children[i].pid)
                stopped = []
                try:
                    for pid in pids:
                        os.kill(pid, signal.SIGSTOP)
                        stopped.append(pid)
                    began = monotonic()
                    sleep(2)
                    ended = monotonic()
                finally:
                    for pid in stopped:
                        os.kill(pid, signal.SIGCONT)
                return began, ended, {}

        yield lambda: endpoint(leader), lambda: endpoint(followers[0], True), inject
    finally:
        for child in children:
            if child.poll() is None:
                child.terminate()
        for child in children:
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=5)
        if patroni:
            for i in NODES:
                if Path(f"pg{i}/postmaster.pid").exists():
                    stop_postgres(i)


def stop_postgres(i):
    subprocess.run(["pg_ctl", "-D", f"pg{i}", "-m", "immediate", "stop"],
                   check=True, timeout=15, stdout=sys.stderr)


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["vedb", "async", "quorum"])
    parser.add_argument("--sweep", action="store_true", help="baseline at 1/2/4 writers with 0/1 readers")
    parser.add_argument("--writers", type=int, default=1)
    parser.add_argument("--readers", type=int, default=0)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--fault", choices=["baseline", "leader", "slow", "quorum", "archive"], default="baseline")
    args = parser.parse_args()
    if args.writers < 1 or args.readers < 0 or args.seconds < 1:
        parser.error("invalid workload size")
    if args.sweep and args.fault != "baseline":
        parser.error("run faults separately")
    archive = args.fault == "archive"
    if archive and (args.mode != "vedb" or "VEDB_TEST_EMULATOR_CONTAINER" not in os.environ):
        parser.error("run vedb --fault archive under tests/archive.sh")
    with tempfile.TemporaryDirectory() as work:
        os.chdir(work)
        with cluster(args.mode, archive) as endpoints:
            cells = ([(w, r) for r in (0, 1) for w in (1, 2, 4)]
                     if args.sweep else [(args.writers, args.readers)])
            for index, (args.writers, args.readers) in enumerate(cells):
                if index:
                    with connect(endpoints[0]) as conn:
                        for name in ("accounts", "receipts"):
                            query(conn, f"DROP TABLE {name}", b"DROP TABLE")
                report = run(args, *endpoints)
                if archive:
                    if report["resumed_at"] <= report["paused_at"] or not report["acks_during_injection"]:
                        raise RuntimeError("no commits during archive stall")
                    deadline = monotonic() + 60
                    while monotonic() < deadline:
                        position = subprocess.check_output([BINARY, "archive-position"], timeout=10)
                        frontier = int(position.split()[2].split(b"=")[1])
                        if frontier >= report["resumed_at"]:
                            break
                        sleep(.5)
                    else:
                        raise RuntimeError("archive failed to catch up")
                    report["verified_after_resume"] = frontier
                print(json.dumps(report), flush=True)
                if (not report["writes_s"] or (args.readers and not report["reads_s"])
                        or (args.mode != "async" and report["lost"])
                        or report.get("ack_gap_s", 0) is None):
                    raise SystemExit(1)
