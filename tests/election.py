"""Black-box failover with stock psql and loopback TCP fault injection."""
import itertools
import os
import select
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

# Bash ignores SIGINT for background jobs. Let Ctrl-C unwind the voter cleanup.
signal.signal(signal.SIGINT, signal.default_int_handler)

HOST = "127.0.0.1"
BIN = os.environ.get("VEDB_BIN", "target/debug/vedb")
cut_transfer = threading.Event()
hold_rewrite = threading.Event()
rewrite_page = threading.Event()


def listener():
    return socket.create_server((HOST, 0))


def port(sock):
    return sock.getsockname()[1]


def fields(payload):
    """Read varints and length-delimited fields from Raft protobufs."""
    stream = iter(payload)

    def varint():
        value = 0
        for shift in range(0, 70, 7):
            byte = next(stream)
            value |= (byte & 127) << shift
            if byte < 128:
                return value
        raise AssertionError("invalid varint")

    for tag in stream:
        if tag >= 128:
            tag = (tag & 127) | (varint() << 7)
        assert tag % 8 in (0, 2)
        yield tag >> 3, varint() if tag % 8 == 0 else bytes(itertools.islice(stream, varint()))


def leaves_joint(entry):
    record = dict(fields(entry))
    return record.get(1) == 2 and not record.get(4)


def relay(index, proxy, target, isolated):
    while True:
        conn, _ = proxy.accept()
        with conn:
            try:
                data = conn.makefile("rb").read()
            except ConnectionResetError:
                continue
            # Forward every complete VED frame. The receiving voter validates
            # the format byte against the capabilities in the message.
            if not data.startswith(b"VED") or len(data) != 16 + int.from_bytes(data[4:8], "big"):
                continue  # voter killed mid-frame
            message = fields(data[8:-8])
            kind, destination, origin = (next(message)[1] for _ in range(3))
            if cut_transfer.is_set() and kind == 14:
                isolated.add(index)
                continue
            # Hold the last physical rewrite image before it reaches a quorum.
            # The row payload also exists in an earlier insert, so require
            # the changed page descriptor on the same append.
            if (hold_rewrite.is_set() and kind == 3 and b"!A;!P!lk,tv" in data
                    and b"z" * 3000 in data):
                rewrite_page.set()
                continue
            if hold_leave.is_set() and kind == 3 and any(
                    leaves_joint(entry) for tag, entry in message if tag == 7):
                leaving.set()
                continue
            if index in blocked:
                if destination > 3 and kind == 3:
                    learner_append.set()
                continue
            assert (destination - 1) % 3 + 1 == index
            source = (origin - 1) % 3 + 1
            if index in isolated or source in isolated:
                continue
            try:
                with socket.create_connection((HOST, target), timeout=1) as peer:
                    peer.sendall(data)
            except OSError:
                pass  # crashed voter


def sql(endpoint, *queries):
    args = ["psql", "-d", "postgres", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", HOST, "-p", str(endpoint)]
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
                        return
                else:
                    client.sendall(data)


def check_database(endpoint):
    for params, expected in [
        (b"user\0postgres\0database\0missing\0", b"E"),
        (b"user\0missing\0", b"E"),
        (b"user\0postgres\0", b"R"),
        (b"user\0other\0database\0postgres\0", b"R"),
    ]:
        packet = (3 << 16).to_bytes(4, "big") + params + b"\0"
        with socket.create_connection((HOST, endpoint), timeout=5) as conn:
            conn.sendall((len(packet) + 4).to_bytes(4, "big") + packet)
            with conn.makefile("rb") as stream:
                assert stream.read(1) == expected
                length = int.from_bytes(stream.read(4), "big")
                body = stream.read(length - 4)
                if expected == b"E":
                    assert b"C3D000" in body.split(b"\0"), body
                    assert stream.read(1) == b""


def lagging_replica(leader, follower):
    endpoint = replicas[follower]
    check_database(ports[leader])
    check_database(endpoint)
    show = "show vedb_applied_index"
    read = "select * from lag"
    grouped = "select k, count(*), count(v) from counts group by k"
    inserts = [f"insert into counts values ({row})" for row in ("1,4", "1,NULL", "NULL,7")] * 2
    assert sql(replicas[leader], show).returncode != 0
    sql(ports[leader], "create table counts(k int,v int)",
        "create table lag(v int)", "insert into lag values (1)").check_returncode()
    args = ["psql", "-d", "postgres", "-XAtq", "-h", HOST, "-p", str(endpoint)]
    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, env=dict(os.environ, PGSSLMODE="disable",
                          PGGSSENCMODE="disable")) as client:
        def query(statement):
            client.stdin.write(f"{statement};\n\\echo END :SQLSTATE\n".encode())
            client.stdin.flush()
            output = b""
            while select.select([client.stdout], [], [], 5)[0]:
                data = os.read(client.stdout.fileno(), 4096)
                assert data, output
                output += data
                if b"END " in output and output.endswith(b"\n"):
                    return output.decode()
            raise AssertionError(output)

        def wait_for(rows):
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                result = query(read)
                if result == rows + "END 00000\n":
                    return
                time.sleep(0.05)
            raise AssertionError(result)

        try:
            wait_for("1\n")
            assert query(grouped) == "END 00000\n"
            pause = Path(root) / str(follower) / "pause"
            pause.touch()
            before = query(show)
            sql(ports[leader], "begin", "insert into lag values (2)",
                "insert into lag values (3)", *inserts, "commit").check_returncode()
            assert sorted(sql(ports[leader], grouped).stdout.splitlines()) == ["1|4|2", "|2|2"]
            assert query(grouped) == "END 00000\n"
            assert sql(ports[leader], read).stdout == "1\n2\n3\n"
            assert query(read) == "1\nEND 00000\n"
            assert query(show) == before
            assert query("begin") == "END 00000\n"
            assert query("insert into lag values (4)").endswith("END 25006\n")
            assert query(read).endswith("END 25P02\n")
            assert query("rollback") == "END 00000\n"
            pause.unlink()
            wait_for("1\n2\n3\n")
            assert sorted(query(grouped).splitlines()) == ["1|4|2", "END 00000", "|2|2"]
            assert int(query(show).split()[0]) > int(before.split()[0])
        finally:
            client.terminate()


def start(i, bootstrap=False):
    env = dict(os.environ, VEDB_CHECKPOINT_ENTRIES="8" if bootstrap else "1",
               VEDB_TRANSFER="1", VEDB_CLUSTER_ID="42", VEDB_BOOTSTRAP=str(int(bootstrap)), VEDB_NODE_ID=str(i), VEDB_REPLICA_PORT=str(replicas[i]),
               VEDB_TEST_PAUSE_APPLY_FILE=str(Path(root) / str(i) / "pause"), VEDB_PORT=str(ports[i]),
               VEDB_DATA_DIR=str(Path(root) / str(i)), VEDB_RAFT_PORT=str(targets[i]),
               VEDB_PEERS=",".join(str(port(p)) for p in proxies))
    processes[i] = subprocess.Popen([BIN], env=env)


def kill(i):
    process = processes.pop(i)
    process.kill()
    process.wait()


def transfer(leader, target):
    return subprocess.run([BIN, "transfer-leadership", Path(root) / str(leader), str(target)],
                          capture_output=True, text=True, timeout=7)


def switchover(leader):
    target = next(i for i in nodes if i != leader)
    sql(ports[leader], "create table handoff(v int)").check_returncode()
    assert transfer(leader, leader).returncode != 0
    assert transfer(target, leader).returncode != 0

    # Drop TimeoutNow after the target has persisted the drain barrier.
    cut_transfer.set()
    failed = transfer(leader, target)
    assert target in isolated and "timed out" in failed.stderr, failed
    assert sql(ports[leader], "insert into handoff values(0)").returncode == 0
    isolated.clear()
    cut_transfer.clear()

    # Each successful pair produces one acknowledgement. The pending pair
    # at disconnect may commit, but must never become partially visible.
    args = ["psql", "-d", "postgres", "-XAtq", "-v", "ON_ERROR_STOP=1",
            "-h", HOST, "-p", str(ports[leader])]
    script = "".join(f"BEGIN; INSERT INTO handoff VALUES({n}); "
                     f"INSERT INTO handoff VALUES({-n}); COMMIT;\n\\echo ack{n}\n"
                     for n in range(1, 1001))
    with tempfile.TemporaryFile() as commands:
        commands.write(script.encode())
        commands.seek(0)
        with subprocess.Popen(args, stdin=commands, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, text=True) as writer:
            try:
                assert select.select([writer.stdout], [], [], 5)[0]
                assert [writer.stdout.readline() for _ in range(10)] == [f"ack{n}\n" for n in range(1, 11)]
                transfer(leader, target).check_returncode()
                writer.wait(timeout=5)
                assert writer.returncode != 0
                ack = [f"ack{n}" for n in range(1, 11)] + writer.stdout.read().splitlines()
            finally:
                writer.kill()

    assert ack == [f"ack{n}" for n in range(1, len(ack) + 1)]
    assert primary(nodes) == target
    expected = [0] + [v for i in range(1, len(ack) + 1) for v in (i, -i)]
    read = "select * from handoff"
    rows = list(map(int, sql(ports[target], read).stdout.splitlines()))
    assert rows in (expected, expected + [len(ack) + 1, -len(ack) - 1]), (rows, ack)
    assert sql(ports[target], read).stdout.splitlines() == list(map(str, rows))
    # Leave a reusable slot even if the transfer interrupted the writer
    # between transactions. The next insert can send VEDL to the quorum.
    sql(ports[target], "begin", "insert into handoff values(2000)", "rollback").check_returncode()
    isolated.add(leader)
    sql(ports[target], "insert into handoff values(2001)").check_returncode()
    assert sql(ports[leader], read).returncode != 0
    isolated.clear()
    assert sql(ports[leader], "insert into handoff values(2002)").returncode != 0
    assert sql(ports[target], read).stdout.splitlines() == list(map(str, rows + [2001]))
    print(f"transfer {leader} -> {target}, {len(ack)} acknowledged pairs", flush=True)
    return target


def checkpoint_with_open_writer(leader):
    endpoint = ports[leader]
    sql(endpoint, "create table t(v int)").check_returncode()
    args = ["psql", "-d", "postgres", "-XAtq", "-v", "ON_ERROR_STOP=1",
            "-h", HOST, "-p", str(endpoint)]
    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          env=dict(os.environ, PGSSLMODE="disable", PGGSSENCMODE="disable")) as writer:
        try:
            writer.stdin.write(b"begin; insert into t values(41); select * from t;\n")
            writer.stdin.flush()
            assert select.select([writer.stdout], [], [], 5)[0]
            assert writer.stdout.readline() == b"41\n"
            # Quorum barriers advance the log to a fresh checkpoint. The
            # second session's insert must be recovered from its suffix.
            path = Path(root) / str(leader) / "checkpoint.v1"
            before = path.read_bytes()
            for _ in range(8):
                sql(endpoint, "select 1").check_returncode()
                if path.read_bytes() != before:
                    break
            else:
                raise AssertionError("checkpoint failed to advance")
            snapshot = path.read_bytes()
            sql(endpoint, "insert into t values(42)").check_returncode()
            assert path.read_bytes() == snapshot
            kill(leader)
        finally:
            writer.terminate()


def interrupt_rewrite(leader):
    endpoint = ports[leader]
    create = "create table changing(k int primary key,v text)"
    rows = [f"insert into changing values({k},'{ch * 3000}')" for k, ch in enumerate("xyz")]
    sql(endpoint, create, *rows).check_returncode()
    change = "alter table changing alter column k type bigint"
    args = ["psql", "-d", "postgres", "-XAtq", "-v", "ON_ERROR_STOP=1",
            "-h", HOST, "-p", str(endpoint), "-c", change]
    hold_rewrite.set()
    with subprocess.Popen(args, env=dict(os.environ, PGSSLMODE="disable", PGGSSENCMODE="disable"),
                          stderr=subprocess.PIPE) as writer:
        try:
            assert rewrite_page.wait(5), "did not observe the last rewrite page"
            kill(leader)
            assert writer.wait(timeout=5) != 0
        finally:
            hold_rewrite.clear()
            if writer.poll() is None:
                writer.kill()
    successor = primary(processes)
    endpoint = ports[successor]
    for k, ch in enumerate("xyz"):
        assert sql(endpoint, f"select v from changing where k={k}").stdout == ch * 3000 + "\n"
    assert sql(endpoint, "select k from changing").stdout == "0\n1\n2\n"
    wide = "insert into changing values(2147483648,'wide')"
    assert sql(endpoint, wide).returncode != 0
    start(leader)
    sql(endpoint, change, wide).check_returncode()
    assert sql(endpoint, "select k from changing").stdout == "0\n1\n2\n2147483648\n"


def replace_volume(leader):
    lost, stale = sorted(set(nodes) - {leader})
    volume = Path(root) / str(lost)
    retired = Path(root) / "retired"
    replacement = Path(root) / "replacement"
    read = "select * from durable"
    isolated.add(stale)
    sql(ports[leader], "create table durable(v int)", "begin",
        "insert into durable values(123)", "commit").check_returncode()
    kill(lost)
    volume.rename(retired)
    kill(leader)
    isolated.clear()
    start(lost)
    time.sleep(2)
    for i in [lost, stale]:
        assert sql(ports[i], "insert into durable values(0)").returncode != 0
        assert sql(ports[i], "select 1").returncode != 0
    assert "quorum" in sql(ports[lost], read).stderr
    assert sql(replicas[lost], read).returncode != 0
    identity = (volume / "member").read_text()
    assert int(identity.split()[0]) > 3

    # Drop replication to the learner while allowing discovery requests out.
    blocked.add(lost)
    start(leader)
    assert sql(ports[primary(nodes)], read).stdout == "123\n"
    assert learner_append.wait(5)
    kill(lost)
    start(lost)
    hold_leave.set()
    blocked.clear()
    # Interrupt the leader after it enters joint consensus but before
    # either follower can acknowledge the final configuration.
    assert leaving.wait(10)
    kill(leader)
    hold_leave.clear()
    start(leader)
    deadline = time.monotonic() + 10
    while sql(replicas[lost], read).stdout != "123\n":
        assert time.monotonic() < deadline
        time.sleep(0.1)
    assert (volume / "member").read_text() == identity
    kill(leader)
    assert sql(ports[primary(processes)], read).stdout == "123\n"

    # A retired disk and one survivor cannot form a quorum.
    kill(lost)
    volume.rename(replacement)
    retired.rename(volume)
    start(lost)
    time.sleep(2)
    for i in processes:
        assert sql(ports[i], "select 1").returncode != 0
    kill(lost)
    volume.rename(retired)
    replacement.rename(volume)
    start(lost)
    assert sql(ports[primary(processes)], read).stdout == "123\n"

    kill(lost)
    volume.rename(replacement)
    start(lost)
    (Path(root) / str(leader)).rename(Path(root) / "second-loss")
    start(leader)
    time.sleep(2)
    for i in nodes:
        result = sql(ports[i], "select 1")
        assert result.returncode != 0
        if i != stale:
            assert "quorum" in result.stderr


hold_leave = threading.Event()
leaving = threading.Event()
blocked = set()
learner_append = threading.Event()
nodes = range(1, 4)
isolated = set()
processes = {}
proxies = [listener() for _ in nodes]
reserved = [listener() for _ in range(9)]
ports = dict(zip(nodes, map(port, reserved)))
targets = dict(zip(nodes, map(port, reserved[3:6])))
replicas = dict(zip(nodes, map(port, reserved[6:])))
for sock in reserved:
    sock.close()
with tempfile.TemporaryDirectory() as root:
    try:
        for i in nodes:
            threading.Thread(target=relay, args=(i, proxies[i-1], targets[i], isolated),
                             daemon=True).start()
            start(i, bootstrap=True)
        if sys.argv[1:] == ["--rewrite"]:
            interrupt_rewrite(primary(nodes))
            raise SystemExit(0)
        leader = switchover(primary(nodes))
        if os.environ.get("VEDB_TEST_TRANSFER_ONLY"):
            raise SystemExit(0)
        sql(ports[leader], "begin", "create table original(v int)",
            "insert into original values (67)", "alter table original rename to renamed",
            "commit").check_returncode()
        lagging_replica(leader, next(i for i in nodes if i != leader))
        read = "select * from t"
        reserved = sql(ports[leader],
                       "create table ticket(id bigint generated by default as identity (cache 5))",
                       "begin", "insert into ticket default values",
                       "select currval('ticket_id_seq')", "rollback")
        assert reserved.stdout == "1\n", reserved
        checkpoint_with_open_writer(leader)
        successor = primary(processes)
        assert sql(ports[successor], "insert into ticket default values",
                   "select * from ticket").stdout == "6\n"
        check_database(ports[successor])
        assert sql(ports[successor], "select * from original").returncode != 0
        assert sql(ports[successor], "select * from renamed").stdout == "67\n"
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
        assert sql(ports[primary(nodes)], "select nextval('ticket_id_seq')").stdout == "11\n"
        replace_volume(primary(nodes))
    finally:
        for i in list(processes):
            kill(i)

# Bootstrap a separate cluster and relay network. A replacement learner
# must replay the entire retained prefix, so the rewrite's large images
# and interrupted leadership must not affect its catch-up deadline.
subprocess.run([sys.executable, __file__, "--rewrite"], check=True)
