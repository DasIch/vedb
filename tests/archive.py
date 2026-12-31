"""Run against AWS Emulator on loopback with --auth off."""
from http.client import HTTPSConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
import re
import ssl
import threading
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import uuid

binary = Path(os.environ.get("VEDB_BIN", "target/debug/vedb")).resolve()
bucket = "vedb-" + uuid.uuid4().hex
endpoint = "https://127.0.0.1:" + os.environ["VEDB_TEST_EMULATOR_PORT"]
url = endpoint + "/" + bucket
env = dict(os.environ, VEDB_ARCHIVE_BUCKET=bucket, VEDB_ARCHIVE_CLUSTER="17",
           VEDB_ARCHIVE_HISTORY="9", VEDB_PORT="0", VEDB_DATA_DIR="voter")


class ArchiveProxy(BaseHTTPRequestHandler):
    """Observe signed SDK requests and interrupt PUTs at the emulator boundary."""

    def log_message(self, *args):
        pass

    def forward(self):
        key = self.path.partition("?")[0].rsplit("/", 1)[-1]
        put = self.command == "PUT"
        if put:
            assert self.headers["If-None-Match"] == "*"
        if self.server.record:
            login = re.search(r"Credential=([a-zA-Z0-9]+)/", self.headers["Authorization"])[1]
            if login != "Reader":
                assert self.headers["X-Amz-Security-Token"] == "archive-test-session"
            with open("signed", "a") as log:
                print(login, self.command, file=log)
            if not put and key in ("2.base", "2.manifest"):
                with open("base-reads", "a") as log:
                    print(login, key, file=log)
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.server.retry == self.command:
            self.server.retry = None
            self.send_response(503)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if self.command == self.server.oversize:
            self.send_response(200 if put else 500)
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            self.wfile.write(b"1001\r\n" + b"x" * 4097 + b"\r\n0\r\n\r\n")
            return
        if put and key == self.server.stop and not self.server.lose_reply:
            return
        stall = Path("stall")
        if put and stall.exists() and key == stall.read_text() + ".wal":
            with open("attempts", "a") as log:
                print("put", file=log)
            while stall.exists():
                time.sleep(0.05)
        upstream = HTTPSConnection("127.0.0.1", int(os.environ["VEDB_TEST_EMULATOR_PORT"]),
                                   context=self.server.upstream, timeout=10)
        try:
            upstream.request(self.command, self.path, body, dict(self.headers))
            response = upstream.getresponse()
            data = response.read()
            if put and key == self.server.stop:
                return
            self.send_response(response.status)
            for name, value in response.getheaders():
                if name.lower() not in ("connection", "transfer-encoding", "content-length"):
                    self.send_header(name, value)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        finally:
            upstream.close()

    do_GET = do_PUT = forward


def archive_proxy(record=False):
    Path("tls.cnf").write_text("[req]\ndistinguished_name=dn\n[dn]\n[ext]\n"
                               "subjectAltName=IP:127.0.0.1\nbasicConstraints=CA:FALSE\n")
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                    "-keyout", "key.pem", "-out", "cert.pem", "-subj", "/CN=localhost",
                    "-config", "tls.cnf", "-extensions", "ext"], check=True,
                   stderr=subprocess.DEVNULL)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain("cert.pem", "key.pem")
    proxy = ThreadingHTTPServer(("127.0.0.1", 0), ArchiveProxy)
    proxy.socket = tls.wrap_socket(proxy.socket, server_side=True)
    proxy.upstream = ssl.create_default_context(cafile=os.environ["AWS_CA_BUNDLE"])
    proxy.record = record
    proxy.oversize = None
    proxy.retry = None
    proxy.stop = None
    proxy.lose_reply = False
    threading.Thread(target=proxy.serve_forever, daemon=True).start()
    return proxy, dict(VEDB_TEST_EMULATOR_PORT=str(proxy.server_port),
                       AWS_CA_BUNDLE=str(Path("cert.pem").resolve()))


def s3(method, key="", data=None, endpoint=url):
    cmd = ["curl", "-q", "-fsS", "--noproxy", "*", "--max-time", "10",
           "--cacert", os.environ["AWS_CA_BUNDLE"], "--aws-sigv4", "aws:amz:us-east-1:s3",
           "-u", "test:test", "-X", method, endpoint + key]
    if data is not None:
        cmd.extend(["--data-binary", "@-"])
    return subprocess.check_output(cmd, input=data)


def inspect(*args, error=None, **settings):
    result = subprocess.run([binary, *args], env=env | settings,
                            text=True, capture_output=True)
    if error:
        assert result.returncode and error in result.stderr, result
    else:
        assert result.returncode == 0, result
    return result.stdout


def position(n, writers=0):
    return f"cluster=17 history=9 position={n} open={writers}\n"


def wait_for(n):
    for _ in range(100):
        if f"position={n} open=0 " in inspect("archive-position"):
            return
        time.sleep(0.1)
    raise AssertionError(f"archive stalled before {n}")


def serve(insert, expected, **settings):
    server = subprocess.Popen([binary], env=env | settings, stdout=subprocess.PIPE, text=True)
    try:
        port = server.stdout.readline().strip().split(":")[-1]
        if insert:
            subprocess.run(["psql", "-X", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1",
                            "-p", port, "-U", "postgres", "-d", "postgres"], check=True,
                           input=b"""CREATE TABLE numbers (answer integer);
BEGIN;
INSERT INTO numbers VALUES (42);
COMMIT;
""")
        wait_for(expected)
    finally:
        server.terminate()
        server.wait()


with tempfile.TemporaryDirectory() as work:
    os.chdir(work)
    inspect("archive-replay", error="usage")
    inspect("archive-position", VEDB_ARCHIVE_HISTORY="0", error="expected nonzero")
    inspect("archive-position", VEDB_ARCHIVE_BUCKET="../", error="invalid archive bucket")
    for port in ("0", "65536", "1234/other"):
        inspect("archive-position", VEDB_TEST_EMULATOR_PORT=port,
                error="invalid VEDB_TEST_EMULATOR_PORT")
    # An absent bucket is an operational error, distinct from an empty prefix.
    inspect("archive-position", error="archive HTTP 404")
    s3("PUT")
    assert inspect("archive-position").startswith(
        position(0).strip() + " base=unknown base_age_us=unknown restorable_commit=unknown "
        "utc_from_us=unknown utc_through_us=unknown observed_us=")
    serve(True, 4)
    serve(False, 5)  # Restart retries conditional creation from position one.
    shutil.rmtree("voter")
    select = "SELECT answer FROM numbers"
    assert inspect("archive-replay", "3", select) == position(3, 1)
    assert inspect("archive-replay", "4", select) == position(4) + "42\n"
    inspect("archive-replay", "4", "INSERT INTO numbers VALUES (43)", error="expected SELECT")
    key = "/17/9/2.wal"
    segment = s3("GET", key)
    s3("PUT", "/17/10/1.wal", s3("GET", "/17/9/1.wal"))
    inspect("archive-replay", "1", select, VEDB_ARCHIVE_HISTORY="10",
            error="wrong archive")
    s3("DELETE", key)
    assert inspect("archive-position").startswith(position(1).strip() + " ")
    inspect("archive-replay", "4", select, error="missing segment 2")
    s3("PUT", key, segment[:-1] + bytes([segment[-1] ^ 1]))
    inspect("archive-replay", "4", select, error="checksum mismatch")
    assert not Path("voter").exists()

    # A hostile readback must stop archival without stopping SQL commits.
    s3("PUT", "/17/11/1.wal", bytes(64 * 1024))
    log = Path("oversize.log")
    with log.open("w") as errors, subprocess.Popen(
        [binary], env=env | {"VEDB_ARCHIVE_HISTORY": "11"},
        stdout=subprocess.PIPE, stderr=errors, text=True
    ) as server:
        try:
            port = server.stdout.readline().strip().split(":")[-1]
            for _ in range(150):
                if "oversize archive" in log.read_text():
                    break
                time.sleep(0.1)
            else:
                raise AssertionError(log.read_text())
            subprocess.run(["psql", "-X", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1",
                            "-p", port, "-U", "postgres", "-d", "postgres",
                            "-c", "CREATE TABLE live (v integer)"], check=True, timeout=10)
        finally:
            server.terminate()


with tempfile.TemporaryDirectory() as work:
    os.chdir(work)
    Path("clock").write_text("42")
    env.update(VEDB_ARCHIVE_HISTORY="17", VEDB_ARCHIVE_FRESHNESS_MS="1500",
               VEDB_TEST_CLOCK=str(Path("clock").resolve()))
    serve(True, 5)
    inspect("archive-backup", "5", "8388608")
    assert "utc_from_us=42 utc_through_us=42" in inspect("archive-position", "5")
    assert "position=5 " in inspect("archive-restore", "5", "utc-us:42", "copy", "6201,6202,6203")
    del env["VEDB_TEST_CLOCK"], env["VEDB_ARCHIVE_FRESHNESS_MS"]


def retained_base():
    prefix = "/17/19/"
    clock = Path("clock").resolve()
    clock.write_text("100")
    env.update(VEDB_ARCHIVE_HISTORY="19", VEDB_TEST_CLOCK=str(clock))
    serve(True, 4)
    inspect("archive-backup", "2", "8388608")
    inspect("archive-position", VEDB_ARCHIVE_BASE="0", error="expected nonzero")
    env["VEDB_ARCHIVE_BASE"] = "2"
    for index in (1, 2):
        s3("DELETE", prefix + f"{index}.wal")
    clock.write_text("99")
    assert "base_age_us=unknown restorable_commit=4 utc_from_us=unknown" in inspect(
        "archive-position")
    clock.write_text("120")
    assert "base=2 base_age_us=20 restorable_commit=4 utc_from_us=unknown" in inspect(
        "archive-position")
    third = s3("GET", prefix + "3.wal")
    s3("DELETE", prefix + "3.wal")
    assert "position=2 open=0 base=2 base_age_us=20 restorable_commit=unknown" in inspect(
        "archive-position")
    s3("PUT", prefix + "3.wal", s3("GET", prefix + "4.wal"))
    assert not inspect("archive-position", error="wrong archive")
    s3("PUT", prefix + "3.wal", third)
    image = s3("GET", prefix + "2.base")
    s3("PUT", prefix + "2.base", b"corrupt")
    assert not inspect("archive-position", error="backup checksum mismatch")
    errors = Path("archive.log")
    with errors.open("w") as log, subprocess.Popen(
            [binary], env=env, stdout=subprocess.PIPE, stderr=log, text=True) as server:
        try:
            port = server.stdout.readline().strip().split(":")[-1]
            for _ in range(100):
                if "archive base blocked at 2" in errors.read_text():
                    break
                time.sleep(0.1)
            else:
                raise AssertionError(errors.read_text())

            def insert(value):
                subprocess.run(["psql", "-XqAt", "-h", "127.0.0.1", "-p", port,
                                "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1",
                                "-c", f"INSERT INTO numbers VALUES ({value})"], check=True,
                               timeout=10)

            insert(43)
            assert b"/5.wal" not in s3("GET", "?prefix=17/19/")
            s3("PUT", prefix + "2.base", image)
            wait_for(6)
            assert "restorable_commit=6 utc_from_us=100 utc_through_us=119" in inspect(
                "archive-position")
            assert "position=6 " in inspect("archive-restore", "2", "6", "copy", "6201,6202,6203")
            # A conflicting upload blocks the prefix even after later PUTs succeed.
            s3("PUT", prefix + "7.wal", third)
            insert(44)
            insert(45)
            for _ in range(120):
                if b"/8.wal" in s3("GET", "?prefix=17/19/"):
                    break
                time.sleep(0.1)
            else:
                raise AssertionError(errors.read_text())
            assert "conflicting archive segment 7" in errors.read_text()
            assert not inspect("archive-position", error="wrong archive")
            s3("DELETE", prefix + "7.wal")
            wait_for(8)
            assert "restorable_commit=8 utc_from_us=100 utc_through_us=119" in inspect(
                "archive-position")
        finally:
            server.terminate()
    keys = s3("GET", "?prefix=17/19/")
    assert b"/1.wal" not in keys and b"/2.wal" not in keys
    del env["VEDB_ARCHIVE_BASE"], env["VEDB_TEST_CLOCK"]


with tempfile.TemporaryDirectory() as work:
    os.chdir(work)
    retained_base()


def spanning_backup(outcome, history):
    env.update(VEDB_ARCHIVE_HISTORY=history, VEDB_DATA_DIR="source")
    prefix = f"/17/{history}/"
    select = "SELECT answer FROM numbers"
    replay = ("archive-replay", "3", "3", select)
    backup = ("archive-backup", "2", "3", "8388608")
    with subprocess.Popen([binary], env=env, stdout=subprocess.PIPE, text=True) as server:
        try:
            port = server.stdout.readline().strip().split(":")[-1]
            with subprocess.Popen(["psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
                                   "-h", "127.0.0.1", "-p", port, "-U", "postgres",
                                   "-d", "postgres"], stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, text=True) as client:
                def execute(sql):
                    client.stdin.write(sql + ";\n\\echo done\n")
                    client.stdin.flush()
                    assert client.stdout.readline().strip() == "done"

                execute("CREATE TABLE numbers (answer integer); BEGIN; "
                        "INSERT INTO numbers VALUES (10)")
                for _ in range(100):
                    if "position=3 open=1" in inspect("archive-position"):
                        break
                    time.sleep(0.1)
                inspect("archive-backup", "3", "100", error="staging budget")
                inspect("archive-backup", "2", "8388608")
                for n in (1, 2):
                    s3("DELETE", prefix + f"{n}.wal")
                inspect("archive-backup", "3", "8388608", error="missing segment 1")
                inspect("archive-backup", "2", "1", "8388608", error="precedes base")
                inspect(*backup[:-1], "140000", error="staging budget")  # source image
                wal = s3("GET", prefix + "3.wal")
                s3("DELETE", prefix + "3.wal")
                inspect(*backup, error="missing segment 3")
                s3("PUT", prefix + "3.wal", wal)
                key = prefix + "2.base"
                original = s3("GET", key)
                s3("PUT", key, b"bad")
                inspect(*backup, error="backup checksum mismatch")
                s3("PUT", key, original)
                inspect(*replay, error="missing 3.manifest")
                proxy, settings = archive_proxy()
                proxy.retry = "GET"
                inspect(*replay, **settings, error="missing 3.manifest")
                assert proxy.retry is None
                for method in ("GET", "PUT"):
                    proxy.oversize = method
                    inspect(*backup, **settings, error="transport failed")
                proxy.oversize = None
                for suffix in ("base", "manifest"):
                    proxy.stop = f"3.{suffix}"
                    inspect(*backup, **settings, error="transport failed")
                    inspect(*replay, error="missing 3.manifest")
                key = prefix + "3.base"
                image = s3("GET", key)
                s3("PUT", key, b"conflict")
                inspect(*backup, error="backup readback mismatch")
                assert s3("GET", key) == b"conflict"
                inspect(*replay, error="missing 3.manifest")
                s3("PUT", key, image)
                proxy.lose_reply = True
                fault = env | settings
                with subprocess.Popen([binary, *backup], env=fault,
                                      stderr=subprocess.PIPE) as builder:
                    execute("INSERT INTO numbers VALUES (20)")
                    _, errors = builder.communicate(timeout=30)
                    assert builder.returncode and b"transport failed" in errors
                proxy.shutdown()
                proxy.server_close()
                assert inspect(*replay).endswith("position=3 open=1\n")
                manifest = s3("GET", prefix + "3.manifest")
                peak = int(inspect(*backup).split("peak_staging_bytes=")[1])
                assert len(image) < peak <= int(backup[-1])
                # This single-segment replay peaks at the WAL read. Leave
                # room for checkpoint growth but one byte too little for WAL.
                inspect(*backup[:-1], str(peak - 1), error="segment exceeds staging budget")
                inspect(*backup[:-1], str(peak))
                assert s3("GET", prefix + "3.manifest") == manifest
                execute(outcome)
                client.stdin.close()
                for _ in range(100):
                    keys = s3("GET", f"?prefix=17/{history}/")
                    if b"/4.wal" in keys and b"/5.wal" in keys:
                        break
                    time.sleep(0.1)
                else:
                    raise AssertionError("missing WAL suffix")
        finally:
            server.terminate()
    shutil.rmtree("source")
    for key in ("2.manifest", "2.base", "3.wal"):
        s3("DELETE", prefix + key)
    assert inspect(*replay).endswith("position=3 open=1\n")
    assert inspect("archive-replay", "3", "4", select).endswith("position=4 open=1\n")
    rows = "10\n20\n" if outcome == "COMMIT" else ""
    assert inspect("archive-replay", "3", "5", select) == (
        f"cluster=17 history={history} position=5 open=0\n" + rows)
    inspect("archive-replay", "3", "2", select, error="precedes base")
    for suffix, error in [("manifest", "invalid backup manifest"),
                          ("base", "backup checksum mismatch")]:
        key = prefix + "3." + suffix
        data = s3("GET", key)
        s3("PUT", key, data[:-1] + bytes([data[-1] ^ 1]))
        inspect(*replay, error=error)
        s3("PUT", key, data)


with tempfile.TemporaryDirectory() as work:
    os.chdir(work)
    spanning_backup("COMMIT", "12")
    spanning_backup("ROLLBACK", "13")


def disaster_recovery():
    from contextlib import contextmanager, ExitStack
    import select
    import socket
    import xml.etree.ElementTree as ET

    env.update(VEDB_ARCHIVE_HISTORY="14")
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.create_server(("127.0.0.1", 0)))
                   for _ in range(7)]
        ports = [str(sock.getsockname()[1]) for sock in sockets]
    peers = ",".join(ports[:3])
    psql = ["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1",
            "-U", "postgres", "-d", "postgres", "-p"]

    servers = {}

    def primary():
        for _ in range(100):
            for port in ports[3:6]:
                result = subprocess.run(psql + [port, "-c", "select 1"],
                                        capture_output=True, timeout=5)
                if result.stdout == b"1\n":
                    return psql + [port]
            time.sleep(0.1)
        raise AssertionError("no primary")

    @contextmanager
    def quorum(root, cluster, history, bootstrap=False, errors=None, members=(1, 2, 3)):
        with ExitStack() as stack:
            for i in members:
                settings = dict(env, VEDB_CLUSTER_ID=cluster, VEDB_NODE_ID=str(i),
                                VEDB_ARCHIVE_HISTORY=history, VEDB_PORT=ports[i + 2],
                                VEDB_PEERS=peers, VEDB_DATA_DIR=f"{root}/{i}",
                                VEDB_BOOTSTRAP=str(int(bootstrap)), VEDB_TRANSFER="1")
                if i == 3:
                    settings["VEDB_REPLICA_PORT"] = ports[6]
                server = stack.enter_context(subprocess.Popen([binary], env=settings, stderr=errors))
                stack.callback(server.terminate)
                servers[ports[i + 2]] = server
            yield primary()

    def sql(*queries):
        return subprocess.check_output(client + [a for q in queries for a in ("-c", q)],
                                       text=True, timeout=10)

    show = "SHOW vedb_last_commit"

    def identified(line, cluster, history):
        fields = dict(pair.split("=") for pair in line.split())
        assert fields["cluster"] == cluster and fields["history"] == history, fields
        return int(fields["position"])

    def cut(*queries):
        return archived(identified(sql(*queries, show), "17", env["VEDB_ARCHIVE_HISTORY"]))

    def archived(index):
        for _ in range(100):
            if int(inspect("archive-position").split()[2].split("=")[1]) >= index:
                return str(index)
            time.sleep(0.1)
        raise AssertionError("archive stalled")

    def source():
        listing = ET.fromstring(s3("GET", "?prefix=17/14/"))
        return {key.text: s3("GET", "/" + key.text) for key in listing.iterfind(".//{*}Key")}

    def wait_for_rotation(indices, before):
        for _ in range(100):
            if all(not p.exists() for p in before) and all(
                    (root / str(i) / "checkpoint.v1").exists() for i in indices):
                return
            time.sleep(0.1)
        raise AssertionError("retained WAL did not rotate")

    # Keep one writer open across multiple verified WAL rotations.
    # Disjoint updates share a home page. Each group relocates four rows
    # while the last row commits independently of the open writer.
    root = Path("batches")
    root.mkdir()
    env.update(VEDB_ARCHIVE_HISTORY="55")
    groups = 6
    wide = "x" * 3000
    with quorum(root, "17", "55", True) as client:
        base = cut("CREATE TABLE t(id int,k int,v text)",
                   *(f"INSERT INTO t VALUES ({i},{i // 4},'old')" for i in range(groups * 4 + 1)))
        inspect("archive-backup", base, "8388608")
    limits = dict(VEDB_ARCHIVE_BASE=base, VEDB_HEAP_BYTES="8KiB", VEDB_DIRTY_BYTES="4KiB",
                  VEDB_RECYCLE_BYTES="12KiB", VEDB_WAL_BYTES="80KiB")
    env.update(limits)
    with quorum(root, "17", "55") as client, ExitStack() as stack:
        writer = stack.enter_context(subprocess.Popen(client, stdin=subprocess.PIPE,
                                                     stdout=subprocess.PIPE, text=True))
        stack.callback(writer.terminate)

        def step(statement):
            writer.stdin.write(statement + ";\n\\echo done\n")
            writer.stdin.flush()
            assert select.select([writer.stdout], [], [], 20)[0], statement
            assert writer.stdout.readline() == "done\n"

        step("BEGIN")
        rss = []
        for group in range(groups):
            previous = [list((root / str(i)).glob("*.wal")) for i in (1, 2, 3)]
            assert all(previous)
            step(f"UPDATE t SET v='{wide}' WHERE k={group}")
            before = str(identified(sql(f"UPDATE t SET v='{group}' WHERE k={groups}", show),
                                    "17", "55"))
            wait_for_rotation((1, 2, 3), [p for paths in previous for p in paths])
            rss.append([int(subprocess.check_output(
                ["ps", "-o", "rss=", "-p", str(servers[port].pid)], timeout=5))
                for port in ports[3:6]])
        print(f"shared page voter RSS KiB after each rotation: {rss}", flush=True)
        result, _ = writer.communicate(f"COMMIT; {show};\n", timeout=20)
        assert writer.returncode == 0
        after = archived(identified(result, "17", "55"))
    for name in limits:
        del env[name]
    for target, value in [(before, "old"), (after, wide)]:
        copy = "batches-" + target
        result = inspect("archive-restore", base, target, copy, peers)
        ids = dict(field.split("=") for field in result.split())
        assert ids["position"] == target and ids["open"] == "0"
        with quorum(copy, ids["cluster"], ids["history"]) as client:
            expected = [f"{i}|{value}" for i in range(groups * 4)]
            expected.append(f"{groups * 4}|{groups - 1}")
            assert sql("SELECT id,v FROM t ORDER BY id").splitlines() == expected

    # Recover the key change from the log, independently of restoring
    # a base that already contains the new version. Include a rolled-back
    # relocation to the same duplicate key before committing the change.
    env.update(VEDB_ARCHIVE_HISTORY="22")
    Path("secondary").mkdir()

    def check_keys(moved):
        for predicate, expected in [
            (">=46", "92\n93\n95\n" if moved else "92\n93\n94\n95\n"),
            ("=9", "18\n19\n94\n" if moved else "18\n19\n"),
        ]:
            query = "SELECT id FROM t WHERE {}" + predicate + " ORDER BY id"
            assert sql(query.format("k")) == sql(query.format("k+0")) == expected

    env["VEDB_ACTIVATE_INDEX_READER"] = str(binary)
    with quorum("secondary", "17", "22", True) as client:
        del env["VEDB_ACTIVATE_INDEX_READER"]
        base = cut("CREATE TABLE t(k int,id int,v text)",
                   *(f"INSERT INTO t VALUES ({i // 2},{i},'a')" for i in range(96)))
        inspect("archive-backup", base, "8388608")
        assert s3("GET", f"/17/22/{base}.base").startswith(b"VSI1")
        change = f"UPDATE t SET k=9,v='{'x' * 3000}' WHERE id=94"
        sql("BEGIN", change, "ROLLBACK")
        before = cut("UPDATE t SET v='b' WHERE id=0")
        check_keys(False)
        after = cut("BEGIN", change, "COMMIT")
        leader = servers[client[-1]]
        leader.terminate()
        leader.wait()
        client = primary()
        check_keys(True)
    for target in [before, after]:
        root = "secondary-" + target
        result = inspect("archive-restore", base, target, root, peers)
        ids = dict(field.split("=") for field in result.split())
        assert ids["position"] == target and ids["open"] == "0"
        with quorum(root, ids["cluster"], ids["history"]) as client:
            check_keys(target == after)

    # Both tombstones follow the base. The first is rolled back, and the
    # second deletes a relocated row on the same home page.
    env.update(VEDB_ARCHIVE_HISTORY="21")
    Path("deletes").mkdir()
    indexed = "SELECT answer FROM numbers WHERE answer>=1 ORDER BY answer"
    heap = "SELECT answer FROM numbers WHERE answer+0>=1 ORDER BY answer"
    with quorum("deletes", "17", "21", True) as client:
        base = cut("CREATE TABLE numbers (answer integer)",
                   "INSERT INTO numbers VALUES (1)", "INSERT INTO numbers VALUES (2)")
        inspect("archive-backup", base, "8388608")
        assert sql("BEGIN", "DELETE FROM numbers WHERE answer=1", indexed, "ROLLBACK") == "2\n"
        before = cut("UPDATE numbers SET answer=3 WHERE answer=2")
        assert sql(indexed) == sql(heap) == "1\n3\n"
        # A committed deletion survives while its nested suffix disappears
        # on promotion and at both recovery targets.
        after = cut("BEGIN", "DELETE FROM numbers WHERE answer=3", "SAVEPOINT s",
                    "UPDATE numbers SET answer=4 WHERE answer=1", "SAVEPOINT s",
                    "INSERT INTO numbers VALUES (5)", "RELEASE s", "ROLLBACK TO s",
                    "COMMIT")
        leader = servers[client[-1]]
        leader.terminate()
        leader.wait()
        client = primary()
        assert sql(indexed) == sql(heap) == "1\n"
    for target, expected in [(before, "1\n3\n"), (after, "1\n")]:
        root = "delete-" + target
        result = inspect("archive-restore", base, target, root, peers)
        ids = dict(field.split("=") for field in result.split())
        assert ids["position"] == target and ids["open"] == "0"
        with quorum(root, ids["cluster"], ids["history"]) as client:
            assert sql(indexed) == sql(heap) == expected

    clock = Path("clock").resolve()
    t = 1700000000000000
    env.update(VEDB_ARCHIVE_HISTORY="15", VEDB_TEST_CLOCK=str(clock))
    clock.write_text(str(t - 10))
    Path("timed").mkdir()
    with quorum("timed", "17", "15", True) as client:
        base = cut("CREATE TABLE numbers (answer integer)")
        inspect("archive-backup", base, "8388608")
        clock.write_text(str(t))
        first = cut("INSERT INTO numbers VALUES (1)")
        leader = servers[client[-1]]
        leader.terminate()
        leader.wait()
        clock.write_text(str(t - 100))
        client = primary()
        assert sql(show) == "none\n"
        cut("BEGIN", "INSERT INTO numbers VALUES (2)", "COMMIT")
        target = f"utc-us:{t}"
        inspect("archive-restore", base, target, "unverified", peers,
                error=f"covered through utc-us:{t - 1}")
        assert not Path("unverified").exists()
        clock.write_text(str(t + 1))
        cut("INSERT INTO numbers VALUES (3)")
    del env["VEDB_TEST_CLOCK"]
    for root, cut_at, expected in [("ties", target, "1\n2\n"), ("first", first, "1\n")]:
        result = inspect("archive-restore", base, cut_at, root, peers)
        ids = dict(field.split("=") for field in result.split())
        with quorum(root, ids["cluster"], ids["history"]) as client:
            assert sql("SELECT answer FROM numbers") == expected

    proxy, settings = archive_proxy()
    import telemetry
    env.update(settings)
    telemetry.drill(quorum, env, ports[3:])
    budget = 6
    env.update(VEDB_ARCHIVE_HISTORY="16", VEDB_TEST_CLOCK=str(clock),
               VEDB_ARCHIVE_FRESHNESS_MS=str(budget * 1000), **settings)
    clock.write_text(str(t))
    Path("idle").mkdir()
    with quorum("idle", "17", "16", True) as client:
        base = cut("CREATE TABLE numbers (answer integer)")
        inspect("archive-backup", base, "8388608")
        clock.with_suffix(".new").write_text(str(t + 10))
        clock.with_suffix(".new").replace(clock)
        last = int(cut("INSERT INTO numbers VALUES (1)"))
        start = time.monotonic()
        wait_for(last + 1)  # SHOW barrier
        target = f"utc-us:{t + 10}"
        def wal_size():
            return sum(p.stat().st_size for p in Path("idle").glob("*/*.wal"))

        before = wal_size()
        Path("stall").write_text(str(last + 2))
        try:
            while not Path("attempts").exists() or len(Path("attempts").read_text().splitlines()) < 3:
                assert time.monotonic() - start < budget
                time.sleep(0.05)
            inspect("archive-restore", base, target, "blocked", peers,
                    error=f"covered through utc-us:{t + 9}")
            assert not Path("blocked").exists()
            # A stalled fence cannot extend the reported interval.
            assert f"utc_through_us={t + 9}" in inspect("archive-position", base)
        finally:
            Path("stall").unlink()
        wait_for(last + 2)
        lag = time.monotonic() - start
        growth = wal_size() - before
        puts = len(Path("attempts").read_text().splitlines())
        print(f"idle WAL={growth} bytes PUTs={puts} lag={lag:.3f}s budget={budget}s")
        assert 0 < growth <= 3 * 8192 and puts == 3 and lag <= budget
        result = inspect("archive-restore", base, target, "idle-copy", peers)
        ids = dict(field.split("=") for field in result.split())
        assert int(ids["position"]) == last + 2
    env.pop("VEDB_ARCHIVE_FRESHNESS_MS")
    env.pop("VEDB_TEST_CLOCK")
    # Bootstrap a disconnected voter across a locally retired prefix.
    env.update(VEDB_ARCHIVE_HISTORY="54")
    root = Path("recycle")
    root.mkdir()
    with quorum(root, "17", "54", True) as client:
        base = cut("CREATE TABLE numbers (answer integer)")
        inspect("archive-backup", base, "8388608")
        wait_for(int(base) + 1)
    env.update(VEDB_CHECKPOINT_ENTRIES="1", VEDB_RECYCLE_BYTES="12KiB", VEDB_ARCHIVE_BASE=base)
    Path("stall").write_text(str(int(base) + 2))
    peers_up = (1, 2)
    with quorum(root, "17", "54", members=peers_up) as client:
        commit = identified(sql("BEGIN", "INSERT INTO numbers VALUES (54)", "COMMIT", show), "17", "54")
        assert int(inspect("archive-position").split()[2].split("=")[1]) == int(base) + 1
        for i in peers_up:
            assert (root / str(i) / "0000000000000000.wal").exists()
            assert (root / str(i) / "checkpoint.v1").read_bytes()[:4] == b"VLC1"
    env.update(VEDB_RECYCLE_BYTES="1")
    with quorum(root, "17", "54", members=peers_up) as client:
        assert sql("SELECT answer FROM numbers") == "54\n"
        Path("stall").unlink()
        archived(commit)
        for value in (55, 56, 57):
            old = [set((root / str(i)).glob("*.wal")) for i in peers_up]
            cut(f"INSERT INTO numbers VALUES ({value})")
            for _ in range(150):
                if not any(p.exists() for files in old for p in files):
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("verified prefix remained resident")
        leader = ports.index(client[-1]) - 2
        inspect("snapshot-handoff", f"{root}/{leader}", "recycle-handoff")
        inspect("install-snapshot", base, "recycle-handoff", VEDB_CLUSTER_ID="17",
                VEDB_NODE_ID="3", VEDB_PEERS=peers, VEDB_DATA_DIR=f"{root}/3")
        inspect("archive-restore", base, str(commit), "recycle-copy", peers)
        assert inspect("archive-replay", base, str(commit), "SELECT answer FROM numbers").endswith("open=0\n54\n")
    with quorum(root, "17", "54", members=(1, 3)) as client:
        assert sql("SELECT answer FROM numbers") == "54\n55\n56\n57\n"
    for name in ("VEDB_CHECKPOINT_ENTRIES", "VEDB_RECYCLE_BYTES", "VEDB_ARCHIVE_BASE"):
        del env[name]
    # Without an archive, the third voter's match pins the prefix.
    archive_bucket = env.pop("VEDB_ARCHIVE_BUCKET")
    env["VEDB_RECYCLE_BYTES"] = "1"
    root = Path("local")
    root.mkdir()

    with quorum(root, "17", "54", True) as client:
        sql("CREATE TABLE numbers (answer integer)")
        wait_for_rotation((1, 2, 3), [root / str(i) / "0000000000000000.wal" for i in (1, 2, 3)])
    with quorum(root, "17", "54", members=peers_up) as client:
        sql("INSERT INTO numbers VALUES (1)")
        pinned = [p for i in peers_up for p in (root / str(i)).glob("*.wal")]
        sql("INSERT INTO numbers VALUES (2)")
        assert pinned and all(p.exists() for p in pinned)
    with quorum(root, "17", "54") as client:
        wait_for_rotation(peers_up, pinned)
        for value in (3, 4, 5):
            old = list(root.glob("*/*.wal"))
            sql(f"INSERT INTO numbers VALUES ({value})")
            wait_for_rotation((1, 2, 3), old)
    with quorum(root, "17", "54", members=(1, 3)) as client:
        assert sql("SELECT answer FROM numbers") == "1\n2\n3\n4\n5\n"
    del env["VEDB_RECYCLE_BYTES"]
    env["VEDB_ARCHIVE_BUCKET"] = archive_bucket
    proxy.shutdown()
    proxy.server_close()
    for name in settings:
        env[name] = os.environ[name]
    with quorum("idle-copy", ids["cluster"], ids["history"]) as client:
        assert sql("SELECT answer FROM numbers") == "1\n"

    # Exercise the PITR finalizer on both sides of a commit spanning B,
    # while the original cluster continues taking short writes.
    env.update(VEDB_ARCHIVE_HISTORY="18")
    Path("busy").mkdir()
    copies = []
    with quorum("busy", "17", "18", True) as client:
        base = cut("CREATE TABLE numbers (answer integer)")
        inspect("archive-backup", base, "8388608")
        with subprocess.Popen(client, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              text=True) as writer:
            writer.stdin.write("BEGIN; INSERT INTO numbers VALUES (10);\n\\echo ready\n")
            writer.stdin.flush()
            assert writer.stdout.readline() == "ready\n"
            # A backup may freeze on a barrier with an open writer.
            frozen = archived(int(sql("SHOW vedb_applied_index")))
            before = cut("INSERT INTO numbers VALUES (1)")
            result, _ = writer.communicate(
                f"INSERT INTO numbers VALUES (20); COMMIT; {show};\n", timeout=10)
            assert writer.returncode == 0
            after = archived(identified(result, "17", "18"))
        for n in range(1, int(base) + 1):
            s3("DELETE", f"/17/18/{n}.wal")

        def under_load(*args):
            start = time.monotonic()
            with subprocess.Popen([binary, *args], env=env, stdout=subprocess.PIPE,
                                  text=True) as job:
                writes = 0
                while job.poll() is None:
                    sql("INSERT INTO numbers VALUES (77)")
                    writes += 1
                    assert time.monotonic() - start < 30
                assert job.returncode == 0 and writes
                result = job.stdout.read().strip()
                print(f"{args[0]} writes={writes} seconds={time.monotonic()-start:.3f} {result}")
                return dict(field.split("=") for field in result.split())

        stats = under_load("archive-backup", base, frozen, "8388608")
        assert int(stats["peak_staging_bytes"]) <= 8388608
        for key in (f"{base}.manifest", f"{base}.base"):
            s3("DELETE", "/17/18/" + key)
        for n in range(int(base) + 1, int(frozen) + 1):
            s3("DELETE", f"/17/18/{n}.wal")
        for target, expected in [(before, "1\n"), (after, "10\n1\n20\n")]:
            root = f"busy-{target}"
            ids = under_load("archive-restore", frozen, target, root, peers)
            copies.append((root, ids, expected))
    for root, ids, expected in copies:
        with quorum(root, ids["cluster"], ids["history"]) as client:
            assert sql("SELECT answer FROM numbers") == expected

    env.update(VEDB_ARCHIVE_HISTORY="14")
    Path("original").mkdir()
    with ExitStack() as stack:
        with quorum("original", "17", "14", True) as client:
            base = cut("CREATE TABLE numbers (answer integer)")
            inspect("archive-backup", base, "8388608")
            writer = stack.enter_context(subprocess.Popen(client, stdin=subprocess.PIPE,
                                                          stdout=subprocess.PIPE, text=True))
            writer.stdin.write("BEGIN; INSERT INTO numbers VALUES (99);\n\\echo ready\n")
            writer.stdin.flush()
            assert writer.stdout.readline() == "ready\n"
            assert sql(show) == "none\n"
            assert sql("BEGIN", "INSERT INTO numbers VALUES (88)", show,
                       "ROLLBACK", show) == "none\nnone\n"
            # Delay the first lookup until a different session commits a batch.
            first = stack.enter_context(subprocess.Popen(client, stdin=subprocess.PIPE,
                                                         stdout=subprocess.PIPE, text=True))
            first.stdin.write("INSERT INTO numbers VALUES (1); SELECT 1;\n")
            first.stdin.flush()
            assert first.stdout.readline() == "1\n"
            bad = cut("BEGIN", "INSERT INTO numbers VALUES (2)",
                      "INSERT INTO numbers VALUES (3)", "COMMIT")
            first.stdin.write(f"{show};\n")
            first.stdin.flush()
            good = str(identified(first.stdout.readline(), "17", "14"))
            assert int(good) < int(bad)
            print(f"base={base} good={good} batch={bad}", flush=True)
    shutil.rmtree("original")
    objects = source()
    restore = ("archive-restore", base)
    Path("reject").mkdir()
    inspect(*restore, good, "reject", peers, VEDB_RESTORE_BYTES="1", error="staging budget")
    inspect(*restore, bad, "reject", peers, VEDB_RESTORE_BYTES=str(len(objects[f"17/14/{base}.base"])),
            error="checkpoint exceeds staging budget")
    inspect(*restore, base, "reject", peers, error="must follow base")
    inspect(*restore, str(int(bad) + 100), "reject", peers, error="missing segment")
    inspect(*restore, str(int(bad) - 1), "reject", peers, error="not a SQL commit")
    key = f"17/14/{good}.wal"
    damaged = bucket + "-gap"
    endpoint = url + "-gap"
    s3("PUT", endpoint=endpoint)
    for name, data in objects.items():
        if name != key:
            s3("PUT", "/" + name, data, endpoint=endpoint)
    inspect(*restore, bad, "reject", peers, VEDB_ARCHIVE_BUCKET=damaged,
            error=f"missing segment {good}")
    assert not list(Path("reject").iterdir())
    # Reclaiming aborted slots can place later inserts ahead of earlier rows.
    answers = "SELECT answer FROM numbers ORDER BY answer"
    clusters, histories = {"17"}, {"14"}
    for target, rows in [(good, "1\n"), (bad, "1\n2\n3\n")]:
        assert inspect("archive-replay", base, target, answers) == (
            f"cluster=17 history=14 position={target} open=1\n" + rows)
        root = "restore-" + target
        Path(root).mkdir()
        info = dict(field.split("=") for field in inspect(*restore, target, root, peers).split())
        cluster, history = info["cluster"], info["history"]
        assert info["open"] == "0" and info["position"] == target
        assert cluster not in clusters and history not in histories
        clusters.add(cluster)
        histories.add(history)
        inspect(*restore, target, root, peers, error="must be empty")
        settings = dict(VEDB_CLUSTER_ID=cluster, VEDB_NODE_ID="1",
                        VEDB_PEERS=peers, VEDB_DATA_DIR=f"{root}/1")
        inspect(**settings, VEDB_ARCHIVE_HISTORY=history, VEDB_RESTORE_BYTES="1",
                error="seed exceeds restore staging budget")
        inspect(**settings, error="restored archive history mismatch")
        seed = Path(root) / "1" / "seed"
        image = seed.read_bytes()
        seed.write_bytes(image[:-1])
        inspect(**settings, VEDB_ARCHIVE_HISTORY=history, error="invalid restore seed")
        seed.write_bytes(image)
        with quorum(root, cluster, history) as client:
            assert sql(answers) == rows
            new = identified(sql("INSERT INTO numbers VALUES (4)", show), cluster, history)
            prefix = f"{cluster}/{history}/"
            for _ in range(100):
                if f"{prefix}{new}.wal".encode() in s3("GET", "?prefix=" + prefix):
                    break
                time.sleep(0.1)
            assert inspect("archive-replay", target, str(new), answers,
                           VEDB_ARCHIVE_CLUSTER=cluster, VEDB_ARCHIVE_HISTORY=history) == (
                f"cluster={cluster} history={history} position={new} open=0\n" + rows + "4\n")
        seeded = dict(VEDB_ARCHIVE_CLUSTER=cluster, VEDB_ARCHIVE_HISTORY=history)
        inspect("archive-backup", target, str(new), "8388608", **seeded)
        assert inspect("archive-replay", str(new), str(new), answers,
                       **seeded).endswith("open=0\n" + rows + "4\n")
        with quorum(root, cluster, history) as client:
            assert sql(answers) == rows + "4\n"
        # Install on an empty replacement, then on the same disconnected
        # member. Keep the two survivors serving through an archive outage.
        receiver = Path(root) / "3"
        shutil.rmtree(receiver)
        settings = dict(VEDB_CLUSTER_ID=cluster, VEDB_NODE_ID="3", VEDB_PEERS=peers,
                        VEDB_ARCHIVE_HISTORY=history, VEDB_DATA_DIR=str(receiver))
        expected = rows + "4\n"
        member = None
        for value in (5, 6):
            with quorum(root, cluster, history, members=(1, 2)) as client:
                leader = ports.index(client[-1]) - 2
                handoff = f"handoff-{cluster}-{value}"
                inspect("snapshot-handoff", f"{root}/{leader}", handoff)
                install = ("install-snapshot", target, handoff)
                inspect(*install, **(settings | dict(VEDB_CLUSTER_ID="17")),
                        error="invalid snapshot")
                inspect(*install, **(settings | dict(VEDB_ARCHIVE_HISTORY="14")),
                        error="foreign snapshot history")
                inspect(*install, **settings, VEDB_ARCHIVE_BUCKET=damaged,
                        error="missing")
                # This write is strictly after the handoff. Its presence on the
                # receiver proves normal replication resumed past the snapshot.
                current = identified(sql(f"INSERT INTO numbers VALUES ({value})", show),
                                     cluster, history)
                expected += f"{value}\n"
                assert sql(answers) == expected
                for _ in range(100):
                    if f"{prefix}{current}.wal".encode() in s3("GET", "?prefix=" + prefix):
                        break
                    time.sleep(0.1)
                result = inspect(*install, **settings)
                installed = int(result.split()[0].split("=")[1])
                assert installed > 3 and installed % 3 == 0
                assert member is None or member == installed
                member = installed
                inspect(*install, **settings, error="stale snapshot")
            with quorum(root, cluster, history) as client:
                for _ in range(100):
                    # Only a promoted voter can serve replica or primary SQL.
                    port = ports[5] if client[-1] == ports[5] else ports[6]
                    result = subprocess.run(psql + [port, "-c", answers],
                                            capture_output=True, timeout=5, text=True)
                    if result.stdout == expected:
                        break
                    time.sleep(0.1)
                else:
                    raise AssertionError("snapshot receiver failed to catch up")
            with quorum(root, cluster, history, members=(1, 3)) as client:
                assert sql(answers) == expected
        assert source() == objects


with tempfile.TemporaryDirectory() as work:
    os.chdir(work)
    disaster_recovery()


def check_policies():
    # The emulator runs with auth off. Evaluate only the closed subset of
    # identity policies in the fixture, rejecting unsupported constructs.
    import fnmatch
    import json
    policies = json.loads((Path(__file__).parent / "fixtures/archive-policies.json").read_text())

    def allows(role, action, key, conditional=True):
        resource = f"arn:aws:s3:::vedb-example/{key}"
        for rule in policies[role]["Statement"]:
            assert rule["Effect"] == "Allow"
            assert set(rule) <= {"Action", "Effect", "Resource", "Condition"}
            if "Condition" in rule:
                assert rule["Condition"] == {"StringEquals": {"s3:if-none-match": "*"}}
                if not conditional:
                    continue
            resources = rule["Resource"]
            if isinstance(resources, str):
                resources = [resources]
            if fnmatch.fnmatchcase("s3:" + action, rule["Action"]) and any(
                    fnmatch.fnmatchcase(resource, pattern) for pattern in resources):
                return True
        return False

    for suffix in ("base", "manifest"):
        key = f"17/9/2.{suffix}"
        assert allows("upload", "GetObject", key)
        assert not allows("upload", "PutObject", key)
        assert not allows("upload", "DeleteObject", key)
    for suffix in ("wal", "base", "manifest"):
        key = f"17/9/5.{suffix}"
        for role in ("upload", "backup", "restore"):
            assert allows(role, "GetObject", key) == (role != "upload" or suffix == "wal")
            assert allows(role, "PutObject", key) == (
                role == ("upload" if suffix == "wal" else "backup"))
            assert not allows(role, "PutObject", key, conditional=False)
            assert not allows(role, "DeleteObject", key)
            assert not allows(role, "DeleteObjectVersion", key)
            assert not allows(role, "GetObject", f"17/10/5.{suffix}")
            assert not allows(role, "PutObject", f"17/10/5.{suffix}")


def sdk_credentials():
    import select
    import socket

    secret = uuid.uuid4().hex
    env.update(VEDB_ARCHIVE_HISTORY="20", VEDB_DATA_DIR="sdk-credentials")
    del env["VEDB_TEST_EMULATOR_PORT"]
    for value in ("http://127.0.0.1", "https://host:0", f"https://{secret}@host", "https://a/b"):
        inspect("archive-position", VEDB_ARCHIVE_ENDPOINT=value, error="invalid HTTPS")
    env.update(VEDB_ARCHIVE_ENDPOINT=endpoint)
    inspect("archive-position", VEDB_ARCHIVE_REGION="!", error="invalid VEDB_ARCHIVE_REGION")
    # Isolate the default chain from the developer's credentials and IMDS.
    for name in list(env):
        if name.startswith("AWS_") and name != "AWS_CA_BUNDLE":
            del env[name]
    profiles = Path("credentials").resolve()
    env.update(AWS_SHARED_CREDENTIALS_FILE=str(profiles), AWS_CONFIG_FILE=os.devnull,
               AWS_EC2_METADATA_DISABLED="true", AWS_PROFILE="reader", AWS_REGION="us-east-1")
    inspect("archive-position", error="transport failed")
    profiles.write_text(f"[reader]\naws_access_key_id=Reader\naws_secret_access_key={secret}\n")
    profiles.chmod(0o600)

    def identity(login):
        return dict(AWS_ACCESS_KEY_ID=login, AWS_SECRET_ACCESS_KEY=secret,
                    AWS_SESSION_TOKEN="archive-test-session")

    inspect("archive-position", AWS_CA_BUNDLE="missing-ca", error="transport failed")
    del env["VEDB_ARCHIVE_ENDPOINT"]
    with socket.create_server(("127.0.0.1", 0)) as listener:
        insecure = f"http://127.0.0.1:{listener.getsockname()[1]}"
        for name in ("AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3"):
            inspect("archive-position", error="transport failed", **{name: insecure})
            assert not select.select([listener], [], [], 0)[0]
    proxy, settings = archive_proxy(record=True)
    env.update(AWS_ENDPOINT_URL_S3=f"https://127.0.0.1:{proxy.server_port}",
               AWS_CA_BUNDLE=settings["AWS_CA_BUNDLE"])
    ca = Path(settings["AWS_CA_BUNDLE"])
    valid_ca = ca.read_bytes()
    ca.write_text("-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n")
    log = Path("errors")
    with log.open("w") as errors, subprocess.Popen(
            [binary], env=env | identity("First"), stdout=subprocess.PIPE, stderr=errors, text=True) as server:
        try:
            port = server.stdout.readline().strip().split(":")[-1]
            args = ["psql", "-XqAt", "-h", "127.0.0.1", "-p", port, "-U", "postgres",
                    "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c"]
            subprocess.run(args + ["CREATE TABLE numbers (answer integer)"], check=True, timeout=10)
            for _ in range(100):
                if "archive transport failed" in log.read_text():
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("uploader failed to report invalid CA")
            ca.write_bytes(valid_ca)
            wait_for(2)
            subprocess.run(args + ["INSERT INTO numbers VALUES (37)"], check=True, timeout=10)
            wait_for(3)
            proxy.retry = "PUT"
            inspect("archive-backup", "2", "8388608", **identity("Builder"))
            inspect("archive-backup", "2", "8388608", **identity("Builder"))
            inspect("archive-restore", "2", "3", "copy", "6201,6202,6203")
        finally:
            server.terminate()
    # Restart without the early prefix. The worker must read both retained
    # objects with its upload key and archive-position must use recovery.
    env["VEDB_ARCHIVE_BASE"] = "2"
    for index in (1, 2):
        s3("DELETE", f"/17/20/{index}.wal")
    Path("base-reads").write_text("")
    serve(False, 4, **identity("Second"))
    proxy.shutdown()
    proxy.server_close()
    assert proxy.retry is None
    assert set(Path("base-reads").read_text().splitlines()) == {
        "Second 2.base", "Second 2.manifest", "Reader 2.base", "Reader 2.manifest"}
    assert set(Path("signed").read_text().splitlines()) == {
        "First PUT", "First GET", "Second PUT", "Second GET",
        "Builder GET", "Builder PUT", "Reader GET"}
    assert secret not in log.read_text()


check_policies()
with tempfile.TemporaryDirectory() as work:
    os.chdir(work)
    sdk_credentials()
