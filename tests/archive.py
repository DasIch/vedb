"""Run against AWS Emulator on loopback with --auth off."""
import os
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


def s3(method, key="", data=None, endpoint=url):
    cmd = ["curl", "-q", "-fsS", "--noproxy", "*", "--max-time", "10",
           "--cacert", env["AWS_CA_BUNDLE"], "--aws-sigv4", "aws:amz:us-east-1:s3",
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


def serve(insert, expected):
    server = subprocess.Popen([binary], env=env, stdout=subprocess.PIPE, text=True)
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
                inspect(*backup[:-1], "500000", error="segment exceeds staging budget")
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
                # Interrupt curl at each PUT boundary. Forward every other
                # request unchanged to AWS Emulator.
                wrapper = Path("curl")
                wrapper.write_text(f"""#!/bin/sh
case "$*" in
    *"$STOP"*PUT*)
        if [ "$LOSE_REPLY" = 1 ]; then
            {shutil.which("curl")} "$@" >/dev/null
        else
            cat >/dev/null
        fi
        exit 1 ;;

esac
exec {shutil.which("curl")} "$@"
""")
                wrapper.chmod(0o755)
                for suffix in ("base", "manifest"):
                    inspect(*backup, PATH=str(Path.cwd()) + ":" + env["PATH"],
                            STOP=f"3.{suffix}", error="transport failed")
                    inspect(*replay, error="missing 3.manifest")
                key = prefix + "3.base"
                image = s3("GET", key)
                s3("PUT", key, b"conflict")
                inspect(*backup, error="backup readback mismatch")
                assert s3("GET", key) == b"conflict"
                inspect(*replay, error="missing 3.manifest")
                s3("PUT", key, image)
                fault = dict(env, PATH=str(Path.cwd()) + ":" + env["PATH"],
                             STOP="3.manifest", LOSE_REPLY="1")
                with subprocess.Popen([binary, *backup], env=fault,
                                      stderr=subprocess.PIPE) as builder:
                    execute("INSERT INTO numbers VALUES (20)")
                    _, errors = builder.communicate(timeout=30)
                    assert builder.returncode and b"transport failed" in errors
                assert inspect(*replay).endswith("position=3 open=1\n")
                manifest = s3("GET", prefix + "3.manifest")
                peak = int(inspect(*backup).split("peak_staging_bytes=")[1])
                assert len(image) < peak <= int(backup[-1])
                inspect(*backup[:-1], str(peak - 1), error="staging budget")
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
    import socket
    import xml.etree.ElementTree as ET

    env.update(VEDB_ARCHIVE_HISTORY="14")
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.create_server(("127.0.0.1", 0)))
                   for _ in range(6)]
        ports = [str(sock.getsockname()[1]) for sock in sockets]
    peers = ",".join(ports[:3])
    psql = ["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1",
            "-U", "postgres", "-d", "postgres", "-p"]

    servers = {}

    def primary():
        for _ in range(100):
            for port in ports[3:]:
                result = subprocess.run(psql + [port, "-c", "select 1"],
                                        capture_output=True, timeout=5)
                if result.stdout == b"1\n":
                    return psql + [port]
            time.sleep(0.1)
        raise AssertionError("no primary")

    @contextmanager
    def quorum(root, cluster, history, bootstrap=False, errors=None):
        with ExitStack() as stack:
            for i in range(1, 4):
                settings = dict(env, VEDB_CLUSTER_ID=cluster, VEDB_NODE_ID=str(i),
                                VEDB_ARCHIVE_HISTORY=history, VEDB_PORT=ports[i + 2],
                                VEDB_PEERS=peers, VEDB_DATA_DIR=f"{root}/{i}",
                                VEDB_BOOTSTRAP=str(int(bootstrap)))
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

    # Hold the idle PUTs before curl contacts AWS Emulator. All members
    # archive independently, so count even the losing conditional PUTs.
    wrapper = Path("curl")
    wrapper.write_text(f"""#!/bin/sh
case "$*" in
    *"/17/16/"*".wal"*PUT*)
        if test -f stall && echo "$*" | grep -qF "/17/16/$(cat stall).wal"; then
            echo put >> attempts
            while test -f stall; do sleep 0.05; done
        fi ;;
esac
exec {shutil.which("curl")} "$@"
""")
    wrapper.chmod(0o755)
    budget = 6
    old_path = env["PATH"]
    env.update(VEDB_ARCHIVE_HISTORY="16", VEDB_TEST_CLOCK=str(clock),
               VEDB_ARCHIVE_FRESHNESS_MS=str(budget * 1000),
               PATH=str(Path.cwd()) + ":" + old_path)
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
    env["PATH"] = old_path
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
    clusters, histories = {"17"}, {"14"}
    for target, rows in [(good, "1\n"), (bad, "1\n2\n3\n")]:
        assert inspect("archive-replay", base, target, "SELECT answer FROM numbers") == (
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
            assert sql("SELECT answer FROM numbers") == rows
            new = identified(sql("INSERT INTO numbers VALUES (4)", show), cluster, history)
            prefix = f"{cluster}/{history}/"
            for _ in range(100):
                if f"{prefix}{new}.wal".encode() in s3("GET", "?prefix=" + prefix):
                    break
                time.sleep(0.1)
            assert inspect("archive-replay", target, str(new), "SELECT answer FROM numbers",
                           VEDB_ARCHIVE_CLUSTER=cluster, VEDB_ARCHIVE_HISTORY=history) == (
                f"cluster={cluster} history={history} position={new} open=0\n" + rows + "4\n")
        seeded = dict(VEDB_ARCHIVE_CLUSTER=cluster, VEDB_ARCHIVE_HISTORY=history)
        inspect("archive-backup", target, str(new), "8388608", **seeded)
        assert inspect("archive-replay", str(new), str(new), "SELECT answer FROM numbers",
                       **seeded).endswith("open=0\n" + rows + "4\n")
        with quorum(root, cluster, history) as client:
            assert sql("SELECT answer FROM numbers") == rows + "4\n"
        # A fresh learner has no checkpoint. Even after restart it must stay
        # outside the quorum while the two intact voters continue serving.
        shutil.rmtree(Path(root) / "3")
        for _ in range(2):
            with tempfile.TemporaryFile() as log, quorum(root, cluster, history, errors=log) as client:
                for _ in range(100):
                    if b"cannot admit empty learner" in os.pread(log.fileno(), 8192, 0):
                        break
                    time.sleep(0.1)
                else:
                    raise AssertionError("missing learner rejection")
                assert sql("SELECT answer FROM numbers") == rows + "4\n"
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


def credential_rotation():
    secret = uuid.uuid4().hex
    env.update(VEDB_ARCHIVE_HISTORY="20", VEDB_DATA_DIR="rotating")
    inspect("archive-position", VEDB_ARCHIVE_REGION="us-east-1", error="missing VEDB_ARCHIVE_ENDPOINT")
    for value in ("http://127.0.0.1", "https://host:0", f"https://{secret}@host", "https://a/b"):
        inspect("archive-position", VEDB_ARCHIVE_ENDPOINT=value, error="invalid HTTPS")
    env.update(VEDB_ARCHIVE_ENDPOINT=endpoint)
    inspect("archive-position", error="invalid VEDB_ARCHIVE_REGION")
    env.update(VEDB_ARCHIVE_REGION="us-east-1")
    inspect("archive-position", error="expected absolute VEDB_ARCHIVE_RESTORE_NETRC")

    def rotate(role, login):
        path = Path(role).resolve()
        replacement = path.with_suffix(".new")
        replacement.write_text(f"machine 127.0.0.1 login {login} password {secret}\n")
        replacement.chmod(0o600)
        replacement.replace(path)
        env[f"VEDB_ARCHIVE_{role.upper()}_NETRC"] = str(path)

    rotate("restore", "Reader")
    rotate("backup", "Builder")
    rotate("upload", "First")
    inspect("archive-position", AWS_CA_BUNDLE="missing-ca", error="transport failed")
    # Capture only the test access ID from curl's actual signature. Never log
    # the signed header, body or secret. Forward all requests to AWS Emulator.
    wrapper = Path("curl")
    wrapper.write_text(f"""#!/usr/bin/env python3
import re, subprocess, sys
args = sys.argv[1:]
assert "--netrc-file" in args and "-u" not in args and "-k" not in args
if "PUT" in args:
    assert "If-None-Match: *" in args
result = subprocess.run([{shutil.which("curl")!r}, *args, "-v"], stderr=subprocess.PIPE)
match = re.search(rb"Credential=([a-zA-Z0-9]+)/", result.stderr)
if not match:
    sys.exit(1)
with open("signed", "ab") as log:
    log.write(match[1] + b" " + (b"PUT" if "PUT" in args else b"GET") + b"\\n")
for arg in args:
    if arg.endswith(("/2.base", "/2.manifest")) and "PUT" not in args:
        with open("base-reads", "ab") as log:
            log.write(match[1] + b" " + arg.rsplit("/", 1)[1].encode() + b"\\n")
sys.exit(result.returncode)
""")
    wrapper.chmod(0o755)
    env.update(PATH=str(Path.cwd()) + ":" + env["PATH"])
    log = Path("errors")
    with log.open("w") as errors, subprocess.Popen(
            [binary], env=env, stdout=subprocess.PIPE, stderr=errors, text=True) as server:
        try:
            port = server.stdout.readline().strip().split(":")[-1]
            args = ["psql", "-XqAt", "-h", "127.0.0.1", "-p", port, "-U", "postgres",
                    "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c"]
            subprocess.run(args + ["CREATE TABLE numbers (answer integer)"], check=True, timeout=10)
            wait_for(2)
            Path("upload").write_text(f"machine wrong login Invalid password {secret}")
            subprocess.run(args + ["INSERT INTO numbers VALUES (37)"], check=True, timeout=10)
            for _ in range(100):
                if "invalid archive credential file" in log.read_text():
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("uploader accepted invalid credentials")
            assert secret not in log.read_text()
            rotate("upload", "Second")
            wait_for(3)
            inspect("archive-backup", "2", "8388608")
            inspect("archive-backup", "2", "8388608")
            inspect("archive-restore", "2", "3", "copy", "6201,6202,6203")
        finally:
            server.terminate()
    # Restart without the early prefix. The worker must read both retained
    # objects with its upload key and archive-position must use recovery.
    env["VEDB_ARCHIVE_BASE"] = "2"
    for index in (1, 2):
        s3("DELETE", f"/17/20/{index}.wal")
    Path("base-reads").write_text("")
    serve(False, 4)
    assert set(Path("base-reads").read_text().splitlines()) == {
        "Second 2.base", "Second 2.manifest", "Reader 2.base", "Reader 2.manifest"}
    assert set(Path("signed").read_text().splitlines()) == {
        "First PUT", "First GET", "Second PUT", "Second GET",
        "Builder GET", "Builder PUT", "Reader GET"}
    assert secret not in log.read_text()


check_policies()
with tempfile.TemporaryDirectory() as work:
    os.chdir(work)
    credential_rotation()
