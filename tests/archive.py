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
url = "https://127.0.0.1:9297/" + bucket
env = dict(os.environ, VEDB_ARCHIVE_BUCKET=bucket, VEDB_ARCHIVE_CLUSTER="17",
           VEDB_ARCHIVE_HISTORY="9", VEDB_PORT="0", VEDB_DATA_DIR="voter")


def s3(method, key="", data=None):
    cmd = ["curl", "-q", "-fsS", "--noproxy", "*", "--max-time", "10",
           "--cacert", env["AWS_CA_BUNDLE"], "--aws-sigv4", "aws:amz:us-east-1:s3",
           "-u", "test:test", "-X", method, url + key]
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
        if inspect("archive-position").endswith(f"position={n} open=0\n"):
            return
        time.sleep(0.1)
    raise AssertionError(f"archive stalled before {n}")


def serve(insert):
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
        wait_for(4 if insert else 5)
    finally:
        server.terminate()
        server.wait()


with tempfile.TemporaryDirectory() as work:
    os.chdir(work)
    inspect("archive-replay", error="usage")
    inspect("archive-position", VEDB_ARCHIVE_HISTORY="0", error="expected nonzero")
    inspect("archive-position", VEDB_ARCHIVE_BUCKET="../", error="invalid archive bucket")
    # An absent bucket is an operational error, distinct from an empty prefix.
    inspect("archive-position", error="archive HTTP 404")
    s3("PUT")
    assert inspect("archive-position") == position(0)
    serve(True)
    serve(False)  # Restart retries conditional creation from position one.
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
    assert inspect("archive-position") == position(1)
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


def spanning_backup(outcome, history):
    env.update(VEDB_ARCHIVE_HISTORY=history, VEDB_DATA_DIR="source")
    prefix = f"/17/{history}/"
    select = "SELECT answer FROM numbers"
    replay = ("archive-replay", "3", "3", select)
    backup = ("archive-backup", "3", "8192")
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
                inspect(*backup)
                assert s3("GET", prefix + "3.manifest") == manifest
                execute(outcome)
                client.stdin.close()
                wait_for(5)
        finally:
            server.terminate()
    shutil.rmtree("source")
    for n in range(1, 4):
        s3("DELETE", prefix + f"{n}.wal")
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
