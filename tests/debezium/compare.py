"""Run an unmodified embedded Debezium PostgreSQL connector on disposable data."""
from contextlib import contextmanager
import argparse
import json
import os
from pathlib import Path
import secrets
import select
import socket
import subprocess
import tempfile
import time

import psycopg
from voters import voters


HERE = Path(__file__).resolve().parent
CLASSES = Path("target/debezium").resolve()


@contextmanager
def postgres(root):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    pw = root / "password"
    pw.write_text(secrets.token_hex(24))
    subprocess.run(["initdb", "-D", root / "pg", "--auth-local=trust",
                    "--auth-host=scram-sha-256", "--pwfile", pw, "-U", "postgres",
                    "--no-locale", "-E", "UTF8"], check=True, timeout=120,
                   stdout=subprocess.DEVNULL)
    ctl = ["pg_ctl", "-D", root / "pg", "-w"]
    opts = (f"-k {root} -h 127.0.0.1 -p {port} -c wal_level=logical "
            "-c statement_timeout=15000 -c log_replication_commands=on")
    subprocess.run([*ctl, "-l", root / "postgres.log", "-o", opts, "start"], check=True)
    try:
        with psycopg.connect(host=str(root), port=port, user="postgres",
                             autocommit=True, connect_timeout=5) as db:
            assert db.info.server_version // 10000 == 18
            password = secrets.token_hex(24)
            db.execute(f"CREATE ROLE cdc LOGIN REPLICATION PASSWORD '{password}'")
            yield db, port, password
    finally:
        subprocess.run([*ctl, "-m", "immediate", "stop"], check=True)


@contextmanager
def capture(root, port, password, slot, pause=False, expired=False):
    properties = root / "connector.properties"
    tls = (f"database.sslmode=verify-full\ndatabase.sslrootcert={root}/sql.pem"
           if (root / "sql.pem").exists() else "database.sslmode=disable")
    if (root / "sql.pem").exists():
        # Debezium retries NULL slot positions. Require a live VEDB slot
        # on connect so a permanent invalidation surfaces immediately.
        tls += "\ndatabase.initial.statements=SELECT vedb_confirmed_flush_lsn()"
    offsets = root / "offsets"
    if pause:
        # Simulate the last checkpoint surviving a consumer crash. Never
        # overwrite the known-good checkpoint with an in-flight batch.
        offsets = root / "in-flight"
        offsets.write_bytes((root / "offsets").read_bytes())
    properties.write_text((HERE / "connector.properties").read_text() +
                          f"slot.name={slot}\n{tls}\ndatabase.port={port}\n"
                          f"offset.storage.file.filename={offsets}\n")
    cmd = ["java", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-cp",
           (CLASSES / "classpath").read_text() + os.pathsep + str(CLASSES), "Capture", properties]
    if pause:
        cmd.append("pause")
    log = root / "connector.log"
    with log.open("wb") as errors, subprocess.Popen(
            cmd, stderr=errors, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            bufsize=0, env=dict(os.environ, CDC_PASSWORD=password)) as client:
        try:
            client.pending = bytearray()
            yield client
            if expired:
                assert client.wait(timeout=45) != 0, "connector accepted expired slot"
                assert not client.stdout.read()
                assert any(marker in log.read_text() for marker in
                           ("can no longer access replication slot", "logical slot expired"))
            elif not pause:
                client.stdin.write(b"\n")
                assert client.wait(timeout=30) == 0
                assert not client.pending and not client.stdout.read(), "unexpected trailing events"
        except Exception:
            print(log.read_text()[-5000:])
            raise
        finally:
            if client.poll() is None:
                client.kill()


def event(client):
    deadline = time.monotonic() + 30
    while b"\n" not in client.pending:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([client.stdout], [], [], remaining)[0]:
            raise TimeoutError("incomplete event from connector")
        chunk = client.stdout.read(65536)
        assert chunk, "connector exited early"
        client.pending.extend(chunk)
        assert len(client.pending) <= 1024 * 1024, "oversized event from connector"
    line, _, client.pending = client.pending.partition(b"\n")
    return json.loads(line)["payload"]


def change(payload):
    return (payload["source"]["table"], payload["op"], payload["before"], payload["after"])


def transaction(client, expected):
    begin = event(client)
    assert begin["status"] == "BEGIN", begin
    xid = begin["id"].split(":")[0]
    for order, row in enumerate(expected, 1):
        payload = event(client)
        assert change(payload) == row, (payload, row)
        assert str(payload["source"]["txId"]) == xid
        assert payload["transaction"]["total_order"] == order
    end = event(client)
    assert end["status"] == "END" and end["id"].split(":")[0] == xid
    assert end["event_count"] == len(expected), end


def row(key, value, **extra):
    return dict(id=key, v=value, **extra)


def setup(db, cluster):
    sql = db.execute
    for table in ("cdc_a", "cdc_b"):
        padding = ", padding TEXT" if table == "cdc_a" else ""
        sql(f"CREATE TABLE {table}(id INTEGER PRIMARY KEY, v INTEGER{padding})")
        if not cluster:
            sql(f"ALTER TABLE {table} REPLICA IDENTITY FULL")
        sql(f"GRANT SELECT ON {table} TO cdc")
    sql("CREATE TABLE churn(id INTEGER PRIMARY KEY, payload TEXT)")
    sql("INSERT INTO cdc_a VALUES (1, 11, 'empty')")
    sql("INSERT INTO cdc_b VALUES (2, 22)")
    if cluster:
        slot = db.publish()
    else:
        slot = "vedb_123"
        sql("CREATE PUBLICATION vedb_pub FOR TABLE cdc_a,cdc_b")
        sql("SELECT * FROM pg_create_logical_replication_slot('vedb_123','pgoutput')")
    sql("BEGIN")
    sql("INSERT INTO churn VALUES (0,'unpublished')")
    sql("UPDATE cdc_a SET v=99 WHERE id=1")
    sql("DELETE FROM cdc_b WHERE id=2")
    sql("SAVEPOINT undone")
    sql("INSERT INTO cdc_a VALUES (4,44,'empty')")
    sql("ROLLBACK TO SAVEPOINT undone")
    sql("INSERT INTO cdc_b VALUES (3,33)")
    return slot


def ddl(sql):
    sql("BEGIN")
    sql("DELETE FROM cdc_a")
    sql("ROLLBACK")
    sql("ALTER TABLE cdc_b ADD COLUMN extra INTEGER DEFAULT 0")
    sql("UPDATE cdc_b SET extra=55 WHERE id=3")


PADDING = "x" * 3000
KEYS = range(100, 196)


def large(sql):
    sql("BEGIN")
    for key in KEYS:
        sql(f"INSERT INTO cdc_a VALUES ({key},{key},'{PADDING}')")
    sql("COMMIT")


def purge(db, cluster):
    sql = db.execute
    if cluster:
        db.transfer()
    for value in range(32):
        sql(f"UPDATE cdc_b SET v={value} WHERE id=3")
    if cluster:
        counters = dict(field.split("=") for field in sql("SHOW vedb_heap").split())
        assert int(counters["recycled_batches"]) > 0
    else:
        sql("VACUUM cdc_a")
        sql("VACUUM cdc_b")


def invalidate(sql, cluster):
    if cluster:
        # Exhaust the retained 1 MiB window while the consumer is offline.
        for key in range(1, 361):
            sql(f"INSERT INTO churn VALUES ({key},'{PADDING}')")
    else:
        sql("ALTER SYSTEM SET idle_replication_slot_timeout = '1s'")
        sql("SELECT pg_reload_conf()")
        time.sleep(2)
        sql("CHECKPOINT")
        reason, = sql("SELECT invalidation_reason FROM pg_replication_slots "
                      "WHERE slot_name='vedb_123'").fetchone()
        assert reason == "idle_timeout", reason


def exercise(root, db, port, password, cluster=False):
    sql = db.execute
    slot = setup(db, cluster)
    with capture(root, port, password, slot) as client:
        snapshot = [event(client), event(client)]
        assert sorted(map(change, snapshot)) == [
            ("cdc_a", "r", None, row(1, 11, padding="empty")), ("cdc_b", "r", None, row(2, 22))]
        assert snapshot[-1]["source"]["snapshot"] == "last"
        sql("COMMIT")
        transaction(client, [
            ("cdc_a", "u", row(1, 11, padding="empty"), row(1, 99, padding="empty")),
            ("cdc_b", "d", row(2, 22), None),
            ("cdc_b", "c", None, row(3, 33))])
        ddl(sql)
        transaction(client, [("cdc_b", "u", row(3, 33, extra=0), row(3, 33, extra=55))])
        time.sleep(2)
    print("Snapshot, concurrent transaction, FULL, rollback and DDL passed", flush=True)
    large(sql)
    inserts = [("cdc_a", "c", None, row(i, i, padding=PADDING)) for i in KEYS]
    with capture(root, port, password, slot, pause=True) as client:
        first = event(client)
        assert first["status"] == "BEGIN", first
        assert change(event(client)) == inserts[0]
    purge(db, cluster)
    if cluster:
        port = db.port
    with capture(root, port, password, slot) as client:
        transaction(client, inserts)
        previous = row(3, 33, extra=55)
        for value in range(32):
            after = row(3, value, extra=55)
            transaction(client, [("cdc_b", "u", previous, after)])
            previous = after
    print("Saved-offset redelivery of 96 large inserts and 32 updates after purge passed", flush=True)
    invalidate(sql, cluster)
    with capture(root, port, password, slot, expired=True):
        pass
    print("Expired slot refused", flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("comparison requires Python assertions")
    CLASSES.mkdir(parents=True, exist_ok=True)
    subprocess.run(["mvn", "-q", "-f", HERE / "pom.xml",
                    "org.apache.maven.plugins:maven-dependency-plugin:3.8.1:build-classpath",
                    f"-Dmdep.outputFile={CLASSES}/classpath"], check=True, timeout=600)
    subprocess.run(["javac", "-cp", (CLASSES / "classpath").read_text(),
                    "-d", CLASSES, HERE / "Capture.java"], check=True, timeout=120)
    parser = argparse.ArgumentParser()
    parser.add_argument("--only", choices=["pg", "vedb"])
    opts = parser.parse_args()
    with tempfile.TemporaryDirectory(dir="/tmp") as tmp, postgres(Path(tmp)) as config:
        if opts.only != "vedb":
            exercise(Path(tmp), *config)
        if opts.only != "pg":
            root = Path(tmp) / "voters"
            root.mkdir()
            with voters(root, config[0]) as db:
                exercise(root, db, db.port, db.password, cluster=True)
