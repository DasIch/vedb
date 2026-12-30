"""Run cargo build --locked then python tests/spill_pressure.py with psutil and the PG18 test environment.

For a constrained run, set memory.max and io.max on a cgroup containing
this command and its children. Set VEDB_NODE_BYTES, VEDB_HEADROOM_BYTES
and VEDB_RECOVERY_BYTES to leave exactly 960 KiB for SQL after engine and
checkpoint reservations. Without a node cap the harness limits SQL directly. Compare with an
unconstrained control on the same filesystem. RSS samples cover VEDB
alone. The client and PostgreSQL also count toward the cgroup limit.
"""
from collections import Counter
from contextlib import contextmanager
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
from time import perf_counter_ns

import psutil
from psycopg import pq

from comparison import observe
from diff_joins import command
from servers import servers
from sessions import finish, run, send, session, wait_for


def populate(conn):
    command(conn, "create table report(k text,v int)")
    for i in range(512):
        if i % 64 == 0:
            command(conn, "begin")
        # Repeat keys across runs. Keep 256 groups, each wide enough for a
        # backpressured merge when the client stops consuming after one row.
        # Keep every key in the first pass. Skew the second toward key
        # zero and mix rejected rows with selected NULLs across runs.
        key = 0 if i >= 256 and i % 3 == 0 else i % 256
        v = "null" if i % 7 == 0 else (2 if i < 256 else i % 5)
        command(conn, f"insert into report values('{key:03}{'x' * 765}',{v})")
        if i % 64 == 63:
            command(conn, "commit")


def result(conn, query, grouped):
    # Keep the wide wire result for backpressure, but avoid materializing
    # both servers' 24 copies of each key in the constrained client.
    conn.send_query(query)
    conn.set_single_row_mode()
    rows = []
    for _ in range(256 if grouped else 512):
        row = conn.get_result()
        assert row.status == pq.ExecStatus.SINGLE_TUPLE, row.error_message
        key = row.get_value(0, 0)
        assert all(row.get_value(0, i) == key for i in range(1, 24))
        rows.append((key, *(row.get_value(0, i) for i in range(24, row.nfields))))
    response = conn.get_result()
    assert response.status == pq.ExecStatus.TUPLES_OK, response.error_message
    assert response.ntuples == 0 and conn.get_result() is None
    return observe(response), Counter(rows) if grouped else rows


def headroom(pid):
    # The Linux runner supplies the node budget in bytes. VmHWM covers
    # startup and recovery too, including peaks between RSS samples.
    node = os.getenv("VEDB_NODE_BYTES", "")
    if sys.platform != "linux" or not node.isdecimal():
        return ""
    status = Path(f"/proc/{pid}/status").read_text().splitlines()
    peak = next(int(line.split()[1]) * 1024 for line in status if line.startswith("VmHWM:"))
    return f"peak_rss_bytes={peak} node_minus_peak_rss_bytes={int(node) - peak}"


def hold_spill(process, reader, query):
    baseline = process.num_fds()
    reader.send_query(query)
    reader.set_single_row_mode()
    first = reader.get_result()
    assert first.status == pq.ExecStatus.SINGLE_TUPLE, first.error_message
    # Both operators hold anonymous run files throughout the merge.
    held = process.num_fds() - baseline
    assert held > 1, ("expected open spill files", held)
    return baseline, held


def pressure(process, reader, writer, blocker, waiter, query):
    command(blocker, "begin")
    assert run(blocker, "update locked set v=1") == b"UPDATE 1"
    send(waiter, "update locked set v=2", False)
    wait_for(writer, waiter, blocker, False)

    baseline, held = hold_spill(process, reader, query)
    # The waiting UPDATE holds 192 KiB. With the slow reader also
    # active, short writes fit but 448 KiB for a second grouped sort
    # plus its own 192 KiB request cannot fit in 960 KiB.
    probe = "select k,count(*) from report group by k order by k"
    assert run(writer, probe) == b"53300"
    rss = []
    writes = []
    for i in range(100):
        start = perf_counter_ns()
        tag = run(writer, f"update hot set v={i}")
        writes.append(perf_counter_ns() - start)
        assert tag == b"UPDATE 1", tag
        rss.append(process.memory_info().rss)
    assert run(writer, "select v from hot") == b"99"
    wait_for(writer, waiter, blocker, False)

    start = perf_counter_ns()
    cancel = reader.cancel_conn()
    try:
        cancel.blocking()
    finally:
        cancel.finish()
    response = reader.get_result()
    while response.status == pq.ExecStatus.SINGLE_TUPLE:
        response = reader.get_result()
    assert response.error_field(pq.DiagnosticField.SQLSTATE) == b"57014", response.error_message
    assert reader.get_result() is None
    elapsed = perf_counter_ns() - start
    assert run(reader, "select 1") == b"1"
    assert process.num_fds() <= baseline + 1, "spill files remained open"
    # Keep the waiter live. Even a leaked 128 KiB sort reservation
    # would prevent admission after the canceled request drops.
    retry = writer.exec_(probe.encode())
    assert retry.ntuples == 256, retry.error_message
    command(blocker, "rollback")
    assert finish(waiter) == b"UPDATE 1"
    return (f"extra_fds={held} sampled_max_rss_bytes={max(rss)} "
            f"update_p99_us={sorted(writes)[98]/1000:.1f} cancel_us={elapsed/1000:.1f}")


@contextmanager
def standalone(binary, env):
    with subprocess.Popen([binary], env=env, stdout=subprocess.PIPE, text=True) as db:
        try:
            port = int(db.stdout.readline().split(":")[-1])
            target = f"host=127.0.0.1 port={port}"
            with session(target) as reader, session(target) as contender:
                yield db, reader, contender
        finally:
            db.kill()
            db.wait(timeout=5)


def restart(binary, cases):
    # Either query fits alone in 13 runs. Together they exceed the disk
    # cap, even though their requests and workspaces fit in 960 KiB.
    with tempfile.TemporaryDirectory() as root:
        scratch = Path(root) / "scratch"
        scratch.mkdir()
        env = dict(os.environ, VEDB_PORT="0", VEDB_DATA_DIR=root + "/data",
                   TMPDIR=str(scratch), VEDB_SPILL_BYTES="1664KiB")
        for attempt in range(3):
            with standalone(binary, env) as (db, reader, contender):
                if attempt == 0:
                    populate(reader)
                for query, grouped, expected in cases:
                    assert result(reader, query, grouped) == expected
                print(binary, "startup", attempt, headroom(db.pid), flush=True)
                if attempt == 2:
                    break
                with socket.fromfd(reader.socket, socket.AF_INET, socket.SOCK_STREAM) as sock:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 64 * 1024)
                    _, held = hold_spill(psutil.Process(db.pid), reader, cases[attempt][0])
                    reply = contender.exec_(cases[1 - attempt][0])
                    code = reply.error_field(pq.DiagnosticField.SQLSTATE)
                    assert code == b"53100", (code, reply.error_message)
                    db.kill()
                    assert db.wait(timeout=5) == -signal.SIGKILL
            assert not list(scratch.iterdir()), "orphaned temporary files after crash"
            print(binary, "crash", attempt, f"extra_fds={held}", flush=True)
        print(binary, "replayed both queries after both crashes", flush=True)


def benchmark(binary):
    os.environ["VEDB_FOREGROUND_BYTES"] = "64MiB" if "VEDB_NODE_BYTES" in os.environ else "960KiB"
    cases = []
    with (servers(binary) as (reference, target), session(reference) as pg, session(target) as reader,
          session(target) as writer, session(target) as blocker, session(target) as waiter):
        process, = [p for p in psutil.Process().children() if p.name() == "vedb"]
        assert pg.server_version // 10000 == 18
        populate(pg)
        populate(reader)
        for table in ("hot", "locked"):
            command(writer, f"create table {table}(v int)")
            command(writer, f"insert into {table} values(0)")
        columns = b",".join([b"k"] * 24)
        for name, suffix in (
            ("sort", b" from report order by k"),
            ("group", b", count(*) from report group by k"),
            ("filtered", b", count(*), count(v) from report where v > 1 or v is null group by k"),
        ):
            grouped = name != "sort"
            query = b"select " + columns + suffix
            expected = result(pg, query, grouped)
            if name in ("sort", "group"):
                cases.append((query, grouped, expected))
            assert result(reader, query, grouped) == expected
            with socket.fromfd(reader.socket, socket.AF_INET, socket.SOCK_STREAM) as sock:
                size = sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF)
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 64 * 1024)
                metrics = pressure(process, reader, writer, blocker, waiter, query)
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, size)
            assert result(reader, query, grouped) == expected
            print(binary, name, metrics, headroom(process.pid), flush=True)
    restart(binary, cases)


if __name__ == "__main__":
    def timeout(*_):
        raise TimeoutError("spill pressure test exceeded 120 seconds")

    signal.signal(signal.SIGALRM, timeout)
    signal.alarm(120)
    benchmark(sys.argv[1] if len(sys.argv) > 1 else "target/debug/vedb")
