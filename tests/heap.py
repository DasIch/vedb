"""Exercise the shared cache through libpq, then kill and replay the journal."""

import os
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from time import perf_counter_ns

from psycopg import pq


@contextmanager
def server(data):
    env = dict(os.environ, VEDB_PORT="0", VEDB_DATA_DIR=data,
               VEDB_HEAP_BYTES="8KiB", VEDB_DIRTY_BYTES="4KiB")
    with subprocess.Popen(["target/debug/vedb"], env=env,
                          stdout=subprocess.PIPE, text=True) as db:
        clients = []
        try:
            port = int(db.stdout.readline().split(":")[-1])
            for _ in range(3):
                client = pq.PGconn.connect(
                    f"host=127.0.0.1 port={port} user=postgres dbname=postgres sslmode=disable".encode())
                clients.append(client)
                assert client.status == pq.ConnStatus.OK, client.error_message
            yield clients
        finally:
            # Leave sessions open through the crash, including the writer.
            db.kill()
            db.wait()
            for client in clients:
                client.finish()


def run(client, sql):
    result = client.exec_(sql.encode())
    assert result.status in (pq.ExecStatus.COMMAND_OK, pq.ExecStatus.TUPLES_OK), result.error_message
    return [result.get_value(i, 0) for i in range(result.ntuples)]


def verify(clients, acknowledged):
    _, reader, probe = clients
    expected = sorted(acknowledged)

    def scan():
        for _ in range(10):
            assert sorted(map(int, run(reader, "SELECT v FROM big"))) == expected

    latency = []
    with ThreadPoolExecutor(1) as workers:
        assert run(probe, "SELECT v FROM hot") == [b"7"]
        scans = workers.submit(scan)
        for _ in range(100):
            start = perf_counter_ns()
            assert run(probe, "SELECT v FROM hot") == [b"7"]
            latency.append(perf_counter_ns() - start)
        scans.result()
    raw, = run(probe, "SHOW vedb_heap")
    stats = dict(pair.split("=") for pair in raw.decode().split())
    print(raw.decode(), f"hot-read p99={sorted(latency)[98] / 1000:.1f} us", flush=True)
    assert int(stats["pages"]) >= 9  # At least eight data pages and the hot relation.
    assert int(stats["peak"]) == 2 and int(stats["peak_dirty"]) == 1
    assert int(stats["pins"]) == 0
    assert all(int(stats[k]) > 0 for k in ("evictions", "reads", "writes"))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as data:
        acknowledged = []
        with server(data) as clients:
            writer = clients[0]
            run(writer, "CREATE TABLE big(v int)")
            run(writer, "CREATE TABLE hot(v int)")
            run(writer, "INSERT INTO hot VALUES(7)")
            for i in range(8 * 659):
                value = (i * 13) % 3109 - 1500
                run(writer, f"INSERT INTO big VALUES({value})")
                acknowledged.append(value)
            run(writer, "BEGIN")
            run(writer, "INSERT INTO big VALUES(99999)")
            verify(clients, acknowledged)
        with server(data) as clients:
            verify(clients, acknowledged)
