"""Exercise the shared cache through libpq, then kill and replay the journal."""

import os
import shutil
import socket
import struct
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from time import perf_counter_ns

from psycopg import pq

from wire import packet


@contextmanager
def server(data):
    env = dict(os.environ, VEDB_PORT="0", VEDB_DATA_DIR=data,
               VEDB_HEAP_BYTES="8KiB", VEDB_DIRTY_BYTES="4KiB",
               VEDB_CHECKPOINT_ENTRIES="1024")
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


def suspended_scan(reader, writer, expected):
    run(reader, "BEGIN")
    with socket.fromfd(reader.socket, socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(10)
        with sock.makefile("rb") as stream:
            def receive(tag):
                actual = stream.read(1)
                assert actual == tag, (actual, tag)
                size, = struct.unpack("!I", stream.read(4))
                return stream.read(size - 4)

            sock.sendall(packet(b"P", b"scan\0SELECT v FROM big" + bytes(3))
                         + packet(b"B", b"p\0scan\0" + bytes(6))
                         + packet(b"E", b"p\0" + struct.pack("!I", 1)) + packet(b"H"))
            receive(b"1")
            receive(b"2")
            assert int(receive(b"D")[6:]) == expected[0]
            receive(b"s")
            # Cycle through eight pages in a two-frame cache while suspended.
            assert list(map(int, run(writer, "SELECT v FROM big"))) == expected
            run(writer, "INSERT INTO big VALUES(88888)")
            sock.sendall(packet(b"E", b"p\0" + bytes(4)) + packet(b"S"))
            for value in expected[1:]:
                assert int(receive(b"D")[6:]) == value
            receive(b"C")
            assert receive(b"Z") == b"T"
    run(reader, "ROLLBACK")
    assert run(reader, "SELECT 1") == [b"1"]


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
    return stats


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
            suspended_scan(clients[1], writer, acknowledged)
            acknowledged.append(88888)
            run(writer, "BEGIN")
            run(writer, "INSERT INTO big VALUES(99999)")
            stats = verify(clients, acknowledged)
            # Two creates, the hot insert and the open writer also dirty pages.
            assert int(stats["syncs"]) == (len(acknowledged) + 4) // 256

        # Preserve the LSN and slot table but tear the tuple half of the first
        # page. The old header alone must never authorize this image.
        heap = Path(data, "heap.v1")
        with heap.open("r+b") as file:
            original = file.read(4096)
            assert len(original) == 4096 and any(original[2048:])
            file.seek(2048)
            file.write(bytes(2048))
        # Compare the same torn heap and WAL with and without a checkpoint.
        # Full replay syncs at recovery end. Restoring a checkpoint first
        # syncs the repaired base, then the remaining suffix at recovery end.
        assert Path(data, "checkpoint.v1").is_file()
        with tempfile.TemporaryDirectory() as full:
            for segment in Path(data).glob("*.wal"):
                shutil.copyfile(segment, Path(full, segment.name))
            shutil.copyfile(heap, Path(full, "heap.v1"))
            for directory, syncs in [(full, 1), (data, 2)]:
                with server(directory) as clients:
                    stats = verify(clients, acknowledged)
                    assert int(stats["reused"]) > 0
                    assert int(stats["syncs"]) == syncs
                    with Path(directory, "heap.v1").open("rb") as file:
                        assert file.read(4096) == original
