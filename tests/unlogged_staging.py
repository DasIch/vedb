"""Measure standalone staging WAL growth and libpq round trips after DDL."""
from contextlib import contextmanager
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time

from sessions import session, run
from ssi_watchdog import supervise


@contextmanager
def server(path, clean):
    env = dict(os.environ, VEDB_PORT="0", VEDB_DATA_DIR=str(path))
    with subprocess.Popen(["target/debug/vedb"], stdout=subprocess.PIPE, text=True, env=env) as db:
        try:
            port = int(db.stdout.readline().split(":")[-1])
            with session(f"host=127.0.0.1 port={port}") as conn:
                yield conn
            db.send_signal(signal.SIGINT if clean else signal.SIGKILL)
            assert db.wait(timeout=10) == (0 if clean else -signal.SIGKILL)
        finally:
            if db.poll() is None:
                db.kill()


def measure(directory, modifier):
    def wal():
        return sum(f.stat().st_size for f in directory.glob("*.wal"))

    with server(directory, clean=True) as conn:
        assert run(conn, f"CREATE {modifier} TABLE stage(k int PRIMARY KEY)") == b"CREATE TABLE"
        initial = wal()
        commits, transactions = [], []
        for n in range(256):
            start = time.perf_counter_ns()
            assert run(conn, "BEGIN") == b"BEGIN"
            assert run(conn, f"INSERT INTO stage VALUES({n})") == b"INSERT 0 1"
            inserted = time.perf_counter_ns()
            assert run(conn, "COMMIT") == b"COMMIT"
            end = time.perf_counter_ns()
            commits.append(end - inserted)
            transactions.append(end - start)
        assert run(conn, "SELECT k FROM stage WHERE k=255") == b"255"
        growth = wal() - initial
        print(modifier or "LOGGED", "wal_bytes", growth)
        for label, samples in (("commit", commits), ("transaction", transactions)):
            samples.sort()
            print(label, "p50_us", samples[127] // 1000, "p99_us", samples[253] // 1000)
        return growth


if __name__ == "__main__":
    if not os.getenv("VEDB_SSI_WORKER"):
        supervise([__file__], 120)
    else:
        with tempfile.TemporaryDirectory() as work:
            logged = measure(Path(work) / "logged", "")
            local = measure(Path(work) / "local", "UNLOGGED")
            assert logged > local == 0
