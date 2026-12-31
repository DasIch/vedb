"""Measure single-client libpq latency while a second client retains undo."""
from math import ceil
import time

from servers import servers
from sessions import run, session


def stats(conn):
    raw = run(conn, "SHOW vedb_heap")
    values = dict(item.split("=") for item in raw.decode().split())
    return {name: int(values[name]) for name in
            ("pages", "horizon_age", "retained_bytes", "reusable_bytes", "recycled_batches")}


def churn(conn, count):
    latencies = []
    for _ in range(count):
        start = time.perf_counter_ns()
        assert run(conn, "UPDATE t SET k=k+1") == b"UPDATE 1"
        latencies.append(time.perf_counter_ns() - start)
    p99 = sorted(latencies)[ceil(count * .99) - 1]
    result = stats(conn)
    print(f"{count} commits, p99 {p99 / 1e6:.3f} ms, {result}")
    return result


if __name__ == "__main__":
    with servers() as (_, target), session(target) as reader, session(target) as writer:
        assert run(writer, "CREATE TABLE t(k integer PRIMARY KEY)") == b"CREATE TABLE"
        assert run(writer, "INSERT INTO t VALUES(1)") == b"INSERT 0 1"
        assert run(writer, "UPDATE t SET k=2") == b"UPDATE 1"
        assert run(reader, "BEGIN ISOLATION LEVEL REPEATABLE READ") == b"BEGIN"
        assert run(reader, "SELECT k FROM t WHERE k=2") == b"2"
        initial = churn(writer, 256)
        before = churn(writer, 1024)
        assert before["pages"] == initial["pages"] + 1024
        assert before["recycled_batches"] == 0
        assert run(reader, "SELECT k FROM t WHERE k=2") == b"2"
        assert run(reader, "SELECT k FROM t WHERE k+0=2") == b"2"
        assert run(reader, "COMMIT") == b"COMMIT"
        after = churn(writer, 2048)
        assert after["pages"] == before["pages"]
        assert after["recycled_batches"] == 2048
        assert run(reader, "SELECT k FROM t WHERE k=3330") == b"3330"
        assert run(reader, "SELECT k FROM t WHERE k+0=3330") == b"3330"
