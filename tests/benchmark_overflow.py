"""One libpq writer with and without a repeatable-read pin."""

from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from diff_heap import server
from diff_overflow import stats
from sessions import run


def measure(pinned):
    with TemporaryDirectory() as data, server(data) as (writer, reader, _):
        def wal():
            return sum(p.stat().st_size for p in Path(data).glob("*.wal"))

        assert run(writer, "create table t(k int,b bytea)") == b"CREATE TABLE"
        initial = "x" * 8192
        assert run(writer, f"insert into t values(0,'{initial}')") == b"INSERT 0 1"
        if pinned:
            assert run(reader, "begin isolation level repeatable read") == b"BEGIN"
            assert run(reader, "select k from t") == b"0"
        start = wal()
        times = []
        for n in range(100):
            body = chr(65 + n % 26) * 8192
            sql = f"update t set b='{body}'"
            before = perf_counter_ns()
            assert run(writer, sql) == b"UPDATE 1"
            times.append(perf_counter_ns() - before)
        used = wal() - start
        retained = stats(writer)["overflow_bytes"]
        if pinned:
            assert run(reader, "select b from t") == b"\\x" + initial.encode().hex().encode()
            assert run(reader, "commit") == b"COMMIT"
        before = stats(writer)
        neighbor = wal()
        assert run(writer, "update t set k=1") == b"UPDATE 1"
        neighbor = wal() - neighbor
        after = stats(writer)
        assert before["overflow_reads"] == after["overflow_reads"]
        assert before["overflow_written"] == after["overflow_written"]
        assert after["overflow_bytes"] == 8192
        assert run(writer, "select b from t") == b"\\x" + body.encode().hex().encode()
        print(f"{pinned=} wal={used} p99_us={sorted(times)[98]/1000:.1f} "
              f"{retained=} {neighbor=} released={after['overflow_bytes']}")


if __name__ == "__main__":
    measure(False)
    measure(True)
