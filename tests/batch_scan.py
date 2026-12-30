"""Run python tests/batch_scan.py with the PG18 test environment and psutil.

Run from the root with Cargo's default target and no concurrent builds. For
constrained runs put this command in a cgroup with cpu.max and io.max set
for the temporary directory's device. Both servers inherit the same limits.
Set VEDB_HEAP_BYTES to vary cache pressure. Repeat without limits as a control.
The in-memory and spilling cases have identical hot keys and NULLs. Both
check a guarded projection and an ordered LIMIT before timing reports.
The benchmark reports observations, never a timing threshold.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import os
from statistics import median
import subprocess
from threading import Event
from time import perf_counter_ns

import psutil
from psycopg import pq

from comparison import observe
from diff_joins import command
from servers import servers
from sessions import session


ROWS = 1024
GROUP = b"select k,count(*),count(v) from t where v > 1 or k is null group by k"
ORDERED = GROUP + b" order by k nulls last limit 10"


def populate(conn, spill):
    command(conn, "create table t(k int,v int)")
    for i in range(ROWS):
        if i % 128 == 0:
            command(conn, "begin")
        # Leave two thirds of non-NULL inputs on the same hot key.
        # Spread the remainder beyond the 128-key group directory on demand.
        cold = 2 + (i // 3 if spill else (i // 3) % 41)
        k = "null" if i % 19 == 0 else (cold if i % 3 == 0 else 1)
        v = "null" if i % 7 == 0 else i % 5
        command(conn, f"insert into t values({k},{v})")
        if i % 128 == 127:
            command(conn, "commit")


def unordered(conn, sql):
    result = conn.exec_(sql)
    assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
    *metadata, rows = observe(result)
    return metadata, Counter(map(tuple, rows))


def check_volatile(pg, db):
    # One call site per statement. Restart the PostgreSQL counter to match
    # the lifetime of the bound expression in the scan-bench build.
    command(pg, "create sequence ticks")
    command(pg, """create function vedb_tick() returns bigint language sql volatile
                   as $$ select nextval('ticks') $$""")
    # Each selected row must see one distinct, consecutive value. In the
    # grouped case, only the final eligible row passes. Restrict the
    # candidates to one key so the result is independent of scan order.
    eligible = sum(i % 7 != 0 and i % 19 != 0 and i % 3 != 0 for i in range(ROWS))
    for sql in (
        b'select "vedb_tick"() as n from t where v > 1 or k is null',
        (f'select k,count(*),count(v) from t where k is not null and k = 1 and v is not null and '
         f'"vedb_tick"() >= {eligible} group by k').encode(),
    ):
        command(pg, "alter sequence ticks restart")
        expected = unordered(pg, sql)
        assert unordered(db, sql) == expected, sql
        calls = pg.exec_(b"select last_value from ticks")
        assert calls.status == pq.ExecStatus.TUPLES_OK, calls.error_message
        assert int(calls.get_value(0, 0)) == (
            eligible if b"group by" in sql else sum(expected[1].values())
        )


def first_row(conn, sql):
    start = perf_counter_ns()
    conn.send_query(sql)
    conn.set_single_row_mode()
    result = conn.get_result()
    elapsed = perf_counter_ns() - start
    assert result.status == pq.ExecStatus.SINGLE_TUPLE, result.error_message
    while result.status == pq.ExecStatus.SINGLE_TUPLE:
        result = conn.get_result()
    assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
    assert conn.get_result() is None
    return elapsed


def cpu(process):
    times = process.cpu_times()
    return times.user + times.system


def mixed(reader, writer, groups):
    started, stop = Event(), Event()

    def reports():
        count = 0
        while not stop.is_set():
            result = reader.exec_(GROUP)
            assert result.ntuples == groups, result.error_message
            count += 1
            started.set()
        return count

    command(writer, "create table hot(v int)")
    command(writer, "insert into hot values(0)")
    writes = []
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(reports)
        try:
            if not started.wait(10):
                stop.set()
                future.result()
                raise TimeoutError("report did not finish")
            for i in range(100):
                start = perf_counter_ns()
                result = writer.exec_(f"update hot set v={i+1}".encode())
                writes.append(perf_counter_ns() - start)
                assert result.command_status == b"UPDATE 1", result.error_message
        finally:
            stop.set()
        reports_done = future.result()
    assert writer.exec_(b"select v from hot").get_value(0, 0) == b"100"
    return sorted(writes)[98], reports_done


def benchmark(mode, spill, binary="target/debug/vedb"):
    with servers(binary) as targets, session(targets[0]) as pg, session(targets[1]) as db:
        process, = [p for p in psutil.Process().children() if p.name() == "vedb"]
        assert pg.server_version // 10000 == 18
        populate(pg, spill)
        populate(db, spill)
        check_volatile(pg, db)
        for sql in (b"select v is null as missing,k,v from t where v > 1 or k is null",
                    b"select k,10/(v-1) as ratio from t where v <> 1"):
            assert unordered(db, sql) == unordered(pg, sql), sql
        expected = unordered(pg, GROUP)
        assert unordered(db, GROUP) == expected
        groups = sum(expected[1].values())
        assert (groups > 128) == spill, groups
        ordered = pg.exec_(ORDERED)
        assert ordered.ntuples == 10, ordered.error_message
        assert observe(db.exec_(ORDERED)) == observe(ordered)
        ordered_first = median(first_row(db, ORDERED) for _ in range(9))
        first = median(first_row(db, GROUP) for _ in range(9))
        # Sample server RSS between reports. CPU includes the server's
        # background work but excludes client CPU and the mixed phase.
        rss = []
        before = cpu(process)
        start = perf_counter_ns()
        for _ in range(40):
            result = db.exec_(GROUP)
            assert result.ntuples == groups, result.error_message
            rss.append(process.memory_info().rss)
        elapsed = perf_counter_ns() - start
        used = cpu(process) - before
        with session(targets[1]) as writer:
            p99, completed = mixed(db, writer, groups)
        print(mode, f"groups={groups} ordered_limit_first_us={ordered_first/1000:.1f}",
              f"rows_s={ROWS*40*1e9/elapsed:.0f} cpu_ns_row={used*1e9/(ROWS*40):.0f}",
              f"first_us={first/1000:.1f} sampled_max_rss_bytes={max(rss)}",
              f"update_p99_us={p99/1000:.1f} concurrent_reports={completed}")


if __name__ == "__main__":
    try:
        subprocess.run(["cargo", "build", "--locked", "--features", "scan-bench"],
                       env=dict(os.environ, VEDB_SCAN_BENCH="scalar"), check=True)
        for spill in (False, True):
            benchmark("scalar", spill)
        subprocess.run(["cargo", "build", "--locked", "--features", "scan-bench"],
                       env=dict(os.environ, VEDB_SCAN_BENCH="batch"), check=True)
        for spill in (False, True):
            benchmark("batch", spill)
    finally:
        subprocess.run(["cargo", "build", "--locked"], check=True)
