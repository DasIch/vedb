"""Calibrate private planner builds on skewed star joins. Run from the repository root."""
import argparse
from itertools import permutations
import json
from math import comb
import os
from pathlib import Path
import shutil
import socket
from statistics import median
import struct
import subprocess
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from psycopg import pq

from comparison import observe
from diff_joins import command
from servers import servers
from sessions import session
from wire import packet


def workload(conn, sizes):
    for i, size in enumerate(sizes):
        command(conn, f"create table t{i}(k int,v int)")
        for v in range(size):
            # Two matches per input. The cold keys belong to just one relation.
            key = 0 if v < 2 else i * 100 + v
            command(conn, f"insert into t{i} values({key},{v})")
    columns = ",".join(f"t{i}.v" for i in range(len(sizes)))
    joins = "".join(f" join t{i} on t0.k=t{i}.k" for i in range(1, len(sizes)))
    return f"select {columns} from t0{joins} order by {columns}".encode()


def estimated_rows(prefix, sizes):
    # Connected prefixes of length >= 2 contain the hub. Apply
    # selectivity in logical relation order for each hub-leaf edge.
    rows = 1
    for i in sorted(prefix):
        rows *= sizes[i]
        if i and 0 in prefix:
            rows = (rows + 99) // 100
    return rows


def cost(order, sizes):
    # Every table fits one page.
    return sum(estimated_rows(order[:depth], sizes) * (100 + sizes[source])
               for depth, source in enumerate(order))


def probe(sizes, budget, *ordering):
    n = len(sizes)
    rows = [estimated_rows([i for i in range(n) if mask & (1 << i)], sizes)
            for mask in range(1 << n)]
    scans = [100 + size for size in sizes]

    def sample(binary):
        output = subprocess.check_output(
            [binary, str(budget), ",".join(map(str, scans)), ",".join(map(str, rows)),
             *map(str, ordering)],
            text=True, timeout=10)
        value, attempts, chosen = output.split(maxsplit=2)
        return int(value), tuple(json.loads(chosen)), int(attempts)

    peak, order, attempts = sample("target/search-heap")
    ns, timed_order, timed_attempts = sample("target/search-time")
    assert peak > 0 and 0 < attempts <= budget
    assert (order, attempts) == (timed_order, timed_attempts)
    return peak, ns, order, attempts


def actual_prefix_rows(order, sizes, depth):
    # The first scan reads every row. Each connected join eliminates
    # every cold key, leaving two choices per table for the hot key.
    return sizes[order[0]] if depth == 1 else 2 ** depth


def actual_cost(order, sizes):
    return sum(actual_prefix_rows(order, sizes, depth) * (100 + sizes[source])
               for depth, source in enumerate(order))


def estimate_work(n, width):
    # All singleton sets, then every retained subtree can add any unused
    # leaf. Count distinct candidate sets before truncation for a bound
    # on the live plan payload, excluding allocator and container overhead.
    retained = 1
    attempts = peak = 0
    for depth in range(n):
        attempts += retained * n
        candidates = n if depth == 0 else min(comb(n - 1, depth), retained * (n - depth))
        peak = max(peak, retained * (40 + 8 * depth) + candidates * (40 + 8 * (depth + 1)))
        retained = min(width, candidates)
    return attempts, peak


def elapsed(conn, query, expected):
    # The server opens a read plan at Bind. Split the two wire round trips
    # at BindComplete, leaving Parse and Sync outside both measurements.
    assert conn.prepare(b"", query).status == pq.ExecStatus.COMMAND_OK
    with socket.fromfd(conn.socket, socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(10)
        with sock.makefile("rb") as stream:
            start = perf_counter_ns()
            sock.sendall(packet(b"B", bytes(8)) + packet(b"H"))
            assert stream.read(5) == packet(b"2")
            bound = perf_counter_ns()
            sock.sendall(packet(b"E", bytes(5)) + packet(b"H"))
            for i in range(expected + 1):
                tag = stream.read(1)
                length, = struct.unpack("!I", stream.read(4))
                assert 4 <= length <= 1024, length
                body = stream.read(length - 4)
                assert len(body) == length - 4
                if tag == b"C":
                    assert i == expected, i
                    break
                assert tag == b"D", body
            else:
                raise AssertionError(f"more than {expected} rows")
            done = perf_counter_ns()
            sock.sendall(packet(b"S"))
            assert stream.read(6) == packet(b"Z", b"I")
    return (bound - start) / 1000, (done - bound) / 1000


def compare(binary, strategy, sizes):
    n = len(sizes)
    with servers(binary) as targets, session(targets[0]) as pg, session(targets[1]) as db:
        assert pg.server_version // 10000 == 18, pg.server_version
        query = workload(pg, sizes)
        assert workload(db, sizes) == query
        reference = pg.exec_(query)
        assert reference.ntuples == 2 ** n, reference.error_message
        assert observe(reference) == observe(db.exec_(query))

        def explain():
            # EXPLAIN rejects ORDER BY. Heap scans supply no physical ordering,
            # so the final sort does not participate in join enumeration.
            report = db.exec_(b"explain analyze " + query.split(b" order by")[0])
            assert report.ntuples == n + 1, report.error_message
            return [report.get_value(i, 0).decode() for i in range(n + 1)]

        lines = explain()
        assert explain() == lines
        order = tuple(int(line.split()[3][1:]) for line in lines[1:])
        assert sorted(order) == list(range(n)) and 0 in order[:2]
        for depth, source in enumerate(order):
            actual = actual_prefix_rows(order, sizes, depth) * sizes[source]
            assert lines[depth + 1].endswith(f"actual rows={actual}"), lines
        legal = [p for p in permutations(range(n)) if 0 in p[:2]]
        best = min((cost(p, sizes), p) for p in legal)
        estimation_excess = actual_cost(best[1], sizes) - min(actual_cost(p, sizes) for p in legal)
        selected = cost(order, sizes)
        exact = n * (2 ** n - 1)
        budget = {"exact": exact, "greedy": n * n, "beam": n + 2 * n * (n - 1),
                  "default": 512}[strategy]
        width = 2 ** n if budget >= exact else (budget - n) // (n * (n - 1))
        attempts, payload = estimate_work(n, width)
        expanded = int(lines[0].split()[2].split("=")[1])
        if strategy == "default":
            assert 0 < expanded <= min(512, attempts), lines
        else:
            assert expanded == attempts, lines
        if budget >= exact:
            assert (selected, order) == best
        peak, search_ns, chosen, attempts = probe(sizes, budget)
        assert (chosen, attempts) == (order, expanded)
        bind, execute = zip(*(elapsed(db, query, reference.ntuples) for _ in range(9)))
        print(strategy, n, order, f"budget={budget} expanded={expanded}",
              f"search_excess={selected-best[0]} estimation_excess={estimation_excess}",
              f"search_peak_bytes={peak} search_ns={search_ns}",
              f"plan_payload_bound_64bit={payload} bind_us={median(bind)} execute_us={median(execute)}")
        print(*lines, sep="\n")
        return selected - best[0], actual_cost(order, sizes)


def ordered_prefix(sizes):
    # Model an ordered scan on the largest leaf. The server's heap does
    # not provide one. Price the sort just above the break-even point.
    n = len(sizes)
    first = sizes.index(max(sizes))
    costs = {p: cost(p, sizes) for p in permutations(range(n)) if 0 in p[:2]}
    ordered = min((value, p) for p, value in costs.items() if p[0] == first)
    sort_cost = ordered[0] - min(costs.values()) + 1
    # Every proper non-singleton subset containing the ordered input
    # may have a second state in the dense graph.
    exact = n * (2 ** n - 1 + 2 ** (n - 1) - 2)
    for strategy, budget in [("greedy", n * n), ("beam", n + 2 * n * (n - 1)),
                             ("default", 512), ("exact", exact)]:
        peak, ns, plan, attempts = probe(sizes, budget, first, sort_cost)
        selected = costs[plan] + (sort_cost if plan[0] != first else 0)
        if strategy == "greedy":
            assert plan[0] != first and selected > ordered[0]
        else:
            assert (selected, plan) == ordered, (strategy, plan, selected, ordered)
        print("ordered", strategy, n, plan, f"sort_cost={sort_cost} expanded={attempts}",
              f"search_excess={selected-ordered[0]} search_peak_bytes={peak} search_ns={ns}")


def ordered_join(binary, strategy, n):
    # All plans have identical scan costs. Ordering on the third input
    # rewards preserving a prefix outside the cheapest two at depth one.
    sizes = [2] * n
    exact = n * (2 ** n - 1 + 2 ** (n - 1) - 2)
    budget = {"exact": exact, "greedy": n * n, "beam": n + 2 * n * (n - 1),
              "default": 512}[strategy]
    saving = 2 * n - 4  # One estimated joined row versus two outer rows.
    peak, ns, plan, attempts = probe(sizes, budget, 2, saving)
    assert (plan[0] == 2) == (strategy != "greedy"), (strategy, plan)

    def prepare(conn):
        base = workload(conn, sizes).split(b" order by")[0]
        return b"select t2.v from " + base.split(b" from ")[1] + b" order by t2.v desc limit 9"

    with servers(binary) as targets, session(targets[0]) as pg, session(targets[1]) as db:
        assert pg.server_version // 10000 == 18
        query = prepare(pg)
        assert prepare(db) == query
        reference = pg.exec_(query)
        assert reference.ntuples == 9, reference.error_message
        assert observe(reference) == observe(db.exec_(query))
        bind, execute = zip(*(elapsed(db, query, 9) for _ in range(9)))
        print("outer sort", strategy, n, plan, f"budget={budget} expanded={attempts}",
              f"search_peak_bytes={peak} search_ns={ns}",
              f"bind_us={median(bind)} execute_us={median(execute)}")


def calibrate(binaries):
    # The repeated 34s fill narrow beams before the 37-row leaf. Taking
    # that leaf third instead lowers the estimated size of the next scan.
    for n in (4, 6, 7, 8):
        sizes = [10, 37, 23, 34, 34, 34, 34, 34][:n]
        print("skew", sizes)
        ordered_prefix(sizes)
        for name, binary in binaries.items():
            ordered_join(binary, name, n)
        results = {name: compare(binary, name, sizes) for name, binary in binaries.items()}
        expected = {"greedy": 131 if n == 4 else 128, "beam": 0 if n == 4 else 128,
                    "exact": 0, "default": 0}
        assert {k: v[0] for k, v in results.items()} == expected, results
        for name, (excess, actual) in results.items():
            print(name, n, f"estimated_saving_vs_greedy={results['greedy'][0] - excess}",
                  f"actual_saving_vs_greedy={results['greedy'][1] - actual}")
        if n > 4:
            control = [21, 4, 17, 7, 3, 8, 2, 5][:n]
            print("control", control)
            for name, binary in binaries.items():
                excess, _ = compare(binary, name, control)
                assert excess == 0, (name, control, excess)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", action="store_true", help="compare optimized servers")
    release = parser.parse_args().release
    os.makedirs("target", exist_ok=True)
    for name, flags in [("time", []), ("heap", ["--cfg", "heap"])]:
        subprocess.run(["rustc", "--edition=2024", "-O", *flags,
                        "tests/join_search/probe.rs", "-o", f"target/search-{name}"], check=True)
    profile = "release" if release else "debug"
    print("server profile", profile)
    # Complete compilation before measuring any strategy.
    with TemporaryDirectory(dir="target") as tmp:
        binaries = {}
        flags = ["--release"] if release else []
        for strategy in ("greedy", "beam", "exact", "default"):
            features = [] if strategy == "default" else ["--features", "join-bench"]
            subprocess.run(["cargo", "build", "--locked", *flags, *features],
                           env=dict(os.environ, VEDB_JOIN_BENCH=strategy), check=True)
            binaries[strategy] = shutil.copy("target/" + profile + "/vedb", Path(tmp) / strategy)
        calibrate(binaries)
