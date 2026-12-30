"""Replay matched overlapping transactions against two fresh VEDB stores."""
from contextlib import ExitStack
import faulthandler
import os
from math import ceil
import sys
from time import perf_counter

from psycopg import pq

from serializable import Primary
from servers import servers
from ssi_watchdog import supervise
from sessions import run, session


def retained_bytes(primary):
    """Sample retained Python state, excluding class objects and temporaries."""
    seen = set()

    def size(obj):
        if id(obj) in seen:
            return 0
        seen.add(id(obj))
        total = sys.getsizeof(obj)
        if isinstance(obj, dict):
            return total + sum(size(k) + size(v) for k, v in obj.items())
        if isinstance(obj, (tuple, set, list)):
            return total + sum(size(v) for v in obj)
        if hasattr(obj, "__dict__"):
            total += size(vars(obj))
        return total

    return size(primary)


def start(primary, conn, kind):
    tx = primary.begin()
    assert tx is not None
    assert run(conn, "BEGIN ISOLATION LEVEL REPEATABLE READ") == b"BEGIN"
    if kind == "scan":
        tx.reads.add("t")
        query = "SELECT k FROM t"
    else:
        key = {"large": 1, "sparse": 2, "short": 3}[kind]
        tx.reads.add("t", (key, key))
        query = f"SELECT k FROM t WHERE k={key}"
    result = conn.exec_(query.encode())
    assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
    return tx


def insert(conn, tx, key):
    assert run(conn, f"INSERT INTO t VALUES ({key})") == b"INSERT 0 1"
    tx.writes.add("t", (key, key))


def commit(primary, conn, tx):
    if primary.reserve(tx) == b"40001":
        assert run(conn, "ROLLBACK") == b"ROLLBACK"
        return False
    primary.publish(tx, lambda: run(conn, "COMMIT"))
    return True


def benchmark(target, mode, rounds=20, batch=128):
    primary = Primary(mode)
    kinds = ("large", "scan", "sparse", "short")
    latency = {kind: [] for kind in kinds}
    retries = dict.fromkeys(kinds, 0)
    peak = retained = 0
    with ExitStack() as stack:
        clients = {k: stack.enter_context(session(target)) for k in kinds}
        large = clients["large"]
        assert run(large, "CREATE TABLE t(k int)") == b"CREATE TABLE"
        initial = perf_counter()
        for turn in range(rounds):
            times, txs = {}, {}
            for k in kinds:
                times[k] = perf_counter()
                txs[k] = start(primary, clients[k], k)
                if k == "large":
                    for i in range(batch // 2):
                        insert(large, txs[k], 10 + i)
            # Finish short operations in the middle of the writer stream.
            for k, key in [("short", 1 if turn % 2 else 4), ("sparse", 3), ("scan", 2), ("large", None)]:
                conn = clients[k]
                for attempt in range(2):
                    if attempt:
                        retries[k] += 1
                        txs[k] = start(primary, conn, k)
                    if key is None:
                        for i in range(0 if attempt else batch // 2, batch):
                            insert(conn, txs[k], 10 + i)
                    else:
                        insert(conn, txs[k], key)
                    peak = max(peak, retained_bytes(primary))
                    if commit(primary, conn, txs[k]):
                        break
                else:
                    raise RuntimeError(f"{mode}: {k} starved after retry")
                latency[k].append(perf_counter() - times[k])
                retained = max(retained, len(primary.history))
        elapsed = perf_counter() - initial
        rows = large.exec_(b"SELECT k FROM t")
        assert rows.status == pq.ExecStatus.TUPLES_OK
        assert rows.ntuples == rounds * (batch + 3), rows.ntuples
    print(mode, "ops/s", round(rounds * len(kinds) / elapsed, 2),
          "peak bytes sampled", peak, "peak retained commits", retained)
    for k, samples in latency.items():
        p99 = sorted(samples)[ceil(len(samples) * 0.99) - 1]
        print(k, "completed", len(samples), "retries", retries[k], "p99 ms", round(p99 * 1000, 2))


if __name__ == "__main__":
    if not os.environ.get("VEDB_SSI_WORKER"):
        supervise([__file__], 600)
        sys.exit(0)
    faulthandler.dump_traceback_later(540)
    for candidate in ("ssi", "commit-order"):
        with servers() as (_, vedb):
            benchmark(vedb, candidate)
