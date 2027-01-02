"""One disposable, fixed-duration comparison cell. See README.md."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from math import ceil
import select
from time import monotonic, sleep

from psycopg import pq, OperationalError


QUERY_SECONDS = 10


class Disconnect(Exception):
    """Transport failure, timeout or loss of the writable endpoint."""


@contextmanager
def connect(dsn):
    conn = pq.PGconn.connect((dsn() + " connect_timeout=3").encode())
    try:
        if conn.status != pq.ConnStatus.OK:
            raise Disconnect()
        conn.nonblocking = 1
        yield conn
    finally:
        conn.finish()


def query(conn, sql, tag=None, allow_missing=False):
    deadline = monotonic() + QUERY_SECONDS
    sock = [conn.socket]
    conn.send_query(sql.encode())
    while conn.flush():
        if monotonic() >= deadline or not select.select(
                [], sock, [], max(0, deadline - monotonic()))[1]:
            raise Disconnect()

    def receive():
        while conn.is_busy():
            if monotonic() >= deadline or not select.select(
                    sock, [], [], max(0, deadline - monotonic()))[0]:
                raise Disconnect()
            conn.consume_input()
        return conn.get_result()

    result = receive()
    if result is None:
        raise Disconnect()
    if result.status not in (pq.ExecStatus.COMMAND_OK, pq.ExecStatus.TUPLES_OK):
        code = result.error_field(pq.DiagnosticField.SQLSTATE)
        if allow_missing and code == b"42P01":
            receive()
            return None
        if code in (None, b"57P01", b"57P02", b"57P03", b"25006", b"08006"):
            raise Disconnect()
        raise RuntimeError(sql, code, result.error_message)
    if receive() is not None or (tag and result.command_status != tag):
        raise RuntimeError(sql, result.command_status)
    return result


def setup(conn, writers, postgres):
    for name in ("accounts", "receipts"):
        query(conn, f"CREATE TABLE {name}(k int,v int)", b"CREATE TABLE")
        if postgres:
            query(conn, f"CREATE INDEX ON {name}(k)", b"CREATE INDEX")
    for key in range(writers):
        query(conn, f"INSERT INTO accounts VALUES ({key},0)", b"INSERT 0 1")


def write(conn, key, ticket):
    query(conn, "BEGIN", b"BEGIN")
    query(conn, f"UPDATE accounts SET v={ticket} WHERE k={key}", b"UPDATE 1")
    query(conn, f"INSERT INTO receipts VALUES ({ticket},{key})", b"INSERT 0 1")
    start = monotonic()
    query(conn, "COMMIT", b"COMMIT")
    return monotonic() - start


def rows(result):
    return [(int(result.get_value(i, 0)), int(result.get_value(i, 1)))
            for i in range(result.ntuples)]


def verify(conn, writers, acknowledged, attempted, postgres):
    # After workers drain, discourage PG sequential scans for the range query.
    # VEDB automatically considers the leading integer for a bare predicate.
    expected = {key: 0 for key in range(writers)}
    found = set()
    for name in ("receipts", "accounts"):
        if postgres:
            query(conn, "SET enable_seqscan=on")
        heap = rows(query(conn, f"SELECT k,v FROM {name}"))
        if postgres:
            query(conn, "SET enable_seqscan=off")
        indexed = rows(query(conn, f"SELECT k,v FROM {name} WHERE k>=0"))
        if sorted(heap) != sorted(indexed):
            raise ValueError(f"{name} range differs from heap")
        if name == "accounts":
            if sorted(heap) != sorted(expected.items()):
                raise ValueError("account and receipt effects disagree")
            break
        for ticket, key in heap:
            if ticket not in attempted or ticket in found or key != (ticket - 1) % writers:
                raise ValueError("invalid or duplicate receipt")
            found.add(ticket)
            expected[key] = max(expected[key], ticket)
    return {"lost": sorted(acknowledged - found), "unknown_committed": sorted(found - acknowledged)}


def worker(dsn, index, writers, start, end):
    writer = index < writers
    events, attempted = [], set()
    failures = 0
    sleep(max(0, start - monotonic()))
    while monotonic() < end:
        try:
            with connect(dsn) as conn:
                while monotonic() < end:
                    if writer:
                        ticket = index + 1 + writers * len(attempted)
                        attempted.add(ticket)
                        latency = write(conn, index, ticket)
                        events.append((monotonic() - start, ticket, latency))
                    else:
                        key = (len(events) + index) % writers
                        result = rows(query(conn, f"SELECT k,v FROM accounts WHERE k={key}"))
                        if len(result) != 1 or result[0][0] != key:
                            raise ValueError("missing or duplicate account")
                        events.append((monotonic() - start, None, None))
        except (Disconnect, OperationalError):
            failures += 1
            sleep(0.05)
    return events, attempted, failures


def metrics(events, duration, fault_time=None):
    writes = [(t, latency) for t, ticket, latency in events if ticket and t <= duration]
    times = sorted(t for t, _ in writes)
    latencies = sorted(1000 * latency for _, latency in writes)
    def percentile(p):
        return latencies[ceil(p * len(writes)) - 1] if writes else None
    result = dict(writes_s=len(writes) / duration, p50_ms=percentile(.5),
                  p99_ms=percentile(.99),
                  reads_s=sum(ticket is None and t <= duration for t, ticket, _ in events) / duration,
                  commits_per_second=dict(Counter(int(t) for t in times)))
    if fault_time is not None:
        first = next((t for t in times if t >= fault_time), None)
        last = max((t for t in times if t < fault_time), default=None)
        result["fault_to_ack_s"] = first - fault_time if first is not None else None
        result["ack_gap_s"] = first - last if first is not None and last is not None else None
    return result


def run(args, primary, replica, inject):
    postgres = args.mode != "vedb"
    with connect(primary) as conn:
        setup(conn, args.writers, postgres)
    if args.readers:
        deadline = monotonic() + 30
        with connect(replica) as conn:
            while True:
                ready = query(conn, "SELECT k FROM accounts", allow_missing=True)
                if ready is not None and ready.ntuples == args.writers:
                    break
                if monotonic() >= deadline:
                    raise RuntimeError("replica did not catch up")
                sleep(.1)

    start = monotonic() + .2
    end = start + args.seconds
    fault_time = None
    details = {}
    with ThreadPoolExecutor(max_workers=args.writers + args.readers) as pool:
        jobs = [pool.submit(worker, primary if i < args.writers else replica,
                            i, args.writers, start, end)
                for i in range(args.writers + args.readers)]
        if args.fault != "baseline":
            sleep(max(0, start + args.seconds / 3 - monotonic()))
            began, ended, details = inject(args.fault)
            fault_time = began - start
            details["fault_end"] = ended - start
        samples = [job.result() for job in jobs]
    # An existing replica connection can survive promotion. Rediscovery
    # only redirects new connections, so discard this entire sample.
    if args.fault == "leader" and args.readers and details["reader_node"] == details["new_leader"]:
        raise RuntimeError("reader replica promoted, rerun cell to measure replica reads")
    events = [event for batch, _, _ in samples for event in batch]
    attempted = set().union(*(ids for _, ids, _ in samples))
    acknowledged = {ticket for _, ticket, _ in events if ticket}
    report = dict(mode=args.mode, fault=args.fault, writers=args.writers, readers=args.readers,
                  seconds=args.seconds, fault_time=fault_time, attempted=len(attempted),
                  acknowledged=len(acknowledged), disconnects=sum(s[2] for s in samples),
                  **metrics(events, args.seconds, fault_time))
    if details:
        report.update(details)
        report["acks_during_injection"] = sum(
            1 for t, ticket, _ in events if ticket and fault_time <= t < details["fault_end"])
        report["acks_after_injection"] = sum(
            1 for t, ticket, _ in events if ticket and details["fault_end"] <= t <= args.seconds)
    with connect(primary) as conn:
        report.update(verify(conn, args.writers, acknowledged, attempted, postgres))
    return report
