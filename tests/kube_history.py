"""Replay bounded simulator schedules through the two SQL Services."""
import argparse
from contextlib import contextmanager, ExitStack
import json
import os
from pathlib import Path
import re
import subprocess
import time

from psycopg import pq

from history import check, Violation
from sessions import finish, run, send, wait_for


LEVELS = ("READ COMMITTED", "REPEATABLE READ")
FAULTS = ("partition", "kill", "restart", "transfer")
BARRIER = "SHOW vedb_applied_index"


def schedule(source):
    """Validate the entire two-writer schedule before sending any SQL."""
    require(source["target"], "three-voter-registers")
    level = source["isolation"]
    events = source["events"]
    if level not in LEVELS or not 1 <= len(events) <= 26 * 16 or len(events) % 26:
        raise ValueError("expected 1 to 16 complete simulator rounds")
    begin = f"BEGIN ISOLATION LEVEL {level}"

    def read(key):
        return f"SELECT v FROM registers WHERE k={key}"

    expected = []
    for offset in range(0, len(events), 26):
        base = offset // 26 * 4
        start = events[offset]["session"]
        first = events[offset + 10]["session"]
        if start not in (base, base + 1) or first not in (base, base + 1):
            raise ValueError("unexpected writer")
        for who in [start, 2 * base + 1 - start]:
            key = 2 * (who - base)
            expected.extend([(who, begin), (who, read(2 - key))])
            for k in [key, key + 1]:
                expected.append((who, f"UPDATE registers SET v={base + k + 1} WHERE k={k}"))
            expected.append((who, read(key)))
        other = 2 * base + 1 - first
        expected.append((first, "COMMIT"))
        expected.extend([(other, read(2 * (first - base)))] * 2)
        expected.append((other, "COMMIT"))
        for who in (base + 2, base + 3):
            expected.append((who, begin))
            expected.extend((who, read(k)) for k in range(4))
            expected.append((who, "COMMIT"))
    if expected != [(e["session"], e["sql"]) for e in events]:
        raise ValueError("unexpected register schedule")
    check(source)
    return expected


def require(result, expected):
    if result != expected:
        raise AssertionError((result, expected))


def values(conn, sql):
    result = conn.exec_(sql.encode())
    require(result.status, pq.ExecStatus.TUPLES_OK)
    return sorted(int(result.get_value(i, 0)) for i in range(result.ntuples))


def applied_index(conn):
    result = conn.exec_(BARRIER.encode())
    if result.status != pq.ExecStatus.TUPLES_OK:
        state = result.error_field(pq.DiagnosticField.SQLSTATE)
        raise ConnectionError(f"applied index probe failed with SQLSTATE {state!r}")
    require((result.ntuples, result.nfields), (1, 1))
    value = result.get_value(0, 0)
    if not value or not value.isdigit():
        raise ValueError("expected one decimal applied index")
    return int(value)


@contextmanager
def connection(connect, replica=False, barrier=0):
    deadline = time.monotonic() + 120
    while True:
        conn = connect(replica)
        try:
            if conn.status == pq.ConnStatus.OK:
                try:
                    index = applied_index(conn)
                except ConnectionError:
                    index = None
                if index is not None and index >= barrier:
                    yield conn
                    return
        finally:
            conn.finish()
        if time.monotonic() >= deadline:
            raise TimeoutError("Service did not reach replay barrier")
        time.sleep(0.25)


class PredicateMismatch(AssertionError):
    """One exact multiset is enough to demonstrate the mismatch."""

    def __init__(self, label, expected, actual):
        self.witness = dict(observation=label, expected=expected, actual=actual)
        super().__init__(self.witness)


def expected_rows(label, level):
    if label == "before" or (label == "after" and level == "REPEATABLE READ"):
        return [92, 93, 94, 95]
    if label.endswith("=9"):
        return [18, 19, 94]
    return [92, 93, 95]


def check_rows(report, label):
    expected = expected_rows(label, report["isolation"])
    if report[label] != expected:
        raise PredicateMismatch(label, expected, report[label])


def predicates(connect, table, report):
    level = report["isolation"]
    begin = f"BEGIN ISOLATION LEVEL {level}"
    query = f"SELECT id FROM {table} WHERE k>=46"
    with connection(connect) as writer, connection(connect) as reader, connection(connect) as observer:
        require(run(writer, "BEGIN ISOLATION LEVEL SERIALIZABLE"), b"0A000")
        require(run(writer, begin), b"BEGIN")
        require(run(writer, f"CREATE TABLE {table}(k int,id int,v text)"), b"CREATE TABLE")
        for i in range(96):
            require(run(writer, f"INSERT INTO {table} VALUES ({i // 2},{i},'a')"), b"INSERT 0 1")
        require(run(writer, "SAVEPOINT s"), b"SAVEPOINT")
        require(run(writer, f"INSERT INTO {table} VALUES (46,96,'b')"), b"INSERT 0 1")
        require(run(writer, "ROLLBACK TO s"), b"ROLLBACK")
        require(run(writer, "COMMIT"), b"COMMIT")
        require(run(reader, begin), b"BEGIN")
        report["before"] = values(reader, query)
        check_rows(report, "before")
        require(run(writer, begin), b"BEGIN")
        move = f"UPDATE {table} SET k=9,v='{'x' * 3000}' WHERE id=94"
        require(run(writer, move), b"UPDATE 1")
        require(run(writer, "COMMIT"), b"COMMIT")
        report["after"] = values(reader, query)
        check_rows(report, "after")
        require(run(reader, "COMMIT"), b"COMMIT")
        # Do not release the blocker until the server confirms the dependency.
        require(run(writer, begin), b"BEGIN")
        update = f"UPDATE {table} SET k=9 WHERE id=94"
        require(run(writer, update), b"UPDATE 1")
        require(run(reader, begin), b"BEGIN")
        send(reader, update, False)
        wait_for(observer, reader, writer, False)
        require(run(writer, "ROLLBACK"), b"ROLLBACK")
        require(finish(reader), b"UPDATE 1")
        require(run(reader, "ROLLBACK"), b"ROLLBACK")
        report["wakeup"] = True


def probes(service, round_number):
    for expr in ("k", "k+0"):
        for predicate in (">=46", "=9"):
            yield f"{round_number}:{service}:{expr}{predicate}", expr + predicate


def verify_predicate(conn, table, report, service, round_number):
    for label, condition in probes(service, round_number):
        report[label] = values(conn, f"SELECT id FROM {table} WHERE {condition}")
        check_rows(report, label)


def source_schedules(sources):
    if [s["isolation"] for s in sources] != list(LEVELS):
        raise ValueError("supply one pair of simulator traces in RC, RR order")
    if any(sources[0][key] != sources[1][key] for key in ("seed", "faults", "build")):
        raise ValueError("expected a matching simulator pair")
    return {s["isolation"]: schedule(s) for s in sources}


def validate_matrix(sources, observations):
    """Recheck all eight cells against the original simulator schedules."""
    schedules = source_schedules(sources)
    server_builds = set()
    remaining = {(fault, level) for fault in FAULTS for level in LEVELS}
    for result in observations:
        fault, = result["faults"]
        level = result["isolation"]
        if (fault, level) not in remaining:
            raise ValueError(f"duplicate or unknown cell {fault} {level}")
        remaining.remove((fault, level))
        server_builds.add(result.get("server_build"))
        if len(server_builds) != 1:
            raise ValueError("mixed server builds")
        require(result["build"], sources[0]["build"])
        require(result["seed"], sources[0]["seed"])
        require(result["simulator_faults"], sources[0]["faults"])
        if not result.get("injection"):
            raise ValueError("missing fault injection")
        require(schedule(result), schedules[level])
        events = result["events"]
        for i, event in enumerate(events):
            require(event["service"], "vedb-repl" if i % 26 >= 20 else "vedb")
            require(event["ambiguous"], i == 13)
            if i % 26 == 10:
                if event["complete"] <= events[i+1]["complete"]:
                    raise ValueError("expected held COMMIT")
            elif i + 1 < len(events) and event["complete"] >= events[i+1]["invoke"]:
                raise ValueError("unexpected statement overlap")
        report = result["predicate"]
        require(report["isolation"], level)
        require(report["wakeup"], True)
        check_rows(report, "before")
        check_rows(report, "after")
        labels = {"isolation", "wakeup", "before", "after"}
        for number in range(1, len(events) // 26 + 1):
            for service_name in ("vedb", "vedb-repl"):
                for label, _ in probes(service_name, number):
                    labels.add(label)
                    check_rows(report, label)
        require(set(report), labels)
    if remaining:
        raise ValueError(f"missing cells {sorted(remaining)}")


def replay(source, fault, name, connect, inject, result):
    steps = schedule(source)
    if not re.fullmatch("[a-z][a-z0-9]{0,20}", name):
        raise ValueError("invalid run prefix")
    table = name + "r"
    probe = name + "p"
    result.update(source, faults=[fault], simulator_faults=source["faults"], events=[],
                  predicate={"isolation": source["isolation"]}, prefix=name)
    predicates(connect, probe, result["predicate"])
    with connection(connect) as setup:
        require(run(setup, f"CREATE TABLE {table}(k int,v int)"), b"CREATE TABLE")
        for k in range(4):
            require(run(setup, f"INSERT INTO {table} VALUES ({k},0)"), b"INSERT 0 1")

    sessions = {}
    events = result["events"]
    with ExitStack() as stack:
        for i, (who, sql) in enumerate(steps):
            pos = i % 26
            replica = pos >= 20
            if sql.startswith("BEGIN"):
                barrier = applied_index(sessions[who - 1]) if replica else 0
                sessions[who] = stack.enter_context(connection(connect, replica, barrier))
                if replica:
                    require(run(sessions[who], "BEGIN ISOLATION LEVEL SERIALIZABLE"), b"0A000")
            conn = sessions[who]
            event = dict(session=who, sql=sql, rows=[], ambiguous=False, sqlstate=None,
                         service="vedb-repl" if replica else "vedb", invoke=time.monotonic_ns())
            events.append(event)
            physical = sql.replace("registers", table)
            if pos == 10:
                send(conn, sql, False)
                held = conn
                continue
            if i == 13:
                # The request is flushed, but the client never consumes its reply.
                send(conn, sql, False)
                require(conn.flush(), 0)
                conn.finish()
                event["ambiguous"] = True
                result["injection"] = inject(fault)
            elif sql.startswith("SELECT"):
                event["rows"] = values(conn, physical)
            else:
                tag = {"BEGIN": b"BEGIN", "UPDATE": b"UPDATE 1", "COMMIT": b"COMMIT"}[sql.split()[0]]
                require(run(conn, physical), tag)
            event["complete"] = time.monotonic_ns()
            if pos == 11:
                require(finish(held), b"COMMIT")
                events[-2]["complete"] = time.monotonic_ns()
            if pos in (19, 25):
                verify_predicate(conn, probe, result["predicate"], event["service"], i // 26 + 1)
            if pos == 25:
                stack.close()
                sessions.clear()
                check(result)


def minimize(result):
    """Remove redundant reads while retaining a register violation and transaction order."""
    events = result["events"].copy()
    for i in reversed(range(len(events))):
        if not events[i]["sql"].startswith("SELECT"):
            continue
        candidate = events[:i] + events[i+1:]
        try:
            check(dict(result, events=candidate))
        except Violation:
            events = candidate
    return dict(result, events=events)


def service(replica):
    host = "vedb-repl" if replica else "vedb"
    return pq.PGconn.connect(f"host={host} port=5432 dbname=postgres connect_timeout=3 "
                             "sslmode=verify-full channel_binding=require".encode())


def main():
    from kube_faults import Drill

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--disposable-namespace", required=True)
    parser.add_argument("--server-build", required=True)
    args = parser.parse_args()
    if not re.fullmatch("[a-z][a-z0-9]{0,16}", args.prefix):
        parser.error("use a fresh lowercase alphanumeric prefix starting with a letter")
    if any(os.getenv(key) for key in ("PGHOSTADDR", "PGSERVICE", "KUBECONFIG")):
        parser.error("remove libpq address overrides and use the in-cluster kubectl configuration")
    namespace_file = Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
    if args.disposable_namespace != namespace_file.read_text().strip():
        parser.error("run inside the disposable namespace")
    drill = Drill(args.disposable_namespace)
    sources = [json.loads(line) for line in args.source.read_text().splitlines()]
    try:
        source_schedules(sources)
    except ValueError as error:
        parser.error(str(error))
    args.output.mkdir()
    with (args.output / "observed.jsonl").open("x") as log:
        for i, fault in enumerate(FAULTS):
            for j, source in enumerate(sources):
                result = {"server_build": args.server_build}
                try:
                    replay(source, fault, f"{args.prefix}x{i}{j}", service, drill, result)
                except Exception as error:
                    (args.output / "failed.json").write_text(json.dumps(result, indent=2))
                    if isinstance(error, Violation):
                        (args.output / "minimized.json").write_text(json.dumps(minimize(result)))
                    elif isinstance(error, PredicateMismatch):
                        witness = dict(error.witness, seed=result["seed"], fault=fault,
                                       isolation=result["isolation"], prefix=result["prefix"])
                        (args.output / "minimized.json").write_text(json.dumps(witness))
                    raise
                print(json.dumps(result), file=log, flush=True)
                print(fault, result["isolation"], result["seed"], len(result["events"]), flush=True)
    with (args.output / "observed.jsonl").open() as log:
        validate_matrix(sources, map(json.loads, log))
    with (args.output / "elle.log").open("x") as report:
        subprocess.run(["clojure", "-M", "check.clj", (args.output / "observed.jsonl").resolve()],
                       cwd=Path(__file__).resolve().parent / "elle", timeout=300,
                       stdout=report, stderr=subprocess.STDOUT, check=True)


if __name__ == "__main__":
    main()
