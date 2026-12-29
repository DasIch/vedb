"""Differential transaction isolation schedules using libpq's simple query protocol."""

import itertools
import json
import os
import random
import subprocess

import pytest
from psycopg import pq

import history


BEGIN = "BEGIN ISOLATION LEVEL READ COMMITTED"
READ = "SELECT v FROM {}"


def schedule(seed):
    rng = random.Random(seed)
    for outcome in rng.sample(["COMMIT", "ROLLBACK"], 2):
        a = rng.randrange(2)
        b = 1 - a
        yield a, BEGIN
        yield b, BEGIN
        for _ in range(rng.randint(1, 5)):
            writer = rng.choice([a, b])
            yield writer, "INSERT INTO {} VALUES (%d)" % rng.randint(-1000, 1000)
            yield rng.randrange(2), READ
        yield a, "INSERT INTO {} VALUES (%d)" % rng.randint(1001, 2000)
        yield a, READ
        yield b, READ
        yield a, outcome
        yield b, READ
        yield b, rng.choice(["ROLLBACK", "COMMIT"])
        yield a, READ
        yield b, READ
    yield a, BEGIN
    yield a, "INSERT INTO {} VALUES (3000)"
    yield a, "SELECT missing FROM {}"
    yield a, READ
    yield a, "COMMIT"
    yield b, READ


def execute(conn, sql):
    result = conn.exec_(sql.encode())
    # No ORDER BY, so compare multisets.
    rows = sorted(result.get_value(i, 0) for i in range(result.ntuples))
    code = result.error_field(pq.DiagnosticField.SQLSTATE)
    position = (result.error_field(pq.DiagnosticField.STATEMENT_POSITION)
                if code in (b"42P01", b"42703") else None)
    return (result.command_status, code, position,
            rows, pq.TransactionStatus(conn.transaction_status))


def compare(targets, trace, table, seed=None):
    isolation = "REPEATABLE READ" if any(q == RR for _, q in trace) else "READ COMMITTED"
    records = [dict(target=name, isolation=isolation, seed=seed, build=BUILD, events=[])
               for name in ("postgres", "vedb")]
    connections = []
    try:
        for target in targets:
            for _ in range(2):
                conn = pq.PGconn.connect(f"{target} user=postgres dbname=postgres sslmode=disable".encode())
                connections.append(conn)
                assert conn.status == pq.ConnStatus.OK, conn.error_message
            assert execute(conn, f"CREATE TABLE {table} (v int)")[0] == b"CREATE TABLE"
        assert connections[0].server_version // 10000 == 18
        for i, (who, query) in enumerate(trace):
            pg, vedb = [execute(connections[j + who], query.format(table)) for j in (0, 2)]
            for record, result in zip(records, (pg, vedb)):
                _, code, _, rows, _ = result
                record["events"].append(dict(
                    session=who, sql=query.format("t"), invoke=2*i, complete=2*i+1,
                    sqlstate=code.decode() if code else None, ambiguous=False,
                    rows=[int(row) for row in rows]))
            if pg != vedb:
                return i, pg, vedb
        for record in records:
            try:
                history.check(record)
            except history.Violation as error:
                return error.step, record["target"], str(error)
        if seed is not None and (path := os.getenv("VEDB_CLIENT_HISTORY")):
            with open(path, "a") as out:
                for record in records:
                    print(json.dumps(record), file=out)
    finally:
        for conn in connections:
            conn.finish()


def check_relation_errors(targets):
    trace = [(0, "SELECT missing FROM {}")]
    for query in ("  \tSeLeCt MiSsInG FrOm ExIsTiNg", "\n InSeRt InTo ExIsTiNg (BaD) VALUES (1)",
                  "   SeLeCt MiSsInG FROM AbSeNt", "  INSERT INTO AbSeNt VALUES (1)"):
        trace.extend([
            (0, query),
            (0, READ),
            (0, "BEGIN"),
            (0, query),
            (0, READ),
            (0, "ROLLBACK"),
            (0, READ),
        ])
    failure = compare(targets, trace, "existing")
    if failure:
        i, pg, vedb = failure
        raise AssertionError(f"step={i} query={trace[i][1]} PostgreSQL={pg} VEDB={vedb}")


def check(targets, seed, trace=None):
    if trace is None:
        trace = list(schedule(seed))
    failure = compare(targets, trace, f"t{seed}", seed)
    if failure:
        trace = trace[:failure[0]+1]
        # Delete commands while preserving the original failing observation.
        for i in reversed(range(len(trace)-1)):
            candidate = trace[:i] + trace[i+1:]
            diff = compare(targets, candidate, f"s{seed}_{i}")
            if diff and diff[0] == len(candidate)-1 and diff[1:] == failure[1:]:
                trace = candidate
        for who, query in trace:
            print("AB"[who], query.format("t"))
        raise AssertionError(f"seed={seed} PostgreSQL={failure[1]} VEDB={failure[2]}")


def small_schedules():
    for first in itertools.combinations(range(6), 3):
        commands = [iter((BEGIN, f"INSERT INTO {{}} VALUES ({who})", "COMMIT"))
                    for who in range(2)]
        trace = []
        for i in range(6):
            who = int(i not in first)
            trace.extend([(who, next(commands[who])), (1-who, READ)])
        yield trace


RR = "BEGIN ISOLATION LEVEL REPEATABLE READ"


def repeatable():
    yield 0, "INSERT INTO {} VALUES (1)"
    yield 1, "INSERT INTO {} VALUES (2)"
    for who in (0, 1):
        yield who, RR
        yield who, READ
    # Both transactions observe both rows, then change disjoint rows.
    yield 0, "UPDATE {} SET v=3 WHERE v=1"
    yield 1, "UPDATE {} SET v=4 WHERE v=2"
    yield 1, "COMMIT"
    yield 0, READ + " WHERE v=2"
    yield 0, "COMMIT"
    yield 1, READ
    yield 0, RR
    yield 0, READ
    yield 1, "UPDATE {} SET v=5 WHERE v=3"
    yield 0, "UPDATE {} SET v=6 WHERE v=3"
    yield 0, "ROLLBACK"
    yield 0, READ


def late_conflict(prefix=65):
    # A full 64-row batch and one more matching home precede the stale
    # row. The listener must discard the already submitted prefix on error.
    for _ in range(prefix):
        yield 1, "INSERT INTO {} VALUES (1)"
    yield 1, "INSERT INTO {} VALUES (2)"
    yield 0, RR
    yield 0, READ
    yield 1, "UPDATE {} SET v=3 WHERE v=2"
    yield 0, READ + " WHERE v=2"
    yield 0, "UPDATE {} SET v=4"
    yield 1, READ
    yield 0, READ
    yield 0, "COMMIT"
    yield 0, READ
    yield 1, READ


def reverse_commit():
    return [(0, BEGIN), (0, "INSERT INTO {} VALUES (1)"),
            (1, BEGIN), (1, "INSERT INTO {} VALUES (2)"),
            (1, "COMMIT"), (1, READ), (0, READ), (0, "COMMIT"), (1, READ)]


BUILD = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()


def test_relation_errors(shared_targets):
    check_relation_errors(shared_targets)


def pinned_writes(modes):
    yield 0, RR
    yield 1, "INSERT INTO {} VALUES (0)"
    yield 0, READ
    for value, mode in enumerate(modes, 1):
        insert = "INSERT INTO {} VALUES (%d)" % value
        if mode in ("COMMIT", "ROLLBACK"):
            yield 1, RR
            yield 1, insert
            yield 0, READ
            yield 1, mode
        else:
            yield (0 if mode == "own" else 1), insert
        yield 0, READ
        yield 1, READ
    yield 0, "COMMIT"
    yield 1, READ


def schedules():
    # Cover every ordered pair of write modes while a reader stays pinned.
    modes = ("auto", "own", "COMMIT", "ROLLBACK")
    for pair in itertools.product(modes, repeat=2):
        yield "writes" + "".join(pair).lower(), list(pinned_writes(pair))
    yield "repeatable", list(repeatable())
    yield "lateconflict", list(late_conflict())
    yield "rrreverse", [(who, RR if query == BEGIN else query) for who, query in reverse_commit()]
    yield "reverse", reverse_commit()
    for index, trace in enumerate(small_schedules()):
        yield f"small{index}", trace
        yield f"pinned{index}", [(who, RR if query == BEGIN else query) for who, query in trace]


@pytest.mark.parametrize("name,trace", [pytest.param(name, trace, id=name) for name, trace in schedules()])
def test_schedule(shared_targets, name, trace):
    check(shared_targets, name, trace)


@pytest.mark.seeds(*range(32))
def test_generated_visibility(shared_targets, seed):
    check(shared_targets, seed)


@pytest.mark.parametrize("isolation", ["READ COMMITTED", "REPEATABLE READ"])
def test_register_oracle(targets, isolation):
    """Calibrate the simulator's client oracle against PostgreSQL 18."""
    events = []
    clients = []

    def step(who, sql):
        _, code, _, rows, _ = execute(clients[who], sql)
        assert not code, (sql, code)
        tick = 3 * len(events)
        events.append(dict(session=who, sql=sql, rows=[int(row) for row in rows],
                           invoke=tick, complete=tick+1, sqlstate=None, ambiguous=False))
        return events[-1]

    try:
        for _ in range(2):
            conn = pq.PGconn.connect(f"{targets[0]} user=postgres dbname=postgres".encode())
            clients.append(conn)
            assert conn.status == pq.ConnStatus.OK, conn.error_message
            assert conn.server_version // 10000 == 18
        assert execute(conn, "CREATE TABLE registers(k int,v int)")[0] == b"CREATE TABLE"
        assert execute(conn, "INSERT INTO registers VALUES (0,0),(1,0),(2,0),(3,0)")[1] is None
        for who in (0, 1):
            step(who, f"BEGIN ISOLATION LEVEL {isolation}")
            step(who, f"SELECT v FROM registers WHERE k={2*(1-who)}")
            for key in (2*who, 2*who+1):
                step(who, f"UPDATE registers SET v={key+1} WHERE k={key}")
            step(who, f"SELECT v FROM registers WHERE k={2*who}")
        held = step(0, "COMMIT")
        read = "SELECT v FROM registers WHERE k=0"
        # Model delayed client delivery after PostgreSQL finishes COMMIT.
        held["complete"] = step(1, read)["complete"] + 1
        peer = step(1, read)
        step(1, "COMMIT")
    finally:
        for conn in clients:
            conn.finish()

    record = dict(target="three-voter-registers", isolation=isolation, events=events)
    history.check(record)
    assert peer["rows"] == ([1] if isolation == "READ COMMITTED" else [0])
    peer["rows"] = [1 - peer["rows"][0]]
    with pytest.raises(history.Violation):
        history.check(record)
