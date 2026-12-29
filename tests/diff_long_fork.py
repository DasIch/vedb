"""Run cargo build --locked && python -m pytest -q tests/diff_long_fork.py.

Failures leave the SQL history in target/long-fork-<case>.json.
"""
from contextlib import contextmanager, ExitStack
import json
from pathlib import Path
import subprocess
from time import monotonic_ns

from psycopg import pq
import pytest

import diff_routes as cluster
from sessions import finish, run, send, session


def check_chain(snapshots):
    seen = set()
    for rows in snapshots:
        values = frozenset(rows)
        assert len(values) == len(rows), ("duplicate", rows)
        assert values <= {1, 2}, rows
        for other in seen:
            assert values <= other or other <= values, ("incomparable", other, values)
        seen.add(values)


def test_chain():
    check_chain([[2, 1], [], [1], [1]])
    with pytest.raises(AssertionError, match="incomparable"):
        check_chain([[], [1], [1, 2], [2]])
    with pytest.raises(AssertionError, match="duplicate"):
        check_chain([[1, 1]])


@pytest.fixture
def history(request):
    events = []
    yield events
    path = cluster.ROOT / "target" / f"long-fork-{request.node.name}.json"
    path.write_text(json.dumps(events, indent=2) + "\n")


def begin_scan(history, reader, phase):
    name, listener, conn = reader
    event = dict(voter=name, listener=listener, phase=phase, start_ns=monotonic_ns())
    history.append(event)
    conn.send_query(b"SELECT v FROM t")
    return conn, event


def finish_scan(history, pending):
    conn, event = pending
    result = conn.get_result()
    assert conn.get_result() is None
    event["end_ns"] = monotonic_ns()
    if result.status != pq.ExecStatus.TUPLES_OK:
        event["error"] = result.error_message.decode()
        pytest.fail(str(event))
    rows = [int(result.get_value(i, 0)) for i in range(result.ntuples)]
    event["rows"] = rows
    check_chain(e["rows"] for e in history if "rows" in e)
    return set(rows)


def observe(history, reader, phase):
    return finish_scan(history, begin_scan(history, reader, phase))


def workload(history, readers, staggered=False, paused=None):
    primary = readers[0][2]
    with ExitStack() as stack:
        writers = [stack.enter_context(primary()) for _ in range(2)]
        assert run(writers[0], "CREATE TABLE t(v int)") == b"CREATE TABLE"
        if len(readers) > 1:
            assert cluster.wait(cluster.ready) == readers[0][0]
        scans = [(name, port, stack.enter_context(connect())) for name, port, connect in readers]
        for reader in scans:
            assert observe(history, reader, "empty") == set()
        if paused:
            history.append(dict(pause=paused))
            Path("pause-" + paused).touch()
        for value, conn in enumerate(writers, 1):
            assert run(conn, "BEGIN") == b"BEGIN"
            sql = f"INSERT INTO t VALUES ({value})"
            history.append(dict(sql=sql))
            assert run(conn, sql) == b"INSERT 0 1"

        # Both sessions have provisional rows. Dispatch without waiting for
        # either reply so reads run while both COMMIT calls are outstanding.
        commits = []
        for value, conn in enumerate(writers, 1):
            event = dict(commit=value, start_ns=monotonic_ns())
            commits.append(event)
            history.append(event)
            send(conn, "COMMIT", False)
            if staggered and value == 1:
                assert finish(conn) == b"COMMIT"
                event["end_ns"] = monotonic_ns()
                assert observe(history, scans[0], "intermediate") == {1}
        for _ in range(3):
            # A primary read barrier could hide the race on both followers
            # if we waited for its reply before sending their queries.
            pending = [begin_scan(history, reader, "committing") for reader in scans]
            for scan in pending:
                finish_scan(history, scan)
        for conn, event in zip(writers, commits):
            if "end_ns" not in event:
                assert finish(conn) == b"COMMIT"
                event["end_ns"] = monotonic_ns()
        with primary() as fresh:
            assert observe(history, (*scans[0][:2], fresh), "acknowledged") == {1, 2}
        if paused:
            assert observe(history, scans[1], "paused") == set()
            history.append(dict(resume=paused))
            Path("pause-" + paused).unlink()


@pytest.mark.parametrize("index", [0, 1], ids=["postgres18", "vedb"])
def test_single_server(targets, index, history):
    def primary():
        return session(targets[index])

    workload(history, [("postgres18" if index == 0 else "vedb", "primary", primary)])


@contextmanager
def connection(name, listener):
    conn = cluster.connect(name, listener)
    try:
        assert conn.status == pq.ConnStatus.OK, conn.error_message
        yield conn
    finally:
        conn.finish()


def endpoints(leader):
    for name in [leader] + [n for n in cluster.NAMES if n != leader]:
        port = cluster.PRIMARY if name == leader else cluster.REPLICA
        yield name, port, lambda n=name, p=port: connection(n, p)


def converged(history, phase):
    leader = cluster.wait(cluster.ready)
    for name, port, connect in endpoints(leader):
        with connect() as conn:
            assert observe(history, (name, port, conn), phase) == {1, 2}
    return leader


@pytest.mark.parametrize("case", ["healthy", "paused", "staggered"])
def test_three_voters(tmp_path, monkeypatch, history, case):
    def exercise():
        ids = [1, 2, 3]
        cluster.start(ids, bootstrap=True)
        leader = cluster.wait(cluster.ready)
        readers = list(endpoints(leader))
        target = readers[1][0]
        workload(history, readers, staggered=case == "staggered",
                 paused=target if case == "paused" else None)
        assert converged(history, "caught-up") == leader
        if case == "paused":
            history.append(dict(transfer=target))
            subprocess.run([cluster.BINARY, "transfer-leadership",
                            f"member-{cluster.NAMES.index(leader)+1}",
                            str(cluster.NAMES.index(target)+1)], timeout=8, check=True)
            cluster.wait(lambda: cluster.check(target, cluster.PRIMARY))
            assert converged(history, "transferred") == target
        history.append(dict(restart=ids))
        cluster.stop()
        cluster.start(ids)
        converged(history, "restarted")

    monkeypatch.setattr(cluster, "exercise", exercise)
    cluster.test_routes(tmp_path, monkeypatch)
