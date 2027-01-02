"""Both engines execute the identical transaction and recovery audit."""
import pytest

from deploy.comparison.measure import connect, metrics, query, setup, verify, write


def test_receipts(targets):
    for pg, target in zip((True, False), targets):
        with connect(lambda: target + " user=postgres dbname=postgres sslmode=disable") as conn:
            setup(conn, 2, pg)
            for ticket in (1, 2, 3):
                write(conn, (ticket - 1) % 2, ticket)
            assert verify(conn, 2, {1, 3, 4}, {1, 2, 3, 4}, pg) == {
                "lost": [4], "unknown_committed": [2]}
            query(conn, "UPDATE accounts SET v=1 WHERE k=0")
            with pytest.raises(ValueError, match="disagree"):
                verify(conn, 2, {1, 2, 3}, {1, 2, 3}, pg)


def test_latency_and_outage():
    samples = [(1, 1, .01), (2, None, None), (6, 3, .12), (11, 4, .9)]
    assert metrics(samples, 10, 3) == {
        "writes_s": .2, "p50_ms": 10, "p99_ms": 120, "reads_s": .1,
        "commits_per_second": {1: 1, 6: 1}, "fault_to_ack_s": 3, "ack_gap_s": 5}
    assert metrics(samples, 5, 3)["ack_gap_s"] is None


@pytest.mark.parametrize("before_result", [True, False])
def test_silent_server(monkeypatch, before_result):
    from socket import socketpair
    from types import SimpleNamespace
    from psycopg import pq
    from deploy.comparison import measure

    class Stalled:
        delivered = False

        def send_query(self, query):
            pass

        def flush(self):
            return 0

        def is_busy(self):
            return before_result or self.delivered

        def get_result(self):
            assert not self.is_busy()
            self.delivered = True
            return SimpleNamespace(status=pq.ExecStatus.COMMAND_OK)

    monkeypatch.setattr(measure, "QUERY_SECONDS", .01)
    reader, writer = socketpair()
    with reader, writer:
        conn = Stalled()
        conn.socket = reader.fileno()
        with pytest.raises(measure.Disconnect):
            query(conn, "SELECT 1")


def test_promoted_reader_invalidates_cell(monkeypatch):
    from contextlib import nullcontext
    from threading import Event
    from types import SimpleNamespace
    from deploy.comparison import measure

    connected, promoted = Event(), Event()
    monkeypatch.setattr(measure, "connect", lambda dsn: nullcontext())
    monkeypatch.setattr(measure, "setup", lambda *args: None)
    monkeypatch.setattr(measure, "query", lambda *args, **kwargs: SimpleNamespace(ntuples=1))
    monkeypatch.setattr(measure, "sleep", lambda delay: None)

    def worker(dsn, index, *args):
        if index:
            connected.set()
            assert promoted.wait(3)
            # Same socket reports a successful read after becoming primary.
            return [(.8, None, None)], set(), 0
        return [], set(), 0

    def inject(fault):
        assert connected.wait(3)
        promoted.set()
        return 0, 1, {"reader_node": 0, "new_leader": 0}

    monkeypatch.setattr(measure, "worker", worker)
    args = SimpleNamespace(mode="async", readers=1, writers=1, seconds=1, fault="leader")
    with pytest.raises(RuntimeError, match="reader replica promoted, rerun"):
        measure.run(args, None, None, inject)


@pytest.mark.parametrize("extra", [
    [], ["--disposable", "test host=other"],
    ["--disposable", "test", "--fault", "slow"],
    ["--disposable", "test", "--fault", "slow", "--controller", "/missing/driver"],
    ["--disposable", "test", "--fault", "leader", "--controller", "relative"],
    ["--disposable", "test", "--fault", "archive", "--controller", "/test"],
])
def test_placed_requires_explicit_deployment_and_controller(extra):
    from deploy.comparison.placed import options

    with pytest.raises(SystemExit):
        options(["async", "--writers", "1", "--readers", "0", *extra])


@pytest.fixture
def placed_cluster(monkeypatch, tmp_path):
    from deploy.comparison import placed

    monkeypatch.setattr(placed, "sleep", lambda delay: None)
    monkeypatch.setattr(placed.Cluster, "probe", lambda self, node, read=False: (node == 2) != read)

    controller = tmp_path / "fault"
    controller.write_text("#!/bin/sh\nexit 1\n")
    controller.chmod(0o700)

    def create(fault, mode="vedb"):
        args = placed.options([mode, "--disposable", "bench", "--writers", "2", "--readers", "1",
                               "--controller", str(controller), "--fault", fault])
        return placed.Cluster(args)

    return create


def test_placed_fences_primary_before_rediscovery(placed_cluster, monkeypatch):
    cluster = placed_cluster("leader")
    assert cluster.primary() == "service=bench-2"
    assert cluster.replica() == "service=bench-1-repl"
    actions = []

    def fence(command, text, timeout):
        actions.append(list(map(str, command)))
        assert timeout == 15
        monkeypatch.setattr(cluster, "probe", lambda node, read=False: (node == 3) != read)
        return ""

    monkeypatch.setattr("subprocess.check_output", fence)
    _, _, observed = cluster.inject("leader")
    assert actions == [[str(cluster.args.controller), "bench", "vedb", "leader", "fence", "2"]]
    assert observed == dict(old_leader=2, new_leader=3, reader_node=1)
    assert cluster.primary() == "service=bench-3"
    assert cluster.replica() == "service=bench-1-repl"
    monkeypatch.setattr(cluster, "probe", lambda *args: True)
    with pytest.raises(RuntimeError, match="multiple primary"):
        cluster.discover((1, 2, 3))


@pytest.mark.parametrize("fault,nodes", [("slow", [3]), ("quorum", [1, 3]), ("archive", [2])])
def test_placed_resumes_after_partial_pause(placed_cluster, monkeypatch, fault, nodes):
    cluster = placed_cluster(fault)
    actions = []

    def control(action, targets):
        actions.append((action, targets))
        if action == "pause":
            raise TimeoutError()

    monkeypatch.setattr(cluster, "control", control)
    with pytest.raises(TimeoutError):
        cluster.inject(fault)
    assert actions == [("pause", nodes), ("resume", nodes)]


def test_placed_archive_recovery(placed_cluster, monkeypatch):
    from deploy.comparison import placed

    cluster = placed_cluster("archive")
    actions = []
    frontier = iter([8, 11])

    def control(action, nodes):
        assert nodes == [2]
        actions.append(action)
        if action == "frontier":
            return next(frontier)

    def run(args, primary, replica, inject):
        _, _, details = inject(args.fault)
        return dict(details, acks_during_injection=2)

    monkeypatch.setattr(placed, "run", run)
    monkeypatch.setattr(cluster, "control", control)
    monkeypatch.setattr(cluster, "applied", iter([8, 10, 11, 11]).__next__)
    assert cluster.measure()["verified_after_resume"] == 11
    assert actions == ["pause", "resume", "frontier", "frontier"]
    with pytest.raises(RuntimeError, match="no commits"):
        cluster.measure()


def test_placed_checks_replication_and_results(placed_cluster, monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from deploy.comparison import placed

    cluster = placed_cluster("slow", "quorum")
    assert cluster.replica() == "service=bench-1"
    monkeypatch.setattr(placed, "connect", lambda dsn: nullcontext())
    states = [b"quorum", b"quorum"]
    monkeypatch.setattr(placed, "query", lambda conn, sql: SimpleNamespace(
        ntuples=2, get_value=lambda i, col: b"on" if sql.startswith("SHOW") else states[i]))
    cluster.check_mode()
    states[1] = b"async"
    with pytest.raises(RuntimeError, match="mode mismatch"):
        cluster.check_mode()
    cell = dict(mode="quorum", seconds=120, writes_s=1, readers=1, reads_s=1,
                lost=[], ack_gap_s=2, fault_end=45)
    assert placed.valid(cell)
    for change in (dict(lost=[1]), dict(reads_s=0), dict(writes_s=0), dict(ack_gap_s=None),
                   dict(acks_after_injection=0)):
        assert not placed.valid(cell | change)
    assert placed.valid(cell | dict(mode="async", lost=[1]))


def test_recovery_requires_an_ack_in_window(monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from deploy.comparison import measure

    monkeypatch.setattr(measure, "connect", lambda dsn: nullcontext())
    monkeypatch.setattr(measure, "setup", lambda *args: None)
    monkeypatch.setattr(measure, "verify", lambda *args: dict(lost=[]))
    monkeypatch.setattr(measure, "sleep", lambda delay: None)
    monkeypatch.setattr(measure, "monotonic", lambda: 10.8)
    samples = [(1, 1, .1), (4, 2, .1), (7, 3, .1), (10.01, 4, .1)]
    monkeypatch.setattr(measure, "worker", lambda *args: (samples, set(range(1, 5)), 0))
    args = SimpleNamespace(mode="vedb", readers=0, writers=1, seconds=10, fault="slow")
    result = measure.run(args, None, None, lambda fault: (14, 17, {}))
    assert result["acks_during_injection"] == result["acks_after_injection"] == 1
    assert result["acknowledged"] == 4


def test_placed_deadlines(placed_cluster, monkeypatch):
    from deploy.comparison import placed

    cluster = placed_cluster("archive")
    monkeypatch.setattr(cluster, "probe", lambda *args: False)
    monkeypatch.setattr(placed, "monotonic", iter([0, 1, 61, 100, 101, 161]).__next__)
    with pytest.raises(RuntimeError, match="did not converge"):
        cluster.discover((1, 2, 3))
    monkeypatch.setattr(placed, "run", lambda *args: dict(
        paused_at=8, resumed_at=10, acks_during_injection=1))
    monkeypatch.setattr(cluster, "control", lambda *args: "9")
    with pytest.raises(RuntimeError, match="failed to catch up"):
        cluster.measure()
