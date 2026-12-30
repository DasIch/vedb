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
