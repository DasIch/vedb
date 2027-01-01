"""Loopback smoke test with real voters, peer TLS and SQL Service credentials."""
from contextlib import ExitStack
import json
import select
import socket
import socketserver
import threading
from pathlib import Path
import subprocess

import pytest

import diff_routes as cluster
from kube_history import replay, schedule
from ssi_watchdog import supervised


def sources():
    path = Path(__file__).with_name("fixtures") / "registers.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_validate_schedule():
    for source in sources():
        schedule(source)
        source["events"][2]["sql"] += "; DELETE FROM t"
        with pytest.raises(ValueError, match="unexpected register schedule"):
            schedule(source)


class PeerLink(socketserver.BaseRequestHandler):
    """Forward one encrypted Raft message without terminating peer TLS."""
    def handle(self):
        if self.server.nodes & self.server.isolated:
            return
        try:
            with socket.create_connection(self.server.target, timeout=1) as peer:
                self.request.settimeout(1)
                endpoints = {peer: self.request, self.request: peer}
                while not self.server.nodes & self.server.isolated:
                    ready, _, _ = select.select(list(endpoints), [], [], 1)
                    if not ready:
                        return
                    for src in ready:
                        data = src.recv(65536)
                        if not data:
                            return
                        endpoints[src].sendall(data)
        except OSError:
            return  # Voters can reconnect or still be starting.


def links(stack, isolated):
    proxies = {}
    for src in cluster.NAMES:
        for dst in cluster.NAMES:
            if src == dst:
                proxies[src, dst] = cluster.ports[dst, 5600]
                continue
            server = stack.enter_context(socketserver.TCPServer(("127.0.0.1", 0), PeerLink))
            server.nodes = {src, dst}
            server.target = ("127.0.0.1", cluster.ports[dst, 5600])
            server.isolated = isolated
            proxies[src, dst] = server.server_address[1]
            threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True).start()
            stack.callback(server.shutdown)
    return proxies


@pytest.mark.parametrize("event", ["transfer", "restart", "kill", "partition"])
def test_service_replay(request, tmp_path, monkeypatch, event):
    if supervised(request):
        return

    isolated = set()

    def connection(replica):
        leader = cluster.wait(cluster.ready)
        if replica:
            name = next(n for n in cluster.NAMES if n != leader)
            return cluster.connect(name, cluster.REPLICA)
        return cluster.connect(leader, cluster.PRIMARY)

    def inject(fault):
        leader = cluster.wait(cluster.ready)
        if fault == "transfer":
            member = cluster.NAMES.index(leader) + 1
            target = member % 3 + 1
            subprocess.run([cluster.BINARY, "transfer-leadership", f"member-{member}",
                            str(target)], timeout=8, check=True)
            cluster.wait(lambda: cluster.ready() == cluster.NAMES[target - 1])
        elif fault == "partition":
            isolated.add(leader)
            try:
                cluster.wait(lambda: any(cluster.check(name, cluster.PRIMARY)
                                         for name in cluster.NAMES if name != leader))
            finally:
                isolated.clear()
            cluster.wait(cluster.ready)
        elif fault == "kill":
            voter = cluster.voters[cluster.NAMES.index(leader)]
            voter.kill()
            voter.wait(timeout=5)
            cluster.wait(lambda: any(cluster.check(name, cluster.PRIMARY)
                                     for name in cluster.NAMES if name != leader))
            cluster.start([1, 2, 3], restart=leader)
            cluster.wait(cluster.ready)
        else:
            cluster.stop()
            cluster.start([1, 2, 3])
            cluster.wait(cluster.ready)
        return leader

    def exercise():
        with ExitStack() as stack:
            proxies = links(stack, isolated) if event == "partition" else None
            cluster.start([1, 2, 3], bootstrap=True, proxies=proxies)
            log = stack.enter_context((cluster.ROOT / f"target/service-{event}.jsonl").open("w"))
            for i, source in enumerate(sources()):
                result = {}
                replay(source, event, f"case{i}", connection, inject, result)
                print(json.dumps(result), file=log)

    cluster.run_cluster(tmp_path, monkeypatch, exercise)


def test_minimize_observation():
    from history import check, Violation
    from kube_history import minimize

    source = sources()[0]
    source["events"][-2]["rows"] = [999]
    reduced = minimize(source)
    assert len(reduced["events"]) < len(source["events"])
    with pytest.raises(Violation):
        check(reduced)


@pytest.mark.parametrize("fault", ["kill", "partition", "restart", "transfer"])
def test_fault_scope(fault):
    from kube_faults import Drill, NAMES

    class Fake(Drill):
        injected = False
        deleted = False

        def routes(self):
            def pod(name):
                leader = NAMES[int(self.injected)]
                role = "primary" if name == leader else "replica"
                return {"metadata": {"labels": {"vedb.org/route": role},
                                     "uid": str(self.injected and name == NAMES[0])},
                        "status": {"containerStatuses": [{"name": "vedb", "restartCount": int(self.injected)}]}}
            return {name: pod(name) for name in NAMES}

        def kubectl(self, *args, data=None):
            if args[0] == "create":
                spec = json.loads(data)["spec"]
                assert spec["selector"]["pods"] == {"sandbox": ["vedb-0"]}
                if fault == "partition":
                    assert spec["target"]["selector"]["pods"] == {"sandbox": ["vedb-1", "vedb-2"]}
                else:
                    assert spec["containerNames"] == ["vedb"]
                return "chaos/name"
            if args[0] == "delete" and args[1] == "chaos/name":
                self.deleted = True
                return
            if fault == "transfer":
                assert args == ("exec", "vedb-0", "--", "vedb", "transfer-leadership", "/data/db", "2")
            elif fault == "restart":
                assert args[:3] == ("delete", "pod", "vedb-0")
            else:
                assert args[:3] == ("wait", "--for=condition=AllInjected", "chaos/name")
            self.injected = True

    drill = Fake("sandbox")
    assert drill(fault) == {"old": "vedb-0", "new": "vedb-1"}
    assert drill.deleted == (fault in ("partition", "kill"))


def test_numeric_sqlstate_is_not_a_replay_barrier():
    from unittest.mock import Mock
    from psycopg import pq
    from kube_history import applied_index, connection

    failed = Mock(status=pq.ConnStatus.OK)
    failed.exec_.return_value.status = pq.ExecStatus.FATAL_ERROR
    failed.exec_.return_value.error_field.return_value = b"53300"
    with pytest.raises(ConnectionError, match="53300"):
        applied_index(failed)
    failed.exec_.assert_called_once_with(b"SHOW vedb_applied_index")

    healthy = Mock(status=pq.ConnStatus.OK)
    result = healthy.exec_.return_value
    result.status = pq.ExecStatus.TUPLES_OK
    result.ntuples = result.nfields = 1
    result.get_value.return_value = b"123"
    with connection(Mock(side_effect=[failed, healthy]), replica=True, barrier=123) as conn:
        assert conn is healthy
        failed.finish.assert_called_once()
    result.ntuples = 2
    with pytest.raises(AssertionError):
        applied_index(healthy)
    result.ntuples = 1
    result.get_value.return_value = None
    with pytest.raises(ValueError):
        applied_index(healthy)


def test_matrix_evidence():
    from copy import deepcopy
    from kube_history import FAULTS, PredicateMismatch, validate_matrix

    matrix = []
    for fault in FAULTS:
        for record in sources():
            level = record["isolation"]
            record.update(simulator_faults=record["faults"], faults=[fault], injection="vedb-0")
            for i, event in enumerate(record["events"]):
                event.update(service="vedb-repl" if i % 26 >= 20 else "vedb", ambiguous=i == 13)
            before = [92, 93, 94, 95]
            record["predicate"] = dict(isolation=level, before=before, wakeup=True,
                                       after=before if level == "REPEATABLE READ" else [92, 93, 95])
            for number in (1, 2):
                for service in ("vedb", "vedb-repl"):
                    for key in ("k", "k+0"):
                        record["predicate"][f"{number}:{service}:{key}>=46"] = [92, 93, 95]
                        record["predicate"][f"{number}:{service}:{key}=9"] = [18, 19, 94]
            matrix.append(record)
    validate_matrix(sources(), matrix)
    with pytest.raises(ValueError, match="missing cells"):
        validate_matrix(sources(), matrix[:-1])
    with pytest.raises(ValueError, match="duplicate"):
        validate_matrix(sources(), matrix + matrix[:1])

    for i in (4, 25, 30):
        bad = deepcopy(matrix)
        events = bad[0]["events"]
        for event in events:
            event["invoke"] *= 2
            event["complete"] *= 2
        events[i]["complete"] = events[i+1]["complete"] + 1
        with pytest.raises(ValueError, match="unexpected statement overlap"):
            validate_matrix(sources(), bad)

    for section, key, value in [("predicate", "3:vedb:k=9", []),
                                ("predicate", "wakeup", False),
                                ("predicate", "after", [92, 93, 94, 95]),
                                ("events", 13, {"ambiguous": False}),
                                ("events", 21, {"service": "vedb"})]:
        bad = deepcopy(matrix)
        if section == "events":
            bad[0][section][key].update(value)
        else:
            bad[0][section][key] = value
        with pytest.raises(AssertionError):
            validate_matrix(sources(), bad)

    label = "1:vedb-repl:k+0>=46"
    matrix[1]["predicate"][label].append(96)
    with pytest.raises(PredicateMismatch) as error:
        validate_matrix(sources(), matrix)
    assert error.value.witness == dict(observation=label, expected=[92, 93, 95],
                                       actual=[92, 93, 95, 96])
