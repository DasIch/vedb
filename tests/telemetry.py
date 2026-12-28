"""Probe the actual OTLP/HTTP wire during a replay pause and a stalled S3 PUT."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
import threading
import time


class Collector(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        data = self.rfile.read(int(self.headers["Content-Length"]))
        with self.server.lock:
            self.server.received.append((self.path, data))
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")


def drill(quorum, env, ports):
    collector = ThreadingHTTPServer(("127.0.0.1", 0), Collector)
    collector.received = []
    collector.lock = threading.Lock()
    threading.Thread(target=collector.serve_forever, daemon=True).start()
    pause = Path("pause-apply")
    stall = Path("stall")
    saved = env.copy()
    env.update(OTEL_EXPORTER_OTLP_ENDPOINT=f"http://127.0.0.1:{collector.server_port}",
               OTEL_SDK_DISABLED="false", VEDB_TEST_PAUSE_APPLY_FILE=str(pause.resolve()))
    Path("observed").mkdir()

    def observations():
        with collector.lock:
            received = list(collector.received)
        for path, data in received:
            assert b"private_numbers" not in data and b"-897234" not in data
            doc = json.loads(data)
            metrics = path == "/v1/metrics"
            group = doc["resourceMetrics" if metrics else "resourceSpans"][0]
            attrs = {a["key"]: a["value"]["stringValue"] for a in group["resource"]["attributes"]}
            assert attrs["vedb.cluster"] == "17" and attrs["vedb.history"] == "60"
            member = int(attrs["vedb.member"])
            if metrics:
                points = group["scopeMetrics"][0]["metrics"]
                yield member, {m["name"]: int(m["gauge"]["dataPoints"][0]["asInt"]) for m in points}, []
            else:
                assert path == "/v1/traces"
                yield member, {}, group["scopeSpans"][0]["spans"]

    def wait(predicate):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if any(predicate(member, m) for member, m, _ in observations() if m):
                return
            time.sleep(0.1)
        raise AssertionError(list(observations())[-6:])

    try:
        with Path("telemetry-errors").open("w") as errors, quorum("observed", "17", "60", True, errors) as client:
            def sql(query):
                return subprocess.check_output(client + ["-c", query], text=True, timeout=10)

            leader = ports.index(client[-1]) + 1
            sql("CREATE TABLE private_numbers(v integer)")
            pause.touch()
            sql("INSERT INTO private_numbers VALUES (-897234)")
            wait(lambda member, m: member != leader and
                 m["vedb.raft.applied"] < m["vedb.raft.committed"] == m.get("vedb.archive.verified"))
            pause.unlink()
            target = int(sql("SHOW vedb_applied_index"))
            wait(lambda member, m: member != leader and m["vedb.raft.applied"] >= target)
            stall.write_text(str(target + 1))
            sql("INSERT INTO private_numbers VALUES (2)")
            wait(lambda member, m: member == leader and
                 m["vedb.raft.applied"] == m["vedb.raft.committed"] > target == m.get("vedb.archive.verified"))
            stall.unlink()
            wait(lambda member, m: member == leader and m.get("vedb.archive.verified", 0) > target)
            spans = [(member, span) for member, _, group in observations() for span in group]
            roots = {(s["traceId"], s["spanId"]) for member, s in spans
                     if member == leader and s["name"] == "vedb.raft.commit"}
            assert any((s["traceId"], s["parentSpanId"]) in roots for member, s in spans
                       if member != leader and s["name"] == "vedb.raft.apply")
            collector.shutdown()
            collector.server_close()
            sql("INSERT INTO private_numbers VALUES (3)")
            for _ in range(60):
                if "vedb.telemetry.dropped=" in Path("telemetry-errors").read_text():
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("no local telemetry loss count")
            sql("INSERT INTO private_numbers VALUES (4)")
            assert sql("SELECT v FROM private_numbers") == "-897234\n2\n3\n4\n"
    finally:
        pause.unlink(missing_ok=True)
        stall.unlink(missing_ok=True)
        Path("attempts").unlink(missing_ok=True)
        env.clear()
        env.update(saved)
        collector.shutdown()
        collector.server_close()
