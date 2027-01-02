"""Measure one cell on three pre-provisioned disposable members. See README.md."""
from argparse import ArgumentParser
import json
import os
from pathlib import Path
import re
import subprocess
from time import monotonic, sleep

from psycopg import OperationalError

from .measure import Disconnect, connect, query, run


def options(argv=None):
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["vedb", "async", "quorum"])
    parser.add_argument("--disposable", required=True, metavar="SERVICE_PREFIX")
    parser.add_argument("--writers", type=int, required=True)
    parser.add_argument("--readers", type=int, required=True)
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--fault", choices=["baseline", "leader", "slow", "quorum", "archive"],
                        default="baseline")
    parser.add_argument("--controller", type=Path)
    args = parser.parse_args(argv)
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]*", args.disposable):
        parser.error("invalid service prefix")
    if args.writers < 1 or args.readers < 0 or args.seconds < 30:
        parser.error("need writers >= 1, readers >= 0 and seconds >= 30")
    if args.fault == "archive" and args.mode != "vedb":
        parser.error("archive requires VEDB with a dedicated AWS Emulator")
    if args.fault != "baseline" and not (args.controller and args.controller.is_absolute()):
        parser.error("faults require an absolute --controller path")
    if args.fault != "baseline" and not (
            args.controller.is_file() and os.access(args.controller, os.X_OK)):
        parser.error("controller must be executable")
    return args


class Cluster:
    def __init__(self, args):
        self.args = args
        self.leader, self.followers = self.discover((1, 2, 3))

    def endpoint(self, node, read=False):
        suffix = "-repl" if read and self.args.mode == "vedb" else ""
        return f"service={self.args.disposable}-{node}{suffix}"

    def primary(self):
        return self.endpoint(self.leader)

    def replica(self):
        return self.endpoint(self.followers[0], True)

    def probe(self, node, read=False):
        try:
            with connect(lambda: self.endpoint(node, read)) as conn:
                if self.args.mode == "vedb":
                    return int(query(conn, "SHOW vedb_applied_index").get_value(0, 0)) >= 0
                role = query(conn, "SELECT pg_is_in_recovery()").get_value(0, 0)
                return role == (b"t" if read else b"f")
        except (Disconnect, OperationalError):
            return False

    def discover(self, nodes):
        deadline = monotonic() + 60
        while monotonic() < deadline:
            leaders = [i for i in nodes if self.probe(i)]
            if len(leaders) > 1:
                raise RuntimeError("multiple primary endpoints")
            followers = [i for i in nodes if i not in leaders]
            if leaders and all(self.probe(i, True) for i in followers):
                return leaders[0], followers
            sleep(.25)
        raise RuntimeError("members did not converge")

    def check_mode(self):
        if self.args.mode == "vedb":
            return
        with connect(self.primary) as conn:
            states = query(conn, "SELECT sync_state FROM pg_stat_replication WHERE state='streaming'")
            expected = b"quorum" if self.args.mode == "quorum" else b"async"
            if [states.get_value(i, 0) for i in range(states.ntuples)] != [expected] * 2:
                raise RuntimeError("replication mode mismatch")
            for setting in ("fsync", "synchronous_commit"):
                if query(conn, f"SHOW {setting}").get_value(0, 0) != b"on":
                    raise RuntimeError(f"expected {setting}=on")

    def control(self, action, nodes):
        args = self.args
        return subprocess.check_output(
            [args.controller, args.disposable, args.mode, args.fault, action, *map(str, nodes)],
            text=True, timeout=15).strip()

    def applied(self):
        with connect(self.primary) as conn:
            return int(query(conn, "SHOW vedb_applied_index").get_value(0, 0))

    def inject(self, fault):
        details = {}
        if fault == "leader":
            old, reader = self.leader, self.followers[0]
            self.control("fence", [old])
            began = monotonic()
            self.leader, self.followers = self.discover(self.followers)
            return began, monotonic(), dict(old_leader=old, reader_node=reader, new_leader=self.leader)

        targets = {"slow": self.followers[-1:], "quorum": self.followers,
                   "archive": [self.leader]}[fault]
        try:
            self.control("pause", targets)
            began = monotonic()
            if fault == "archive":
                details["paused_at"] = self.applied()
            sleep(5)
            if fault == "archive":
                details["resumed_at"] = self.applied()
            ended = monotonic()
        finally:
            # Even a timeout can leave some members paused.
            self.control("resume", targets)
        return began, ended, details

    def measure(self):
        self.check_mode()
        initial = self.leader
        report = run(self.args, self.primary, self.replica, self.inject)
        report.update(initial_leader=initial, deployment=self.args.disposable)
        if self.args.fault == "archive":
            if report["resumed_at"] <= report["paused_at"] or not report["acks_during_injection"]:
                raise RuntimeError("no commits during archive stall")
            deadline = monotonic() + 60
            while monotonic() < deadline:
                frontier = int(self.control("frontier", [self.leader]))
                if frontier >= report["resumed_at"]:
                    report["verified_after_resume"] = frontier
                    break
                sleep(.5)
            else:
                raise RuntimeError("archive failed to catch up")
        return report


def valid(report):
    return (report["writes_s"] > 0 and (not report["readers"] or report["reads_s"] > 0)
            and (report["mode"] == "async" or not report["lost"])
            and report.get("ack_gap_s", 0) is not None
            and report.get("acks_after_injection", 1) > 0)


if __name__ == "__main__":
    result = Cluster(options()).measure()
    print(json.dumps(result), flush=True)
    if not valid(result):
        raise SystemExit(1)
