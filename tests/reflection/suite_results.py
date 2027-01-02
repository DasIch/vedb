"""Record collection and all phases without changing upstream test behavior."""
import json
import os
from pathlib import Path

cases = {}


def key(node):
    return node.replace("postgresql+psycopg_18_7", "postgresql+psycopg_18_0")


def pytest_collection_finish(session):
    for item in session.items:
        node = key(item.nodeid)
        assert node not in cases, node
        cases[node] = "unexecuted"


def pytest_runtest_logreport(report):
    node = key(report.nodeid)
    if report.failed or (cases.get(node) != "failed" and (report.skipped or report.when == "call")):
        cases[node] = ("xfailed" if report.skipped and hasattr(report, "wasxfail")
                       else report.outcome)


def pytest_sessionfinish(session, exitstatus):
    Path(os.environ["SUITE_RESULT"]).write_text(json.dumps(cases, indent=2))
