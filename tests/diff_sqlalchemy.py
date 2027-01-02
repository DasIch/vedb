"""Run the stock SQLAlchemy suite with the same PostgreSQL dialect on both databases."""
from collections import Counter
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile

import psycopg
import pytest
import sqlalchemy as sa

from diff_reflection import REPORT, setup, source
from servers import servers


def run(root, target, db, password):
    path = REPORT / f"{db}-suite.json"
    env = dict(os.environ, PYTHONPATH=str(Path(__file__).with_name("reflection").resolve()),
               SUITE_RESULT=str(path))
    port = int(psycopg.conninfo.conninfo_to_dict(target)["port"])
    url = sa.URL.create("postgresql+psycopg", "postgres", password, "127.0.0.1", port, "postgres")
    env["PGPORT"] = str(port)
    cmd = [sys.executable, "-m", "pytest", "--dburi", url.render_as_string(hide_password=False),
           "-p", "suite_results", "--tb=short", "-q", "test"]
    with path.with_suffix(".log").open("w") as log:
        try:
            code = subprocess.run(cmd, cwd=root, env=env, stdout=log,
                                  stderr=subprocess.STDOUT, timeout=3600).returncode
        except subprocess.TimeoutExpired:
            log.write("SQLAlchemy suite timed out after 3600 seconds\n")
            code = 124
    return code, json.loads(path.read_text()) if path.exists() else {}


def test_sqlalchemy(monkeypatch):
    for key in list(os.environ):
        if key.startswith(("PG", "VEDB_", "PYTEST_")):
            monkeypatch.delenv(key)
    REPORT.mkdir(parents=True, exist_ok=True)
    for name in ("pg-suite", "vedb-suite", "suite-comparison", "suite-summary"):
        (REPORT / f"{name}.json").unlink(missing_ok=True)
    outcomes = {}
    for db in ("pg", "vedb"):
        with tempfile.TemporaryDirectory() as tmp:
            root = source(tmp)
            password = secrets.token_hex(16)
            with servers(tcp_password=password) as targets:
                target = targets[db == "vedb"]
                setup(target, db, "suite")
                outcomes[db] = run(root, target, db, password)
    pairs = compare_cases(outcomes["pg"][1], outcomes["vedb"][1])
    (REPORT / "suite-comparison.json").write_text(json.dumps(pairs, indent=2))
    summary = {db: dict(exit_code=code, counts=Counter(cases.values()))
               for db, (code, cases) in outcomes.items()}
    summary["comparison"] = Counter(case["status"] for case in pairs.values())
    (REPORT / "suite-summary.json").write_text(json.dumps(summary, indent=2))
    check(outcomes)


def compare_cases(reference, candidate):
    # A PostgreSQL failure needs independent investigation, even if both
    # databases fail the same test. Preserve both outcomes in the report.
    cases = {}
    for node in sorted(reference.keys() | candidate.keys()):
        pg = reference.get(node, "missing")
        vedb = candidate.get(node, "missing")
        if pg not in ("passed", "skipped", "xfailed"):
            status = "reference-review"
        elif pg == vedb:
            status = "passed" if pg == "passed" else "unclassified-review"
        elif vedb == "passed":
            status = "reference-review"
        else:
            status = "candidate-review"
        cases[node] = {"pg": pg, "vedb": vedb, "status": status}
    return cases


def check(outcomes):
    failures = {db: code for db, (code, cases) in outcomes.items() if code or not cases}
    assert not failures, f"{failures}, see {REPORT}/*-suite.log"
    for _, results in outcomes.values():
        assert set(results.values()) <= {"passed", "skipped", "xfailed"}
    ref, actual = outcomes["pg"][1], outcomes["vedb"][1]
    assert "passed" in ref.values()
    differences = [node for node, case in compare_cases(ref, actual).items()
                   if case["status"].endswith("-review")]
    assert not differences, differences


def test_gate_rejects_incomplete_runs():
    reference = {"one": "passed", "two": "passed"}
    check({"pg": (0, reference), "vedb": (0, reference)})
    for db in ("pg", "vedb"):
        invalid = [(1, reference), (124, {}), (0, {}), (0, {"one": "passed"})]
        states = ["failed", "unexecuted", "skipped", "xfailed"]
        invalid.extend((0, dict(reference, two=state)) for state in states)
        for bad in invalid:
            pair = dict.fromkeys(("pg", "vedb"), (0, reference))
            pair[db] = bad
            with pytest.raises(AssertionError):
                check(pair)


def test_reference_failure_is_not_an_exemption():
    pg = {"both": "failed", "reference": "failed", "missing": "passed", "skip": "skipped"}
    vedb = {"both": "failed", "reference": "passed", "skip": "skipped"}
    cases = compare_cases(pg, vedb)
    assert cases["both"]["status"] == cases["reference"]["status"] == "reference-review"
    assert cases["missing"] == {"pg": "passed", "vedb": "missing", "status": "candidate-review"}
    assert cases["skip"]["status"] == "unclassified-review"


@pytest.mark.parametrize("state", ["skipped", "xfailed"])
def test_shared_exceptions_need_review(state):
    cases = {"one": "passed", "two": state}
    with pytest.raises(AssertionError):
        check(dict.fromkeys(("pg", "vedb"), (0, cases)))
