"""Offline regression tests for scripts/pr-checks."""
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
import json
from pathlib import Path
import subprocess

import pytest

loader = SourceFileLoader("checks", str(Path(__file__).resolve().parents[1] / "scripts/pr-checks"))
checks = module_from_spec(spec_from_loader(loader.name, loader))
loader.exec_module(checks)


def pr(head, *jobs):
    return json.dumps(dict(headRefOid=head, mergeable="MERGEABLE", statusCheckRollup=jobs))


def run(status="COMPLETED", conclusion="SUCCESS"):
    return dict(__typename="CheckRun", name="quality", status=status, conclusion=conclusion,
                detailsUrl="https://github.com/DasIch/vedb/actions/runs/10/job/20")


@pytest.mark.parametrize("job,expected", [
    (run("QUEUED", ""), "pending"),
    (run("IN_PROGRESS", ""), "pending"),
    (run(conclusion="SKIPPED"), "passed"),
    (run(conclusion="NEUTRAL"), "passed"),
    (run(conclusion="CANCELLED"), "failed"),
    (run(conclusion="TIMED_OUT"), "failed"),
    (run(conclusion="ACTION_REQUIRED"), "failed"),
    (dict(__typename="StatusContext", state="PENDING"), "pending"),
    (dict(__typename="StatusContext", state="ERROR"), "failed"),
])
def test_classification(job, expected):
    assert checks.classify(job) == expected


def test_batch_failure(monkeypatch, capsys):
    checks.job_details.cache_clear()
    def gh(*args):
        if args[:2] == ("pr", "view"):
            if args[2] == "1":
                return pr("abc", run(), dict(__typename="StatusContext", context="external",
                                              state="PENDING"))
            return pr("def", run(conclusion="FAILURE"))
        assert args == ("run", "view", "--job", "20", "--log-failed")
        prefix = "mutations (1)\tRun ./scripts/mutations\t2026-12-30T01:29:06.7498409Z "
        return "\n".join(prefix + s for s in (
            "HEGEL_SEED: 123", "HEGEL_SEED=123 HEGEL_TEST_CASES=100",
            "MISSED   src/sql.rs:12: replace && with ||",
            "TIMEOUT  src/scan.rs:50: delete break", "##[error]exit 2",
        ))

    monkeypatch.setattr(checks, "gh", gh)
    assert checks.monitor([1, 2], False) == 1
    first, second = json.loads(capsys.readouterr().out)
    assert first == dict(pr=1, head="abc", mergeable="MERGEABLE",
                         pending=["external"], passed=["quality"], failed=[])
    assert second["head"] == "def"
    assert second["failed"] == [dict(name="quality", state="FAILURE", url=run()["detailsUrl"],
                                     seeds=["123"], excerpt=["##[error]exit 2"],
                                     survivors=["src/sql.rs:12: replace && with ||"],
                                     timeouts=["src/scan.rs:50: delete break"])]


def test_watch_tracks_new_heads_and_suppresses_unchanged_output(monkeypatch, capsys):
    responses = iter([pr("a"), pr("a"), pr("a", run("QUEUED", "")), pr("b", run())])
    monkeypatch.setattr(checks, "gh", lambda *args: next(responses))
    sleeps = []
    monkeypatch.setattr(checks.time, "sleep", sleeps.append)
    assert checks.monitor([1], True) == 0
    assert sleeps == [30] * 3
    rows = [json.loads(line)[0] for line in capsys.readouterr().out.splitlines()]
    assert rows[0]["awaiting_checks"]
    assert rows[1]["pending"] == ["quality"]
    assert rows[2]["head"] == "b" and rows[2]["passed"] == ["quality"]


def test_errors_preserve_other_results(monkeypatch, capsys):
    def gh(*args):
        if args[:3] == ("pr", "view", "2"):
            return pr("b", run(conclusion="FAILURE") | {"detailsUrl": run()["detailsUrl"] + "1"})
        raise subprocess.CalledProcessError(1, args, stderr="unavailable")

    monkeypatch.setattr(checks, "gh", gh)
    assert checks.monitor([1, 2], True) == 2
    first, second = json.loads(capsys.readouterr().out)
    assert first == {"pr": 1, "error": "unavailable"}
    assert second["failed"][0]["log_error"]


def test_truncation():
    result = checks.diagnostics("MISSED   a\n" * 11 + "error " * 200)
    assert result["survivors"] == ["a"] * 10
    assert result["survivors_omitted"] == 1
    assert len(result["excerpt"][0]) == 300


def test_watch_retries_missing_logs(monkeypatch, capsys):
    responses = iter([pr("a", run(conclusion="FAILURE"), run("IN_PROGRESS", "")),
                      "", pr("a", run(conclusion="FAILURE"), run()), "error: broken"])
    monkeypatch.setattr(checks, "gh", lambda *args: next(responses))
    monkeypatch.setattr(checks.time, "sleep", lambda seconds: None)
    checks.job_details.cache_clear()
    assert checks.monitor([3], True) == 1
    initial, final = [json.loads(line)[0] for line in capsys.readouterr().out.splitlines()]
    assert initial["failed"][0]["log_error"]
    assert final["failed"][0]["excerpt"] == ["error: broken"]
