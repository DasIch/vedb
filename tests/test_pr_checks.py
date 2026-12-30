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
        assert args == ("api", "--allow-escape-sequences", "repos/{owner}/{repo}/actions/jobs/20/logs")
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
                                     seeds=["123"], excerpt=["##[error]exit 2"])]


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
    result = checks.diagnostics("error " * 200)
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


def test_incremental_reports_preserve_all_faults_and_metadata(monkeypatch, capsys, tmp_path):
    checks.job_details.cache_clear()
    # Shard 1 still running when shard 0's log becomes available.
    first = run(conclusion="FAILURE") | dict(name="mutations (0)", startedAt="2026-12-30T15:00:00Z")
    second = run("IN_PROGRESS", "") | dict(name="mutations (1)")
    jobs = iter([pr("a" * 40, first, second), pr("a" * 40, first, run())])
    calls = []

    def gh(*args):
        if args[:2] == ("pr", "view"):
            return next(jobs)
        calls.append(args)
        prefix = "2026-12-30T15:01:02.7498409Z "
        return "\n".join(prefix + s for s in (
            "Do not retain this session log",
            "HEGEL_SEED=123 HEGEL_TEST_CASES=100",
            "VEDB_MUTATION_SHARD: 0/8",
            f"VEDB_MUTATION_BASE={'b'*40} VEDB_MUTATION_MERGE={'c'*40}",
            *(f"MISSED   src/core.rs:12:{i}: replace && with || in Core::apply in 6s build + 13s test"
              for i in range(1, 13)),
            "TIMEOUT  src/scan.rs:50:26: delete break in Scan::next in 7s build + 76s test",
            "16 mutants tested in 3m: 12 missed, 2 caught, 1 unviable, 1 timeouts",
        ))

    monkeypatch.setattr(checks, "gh", gh)
    path = tmp_path / "20.json"
    monkeypatch.setattr(checks.time, "sleep", lambda _: path.read_text())
    assert checks.monitor([3], True, directory=tmp_path) == 1
    assert calls == [("api", "--allow-escape-sequences", "repos/{owner}/{repo}/actions/jobs/20/logs")]
    initial, final = [json.loads(line)[0] for line in capsys.readouterr().out.splitlines()]
    assert initial["failed"] == final["failed"]
    item = initial["failed"][0]
    assert item["groups"] == {"src/core.rs Core::apply": {"12": 12}, "src/scan.rs Scan::next": {"50": 1}}
    assert item["replay"] == f"./scripts/mutations replay --report {path}"
    report = json.loads(path.read_text())
    assert "session log" not in path.read_text()
    assert report["first_failure_at"] == "2026-12-30T15:01:02.7498409Z"
    assert report["merge"] == "c" * 40 and report["base"] == "b" * 40
    assert report["seed"] == "123" and report["cases"] == 100 and report["shard"] == "0/8"
    assert report["survivors"][-1] == "src/core.rs:12:12: replace && with || in Core::apply"
    assert report["timeouts"] == ["src/scan.rs:50:26: delete break in Scan::next"]
    assert report["outcomes"] == dict(missed=12, caught=2, unviable=1, timeouts=1)
    checks.annotate(tmp_path, "20", "13", "defect", "Missing progress guard")
    checks.history(tmp_path)
    row = json.loads(capsys.readouterr().out)
    assert row["classifications"] == {"unclassified": 12, "defect": 1}
    assert row["state"] == "FAILURE"
    assert row["run"] == 10 and row["job"] == 20
    assert "survivors" not in row
    with pytest.raises(ValueError):
        checks.annotate(tmp_path, "20", "1", "equivalent", "")
    with pytest.raises(ValueError):
        checks.annotate(tmp_path, "20", "14", "test-gap", "Off by one")


def test_required_matrix_and_missing_jobs(monkeypatch, capsys):
    required = checks.required_jobs()
    assert {"quality", "test", "coverage", "visibility", "mutations (0)"} <= required
    monkeypatch.setattr(checks, "gh", lambda *args: pr("abc", run()))
    assert checks.monitor([3], False, required) == 8
    assert json.loads(capsys.readouterr().out)[0]["missing"] == sorted(required - {"quality"})
    assert checks.monitor([3], False, {"quality"}) == 0
    assert checks.monitor([3], True, required, timeout=0) == 8
    monkeypatch.setattr(checks, "gh", lambda *args: pr("a", run(conclusion="SKIPPED") | {"detailsUrl": ""}))
    assert checks.monitor([3], False, {"quality"}) == 1


def test_collect_successful_shard_and_fallback(monkeypatch, tmp_path):
    checks.job_details.cache_clear()

    def gh(*args):
        if args[0] == "pr":
            return pr("abc", run() | {"name": "mutations (0)"})
        if args[0] == "api":
            raise subprocess.CalledProcessError(1, args)
        assert args == ("run", "view", "--job", "20", "--log")
        prefix = "mutations (0)\tStep\t2026-12-30T15:01:02Z "
        return prefix + "d" * 40 + "\n" + prefix + "1 mutant tested in 3s: 1 caught"

    monkeypatch.setattr(checks, "gh", gh)
    assert checks.monitor([3], False, directory=tmp_path) == 0
    result = json.loads((tmp_path / "20.json").read_text())
    assert result["merge"] == "d" * 40 and result["outcomes"] == {"caught": 1}
    assert result["first_failure_at"] is None


def test_group_function_replacement_with_its_body():
    report = checks.diagnostics(
        "MISSED   src/a.rs:1:2: replace X::f -> u64 with 0 in 6s build + 14s test\n"
        "MISSED   src/a.rs:2:3: replace + with * in X::f\n"
        "TIMEOUT  src/a.rs:5:6: replace - with +"
    )
    summary = checks.mutation_summary(report, Path("report"))
    assert summary["groups"] == {"src/a.rs X::f": {"1": 1, "2": 1}, "src/a.rs constant": {"5": 1}}
    assert "replay" not in summary
