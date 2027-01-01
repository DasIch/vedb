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
    return json.dumps(dict(url="https://github.com/DasIch/vedb/pull/3", headRefOid=head, mergeable="MERGEABLE", statusCheckRollup=jobs))


def run(status="COMPLETED", conclusion="SUCCESS"):
    return dict(__typename="CheckRun", name="quality", workflowName="CI", status=status, conclusion=conclusion,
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
    def gh(*args, deadline):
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
    monkeypatch.setattr(checks, "gh", lambda *args, deadline: next(responses))
    sleeps = []
    monkeypatch.setattr(checks.time, "sleep", sleeps.append)
    assert checks.monitor([1], True) == 0
    assert sleeps == [30] * 3
    rows = [json.loads(line)[0] for line in capsys.readouterr().out.splitlines()]
    assert rows[0]["awaiting_checks"]
    assert rows[1]["pending"] == ["quality"]
    assert rows[2]["head"] == "b" and rows[2]["passed"] == ["quality"]


def test_errors_preserve_other_results(monkeypatch, capsys):
    def gh(*args, deadline):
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
    monkeypatch.setattr(checks, "gh", lambda *args, deadline: next(responses))
    monkeypatch.setattr(checks.time, "sleep", lambda seconds: None)
    checks.job_details.cache_clear()
    assert checks.monitor([3], True) == 1
    initial, final = [json.loads(line)[0] for line in capsys.readouterr().out.splitlines()]
    assert initial["failed"][0]["log_error"]
    assert final["failed"][0]["excerpt"] == ["error: broken"]


def test_incremental_reports_preserve_all_faults_and_metadata(monkeypatch, capsys, tmp_path):
    checks.job_details.cache_clear()
    # Shard 1 still running when shard 0's log becomes available.
    first = run(conclusion="FAILURE") | dict(name="mutations (0)", workflowName="Mutation testing", startedAt="2026-12-30T15:00:00Z")
    second = run("IN_PROGRESS", "") | dict(name="mutations (1)")
    jobs = iter([pr("a" * 40, first, second), pr("a" * 40, first, run())])
    calls = []

    def gh(*args, deadline):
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
    monkeypatch.setattr(checks, "gh", lambda *args, deadline: pr("abc", run()))
    assert checks.monitor([3], False, required) == 8
    assert json.loads(capsys.readouterr().out)[0]["missing"] == sorted(required - {"quality"})
    assert checks.monitor([3], False, {"quality"}) == 0
    assert checks.monitor([3], True, required, timeout=0) == 8
    monkeypatch.setattr(checks, "gh", lambda *args, deadline: pr("a", run(conclusion="SKIPPED")))
    assert checks.monitor([3], False, {"quality"}) == 1


def test_collect_successful_shard_and_fallback(monkeypatch, tmp_path):
    checks.job_details.cache_clear()

    def gh(*args, deadline):
        if args[0] == "pr":
            return pr("abc", run() | {"name": "mutations (0)", "workflowName": "Mutation testing"})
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


@pytest.mark.parametrize("impostor", [
    dict(__typename="StatusContext", context="quality", state="SUCCESS"),
    run() | {"workflowName": "Other"},
    run() | {"detailsUrl": "https://github.com/Other/vedb/actions/runs/10/job/20"},
    run() | {"name": "mutations (0)"},
])
def test_required_job_identity(monkeypatch, capsys, impostor):
    name = impostor.get("name") or impostor["context"]
    monkeypatch.setattr(checks, "gh", lambda *args, deadline: pr("a", impostor))
    assert checks.monitor([3], False, {name}) == 8
    assert json.loads(capsys.readouterr().out)[0]["missing"] == [name]


def test_global_deadline_covers_fallback_and_other_prs(monkeypatch, capsys):
    checks.job_details.cache_clear()
    now = [0]
    calls = []

    def invoke(args, timeout):
        calls.append((args[0], timeout))
        now[0] += 1
        if args[0] == "pr":
            return pr("abc", run(conclusion="FAILURE"))
        if args[0] == "api":
            raise subprocess.CalledProcessError(1, args)
        raise subprocess.TimeoutExpired(args, timeout)

    monkeypatch.setattr(checks, "invoke", invoke)
    monkeypatch.setattr(checks.time, "monotonic", lambda: now[0])
    assert checks.monitor([3, 4], True, timeout=3) == 1
    assert calls == [("pr", 3), ("api", 2), ("run", 1)]
    completed, stalled = json.loads(capsys.readouterr().out)
    assert completed["failed"][0]["url"] == run()["detailsUrl"]
    assert completed["failed"][0]["log_error"] == "Watch deadline reached"
    assert stalled == {"pr": 4, "deadline_expired": True}


def test_deadline_prevents_another_poll(monkeypatch):
    now = [0]
    calls = []

    def invoke(args, timeout):
        calls.append(timeout)
        return pr("abc", run("QUEUED", ""))

    monkeypatch.setattr(checks, "invoke", invoke)
    monkeypatch.setattr(checks.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(checks.time, "sleep", lambda delay: now.__setitem__(0, now[0] + delay))
    assert checks.monitor([3], True, timeout=4) == 8
    assert calls == [4]


def test_interrupted_trial_and_recurring_location(monkeypatch, tmp_path):
    checks.job_details.cache_clear()
    trial = "src/sql.rs:78:3: replace += with -= in Parser::next"
    progress = json.dumps(dict(state="active", mutation=trial))
    monkeypatch.setattr(checks, "gh", lambda *a, **k:
                        f"VEDB_MUTATION_PROGRESS {progress}\n##[error]The runner has received a shutdown signal.")
    job = run(conclusion="FAILURE") | dict(name="mutations (6)", workflowName="Mutation testing")
    first = checks.details(job, job["name"], 298, "a", tmp_path, 100)
    assert first["infrastructure"] == "runner-interrupted"
    assert first["last_mutation"] == trial and not first["groups"]
    job["detailsUrl"] += "1"
    second = checks.details(job, job["name"], 298, "b", tmp_path, 100)
    assert second["prior_jobs_by_location"] == {"src/sql.rs:78": 1}
    limits = checks.diagnostics("VEDB_MUTATION_PROGRESS " + json.dumps(
        dict(state="memory", mutation=trial)))
    assert limits["limit"] == "memory" and "infrastructure" not in limits


def test_lost_runner_without_log(monkeypatch, tmp_path):
    checks.job_details.cache_clear()

    def gh(*args, deadline):
        if any("/annotations" in a for a in args):
            return "The hosted runner lost communication with the server."
        raise subprocess.CalledProcessError(1, args)

    monkeypatch.setattr(checks, "gh", gh)
    job = run(conclusion="FAILURE") | dict(name="mutations (1)", workflowName="Mutation testing")
    info = checks.details(job, job["name"], 298, "a", tmp_path, 10)
    assert info["infrastructure"] == "runner-interrupted" and info["log_error"]


def test_listener_wakes_on_events_and_handles_unsupported_cli(monkeypatch, tmp_path):
    import os
    fake = tmp_path / "gh"
    fake.write_text("#!/bin/sh\necho \"$@\"\n")
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
    listener = checks.Events()
    try:
        listener.attach("https://github.com/DasIch/vedb/pull/298")
        listener.wait(3)
        listener.wait(3)
        assert not listener.selector.get_map()
        sleeps = []
        monkeypatch.setattr(checks.time, "sleep", sleeps.append)
        listener.wait(7)
        assert sleeps == [7]
    finally:
        listener.close()


@pytest.mark.parametrize("case", ["green", "head", "target", "draft", "red", "pending", "missing",
                                  "skipped", "conflict", "moved", "no-pin", "changed-check", "refused"])
def test_merge_only_verified_pair(monkeypatch, tmp_path, case):
    head, base = "a" * 40, "b" * 40
    required = checks.required_jobs()
    jobs = [run() | dict(name=name, workflowName="Mutation testing" if name.startswith("mutations") else "CI",
                        detailsUrl=f"https://github.com/DasIch/vedb/actions/runs/10/job/{i}")
            for i, name in enumerate(sorted(required))]
    data = json.loads(pr(head, *jobs)) | dict(baseRefName="main", baseRefOid=base, state="OPEN", isDraft=False)
    if case == "head":
        data["headRefOid"] = "c" * 40
    if case == "target":
        data["baseRefOid"] = "c" * 40
    if case == "draft":
        data["isDraft"] = True
    if case == "conflict":
        data["mergeable"] = "CONFLICTING"
    rollup = data["statusCheckRollup"]
    if case == "red":
        rollup[0]["conclusion"] = "FAILURE"
    if case == "pending":
        rollup[0]["status"] = "IN_PROGRESS"
    if case == "missing":
        rollup.pop()
    if case == "skipped":
        rollup[0]["conclusion"] = "SKIPPED"
    writes = []
    views = []

    def gh(*args, deadline):
        if args[:2] == ("pr", "view"):
            if "mergeCommit" in args[-1]:
                return json.dumps(dict(headRefOid=head, state="MERGED", mergeCommit=dict(oid="d"*40)))
            if case == "changed-check" and views:
                rollup[0]["conclusion"] = "FAILURE"
            views.append(1)
            return json.dumps(data)
        if "PUT" in args:
            writes.append(args)
            assert f"sha={head}" in args and "merge_method=squash" in args
            return json.dumps(dict(merged=case != "refused", sha="d"*40))
        if "git/ref/heads/main" in args[1]:
            return "c"*40 if case == "moved" else base
        return "1 mutant tested in 3s: 1 caught"

    monkeypatch.setattr(checks, "gh", gh)
    pin = None if case == "no-pin" else (head, base)
    code = checks.monitor([298], False, required, tmp_path, pin=pin)
    assert (code == 0) == (case in ("green", "no-pin"))
    assert len(writes) == int(case in ("green", "refused"))
    with pytest.raises(ValueError):
        checks.monitor([298], False, {"quality"}, tmp_path, pin=(head, base))
