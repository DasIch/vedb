"""Offline checks for worktree diagnostics, scheduling, and build benchmarks."""
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
import os
from pathlib import Path
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
LOCK = ROOT / "scripts/with-resources"


def load(name):
    loader = SourceFileLoader(name, str(ROOT / "scripts" / name))
    module = module_from_spec(spec_from_loader(name, loader))
    loader.exec_module(module)
    return module


def test_container_lock_across_directories(tmp_path):
    env = dict(os.environ, HOME=str(tmp_path))
    env.pop("VEDB_RESOURCES", None)
    # Attempt a second acquisition from a sibling checkout while the first
    # command still holds the descriptor. Strip only the reentrancy marker.
    busy = subprocess.run(
        [LOCK, "container", sys.executable, "-c",
         "import os,sys; os.environ.pop('VEDB_RESOURCES'); os.chdir(sys.argv[1]); "
         "os.execv(sys.argv[2], sys.argv[2:])",
         ROOT, LOCK, "--timeout", "0", "container", "true"],
        env=env, cwd=tmp_path, timeout=5, capture_output=True, text=True)
    assert busy.returncode != 0
    assert "Timed out waiting for container" in busy.stderr
    nested = subprocess.run([LOCK, "--timeout", "0", "container", LOCK, "--timeout", "0",
                             "container", sys.executable, "-c", "raise SystemExit(42)"],
                            env=env, cwd=ROOT, timeout=5)
    assert nested.returncode == 42


@pytest.mark.parametrize(("protoc", "ok"), [("3.21.11", True), ("30.2", False), ("3.0.0", False)])
def test_protoc_override_requires_raft_compatible_version(monkeypatch, protoc, ok):
    doctor = load("doctor")
    monkeypatch.setenv("PROTOC", "/tools/protoc")
    monkeypatch.setattr(doctor, "version",
                        lambda cmd, _: f"libprotoc {protoc}" if cmd == "/tools/protoc" else "")
    assert doctor.protoc_required()
    assert bool(doctor.compatible_protoc()) == ok


def test_doctor_checks_selected_tools_and_fails_closed(monkeypatch, tmp_path):
    doctor = load("doctor")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CONTAINER_ENGINE", "docker")
    monkeypatch.setenv("VEDB_CONTAINER_ENGINE", "podman")
    monkeypatch.setattr(doctor, "protoc_required", lambda: False)
    versions = {
        "initdb": "initdb (PostgreSQL) 18.1", "pg_ctl": "pg_ctl (PostgreSQL) 17.6",
        "psql": "psql (PostgreSQL) 18.1", "podman": "",
    }
    monkeypatch.setattr(doctor, "version", lambda cmd, *args: versions.get(cmd, "OK"))
    failures = {name for name, result, _ in doctor.checks(
        {"visibility", "pressure", "archive", "mutations"}) if not result}
    assert failures == {"pg_ctl 18", "server executable", "podman",
                        f"cargo-mutants {doctor.mutant_version()}"}


def test_bootstrap_is_opt_in_and_worktree_local(monkeypatch, tmp_path):
    doctor = load("doctor")
    monkeypatch.chdir(tmp_path)
    calls = []
    monkeypatch.setattr(doctor, "protoc_required", lambda: False)
    monkeypatch.setattr(doctor, "mutant_installed", lambda: False)
    monkeypatch.setattr(doctor.subprocess, "run", lambda cmd, **kw: calls.append(cmd))
    doctor.bootstrap({"archive"})
    assert not calls
    doctor.bootstrap({"mutations"})
    assert calls == [["./scripts/with-sccache", "cargo", "install", "--locked", "--root", "target/tools",
                       "--version", doctor.mutant_version(), "cargo-mutants"]]


def test_benchmark_rejects_empty_filters_and_excludes_child_counts(monkeypatch, tmp_path):
    bench = load("benchmark-build")
    output = """     Running unittests src/lib.rs (target/lib)
test result: ok. 1 passed
test result: ok. 10 passed
     Running unittests src/main.rs (target/main)
test result: ok. 0 passed
     Running tests/startup.rs (target/startup)
test result: ok. 0 passed
"""
    monkeypatch.setattr(bench.subprocess, "run", lambda *args, **kw:
                        subprocess.CompletedProcess(args, 0, stdout=output))
    assert bench.measure(["test"], tmp_path, {}, tests=True)["passed"] == 10
    output = output.replace("10 passed", "0 passed")
    with pytest.raises(SystemExit, match="Missing test results"):
        bench.measure(["test"], tmp_path, {}, tests=True)


def test_timing_excludes_builds_but_allows_parallel_builds(tmp_path):
    env = dict(os.environ, HOME=str(tmp_path))
    env.pop("VEDB_COMPUTE_SLOT", None)
    for outer, inner, allowed in [("build", "build", True), ("build", "timing", False),
                                  ("timing", "build", False), ("timing", "timing", False)]:
        result = subprocess.run(
            [LOCK, outer, sys.executable, "-c",
             "import os,sys; os.environ.pop('VEDB_COMPUTE_SLOT'); os.execv(sys.argv[1], sys.argv[1:])",
             LOCK, "--timeout", "0", inner, "true"], env=env, timeout=5,
            capture_output=True, text=True)
        if allowed:
            assert result.returncode == 0
        else:
            assert result.returncode != 0 and "Timed out waiting" in result.stderr


def test_cache_honors_wrapper_precedence(tmp_path):
    tool = tmp_path / "sccache"
    tool.write_text("#!/bin/sh\nexit 0\n")
    tool.chmod(0o755)
    env = {k: v for k, v in os.environ.items() if not k.startswith(
        ("CI", "CARGO_", "RUSTC_", "SCCACHE_", "VEDB_"))}
    env.update(HOME=str(tmp_path), PATH=str(tmp_path) + os.pathsep + os.environ["PATH"])

    def wrapper(**extra):
        return subprocess.check_output(
            [ROOT / "scripts/with-sccache", "sh", "-c", 'echo "${RUSTC_WRAPPER-unset}"'],
            env=env | extra, cwd=tmp_path, timeout=5, text=True).strip()

    assert wrapper() == "sccache"
    assert wrapper(VEDB_NO_SCCACHE="1") == "unset"
    assert wrapper(CI="true") == "unset"
    assert wrapper(RUSTC_WRAPPER="") == ""
    assert wrapper(RUSTC_WRAPPER="custom") == "custom"
    (tmp_path / ".cargo").mkdir()
    (tmp_path / ".cargo/config.toml").write_text('[build]\nrustc-wrapper = "custom"\n')
    assert wrapper() == "unset"


def test_detached_checks_keep_logs_across_clients(tmp_path):
    import json
    import shutil

    scripts = tmp_path / "scripts"
    scripts.mkdir()
    verify = shutil.copy(ROOT / "scripts/verify", scripts)
    check = scripts / "check"
    check.write_text("""#!/bin/sh
echo "$@"
for i in $(seq 1 200); do
    if [ -e target/release-job ]; then exit 17; fi
    sleep 0.05
done
exit 1
""")
    check.chmod(0o755)
    (tmp_path / ".gitignore").write_text("/target/\n")
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}

    def run(*cmd, code=0):
        proc = subprocess.run(cmd, cwd=tmp_path, env=env, timeout=15, text=True, capture_output=True)
        assert proc.returncode == code, proc
        return proc.stdout.strip() if not code else proc.stderr + proc.stdout

    run("git", "init", "-q")
    run("git", "add", ".")
    run("git", "-c", "user.email=t@example.org", "-c", "user.name=test",
        "-c", "commit.gpgsign=false", "commit", "-qm", "test")
    job = run(verify, "start", "mutations")
    assert job in run(verify, "start", "mutations", code=1)
    assert json.loads(run(verify, "status", job, code=8))["state"] == "running"
    assert json.loads(run(verify, "wait", job, "--timeout", "0", code=8))["state"] == "running"
    other = run(verify, "start", "--slot", "experiment", "mutations")
    (tmp_path / "change").write_text("new inputs")
    (tmp_path / "target/release-job").touch()
    for ident, expected in [(job, "mutations"), (other, "mutations --slot experiment")]:
        result = json.loads(run(verify, "wait", ident, code=17))
        assert result["changed"] and result["state"] == "finished"
        assert Path(result["log"]).read_text().strip() == expected
        assert json.loads(run(verify, "status", ident, code=17)) == result
    assert "slot" in run(verify, "start", "--slot", "../escape", "mutations", code=1)


def test_shared_baseline_and_publication(tmp_path):
    import json
    import shutil
    import time

    scripts = tmp_path / "scripts"
    scripts.mkdir()
    shutil.copy(ROOT / "scripts/bounded.py", scripts)
    verify = shutil.copy(ROOT / "scripts/verify", scripts)
    check = scripts / "check"
    check.write_text("""#!/bin/sh
echo "$@" >> target/calls
if [ "$1" = mutation-baseline ]; then
    for i in $(seq 1 400); do
        if [ -e target/go ]; then exit "$(cat target/go)"; fi
        sleep 0.02
    done
    exit 97
fi
if [ "$1" = coverage ]; then
    for i in $(seq 1 400); do
        if grep -q '^mutations --publication' target/calls; then exit 0; fi
        sleep 0.02
    done
    exit 98
fi
exit 0
""")
    check.chmod(0o755)
    (tmp_path / "Cargo.toml").touch()
    (tmp_path / ".gitignore").write_text("/target/\n")
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}

    def run(*cmd, code=0):
        proc = subprocess.run(cmd, cwd=tmp_path, env=env, timeout=20, text=True, capture_output=True)
        assert proc.returncode == code, proc
        return proc.stdout.strip() if not code else proc.stderr + proc.stdout

    run("git", "init", "-q")
    run("git", "add", ".")
    run("git", "-c", "user.email=t@example.org", "-c", "user.name=test",
        "-c", "commit.gpgsign=false", "commit", "-qm", "test")
    run("git", "update-ref", "refs/remotes/origin/main", "HEAD")
    calls = tmp_path / "target/calls"
    gate = tmp_path / "target/go"

    def start_pair(*options):
        gate.unlink(missing_ok=True)
        calls.write_text("")
        one = run(verify, "start", "mutations", *options)
        two = run(verify, "start", "--slot", "second", "mutations", "--group", "src/sql", *options)
        for _ in range(300):
            if calls.read_text():
                return one, two
            time.sleep(0.01)
        pytest.fail("No baseline started")

    calls.parent.mkdir()
    for key in ("VEDB_MUTATION_FILE", "VEDB_MUTATION_SHARD"):
        env[key] = "1"
        assert key in run(verify, "start", "publication", code=1)
        del env[key]
    for job in start_pair("--timeout", "2"):
        assert json.loads(run(verify, "wait", job, code=124))["state"] == "finished"
    assert calls.read_text().splitlines() == ["mutation-baseline"]

    calls.write_text("")
    jobs = [run(verify, "start", "--slot", slot, "mutations", *options)
            for slot, options in [("default", []), ("short", ["--timeout", "30"]),
                                  ("small", ["--memory-mib", "512"])]]
    for _ in range(300):
        if calls.read_text().splitlines().count("mutation-baseline") == 3:
            break
        time.sleep(0.01)
    gate.write_text("0")
    for job in jobs:
        run(verify, "wait", job)
    assert calls.read_text().splitlines().count("mutation-baseline") == 3

    for status in (17, 0):
        jobs = start_pair()
        gate.write_text(str(status))
        for job in jobs:
            result = json.loads(run(verify, "wait", job, code=status))
            assert not result["changed"]
        lines = calls.read_text().splitlines()
        assert lines.count("mutation-baseline") == 1
        assert len(lines) == (1 if status else 3)

    jobs = start_pair()
    (tmp_path / "Cargo.toml").write_text("# newer edit")
    gate.write_text("0")
    for job in jobs:
        assert json.loads(run(verify, "wait", job, code=1))["state"] == "superseded"
    assert calls.read_text().splitlines() == ["mutation-baseline"]

    calls.write_text("")
    job = run(verify, "start", "publication")
    result = json.loads(run(verify, "wait", job))
    assert result["base"] == result["head"]
    assert set(result["children"]) == {"mutations", "coverage"}
    assert sorted(calls.read_text().splitlines()) == [
        "coverage", "mutation-baseline", "mutations --publication --slot publication"]
    env["VEDB_MUTATION_BASE"] = "a" * 40
    env["VEDB_COVERAGE_BASE"] = "b" * 40
    assert "single full merge-base" in run(verify, "start", "publication", code=1)
