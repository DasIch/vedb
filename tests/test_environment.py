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
    assert calls == [["cargo", "install", "--locked", "--root", "target/tools",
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
