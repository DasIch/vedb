"""Offline Git fixtures and an end-to-end cargo-mutants smoke test."""
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
loader = SourceFileLoader("mutations", str(ROOT / "scripts/mutations"))
mutations = module_from_spec(spec_from_loader(loader.name, loader))
sys.path.insert(0, str(ROOT / "scripts"))
try:
    loader.exec_module(mutations)
finally:
    sys.path.pop(0)


class Repository(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.env = {k: v for k, v in os.environ.items()
                    if not k.startswith(("GIT_", "VEDB_", "CARGO_", "GITHUB_", "HEGEL_"))}
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.email", "test@example.com")
        self.git("config", "user.name", "test")
        self.git("config", "commit.gpgsign", "false")
        self.write(".gitignore", "/target\n/mutants.out*\n")
        self.write("src/lib.rs", "pub fn a() -> bool { true }\n")
        self.base = self.commit("base")

    def write(self, name, data):
        file = self.root / name
        file.parent.mkdir(exist_ok=True, parents=True)
        file.write_text(data)

    def invoke(self, *args, ok=True, **extra):
        result = subprocess.run(args, cwd=self.root, env=self.env | extra,
                                capture_output=True, text=True, timeout=90)
        if ok:
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        else:
            self.assertNotEqual(result.returncode, 0)
        return result.stdout.strip()

    def git(self, *args):
        return self.invoke("git", *args)

    def commit(self, label):
        self.git("add", ".")
        self.git("commit", "-qm", label)
        return self.git("rev-parse", "HEAD")

    def test_stalled_baseline_interrupts_descendants(self):
        script = """import signal, subprocess, sys, time
signal.signal(signal.SIGINT, lambda *_: None)
proc = subprocess.Popen([sys.executable, "-c", '''
import signal, sys, time
from pathlib import Path
def interrupted(*_):
    Path("interrupted").touch()
    sys.exit(0)
signal.signal(signal.SIGINT, interrupted)
time.sleep(60)
'''])
proc.wait()
"""
        with self.assertRaises(subprocess.TimeoutExpired):
            mutations.bounded.run([sys.executable, "-c", script], cwd=self.root, timeout=1)
        self.assertTrue((self.root / "interrupted").exists())

    def test_merge_parent_is_the_tested_base(self):
        resolve = ROOT / "scripts/pr-base"
        self.invoke(resolve, self.base, ok=False)
        self.git("switch", "-qc", "feature")
        self.write("src/index.rs", "fn index() {}")
        feature = self.commit("feature")
        self.git("switch", "-q", "main")
        self.write("src/join.rs", "fn join() {}")
        main = self.commit("unrelated")
        self.git("merge", "--no-edit", feature)
        self.invoke(resolve, self.base, ok=False)
        self.invoke(resolve, main, ok=False)
        actual = self.invoke(resolve, feature)
        self.assertEqual(actual, main)
        self.assertEqual(self.git("diff", "--name-only", actual), "src/index.rs")

    def test_sample_spreads_across_files(self):
        names = ["src/a.rs:1:2: replace - with +", "src/a.rs:2:2: delete !",
                 "src/b.rs:3:3: delete !"]
        self.assertEqual(mutations.sample(names, 2), names[1:])
        self.assertCountEqual(mutations.sample(names, 6), names)

    def test_matrix_assigns_each_active_shard_once(self):
        for count, active in [(0, 0), (1, 1), (8, 1), (9, 2), (31, 4), (56, 7), (57, 8), (347, 8)]:
            plan = [mutations.plan_shard(count, i, 8) for i in range(8)]
            self.assertEqual([s for s in plan if s], [f"{i}/{active}" for i in range(active)])
            if active < 8:
                self.assertIsNone(plan[0])
        with self.assertRaises(ValueError):
            mutations.plan_shard(10, 8, 8)

    @unittest.skipUnless(shutil.which("cargo-mutants"), "run by the mutation workflow")
    def test_planned_shards_partition_real_candidates_before_cache_restore(self):
        self.write("Cargo.toml", '[package]\nname="sample"\nversion="0.1.0"\nedition="2021"\n')
        self.write("src/main.rs", "fn main() {}\n")
        self.write("tests/startup.rs", "#[test] fn starts() {}\n")
        self.invoke("cargo", "generate-lockfile", "--offline")
        shutil.copytree(ROOT / "scripts", self.root / "scripts", ignore=shutil.ignore_patterns("__pycache__"))
        self.write("src/lib.rs", "".join(f"pub fn a{i}() -> bool {{ true }}\n" for i in range(17)))
        self.commit("17 candidates")
        output = self.root / "outputs"
        self.env.update(CI="true", GITHUB_ACTIONS="true", GITHUB_OUTPUT=str(output),
                        VEDB_MUTATION_BASE=self.base, CARGO_HOME=str(self.root / "empty"),
                        CARGO_NET_OFFLINE="true")
        runner = "./scripts/mutations"
        def inventory(shard):
            lines = self.invoke(runner, "--list", VEDB_MUTATION_SHARD=shard).splitlines()
            return [line for line in lines if line.startswith("src/")]
        all_names = inventory("")
        self.assertEqual(len(all_names), 17)
        selected = []
        for index in range(4):
            self.invoke(runner, "--plan-shard", str(index), "4")
            shard = output.read_text().splitlines()[-1].removeprefix("shard=")
            if shard == "idle":
                report = json.loads((self.root / "mutants.out/report.json").read_text())
                self.assertEqual((report["total"], report["selected"]), (17, []))
            else:
                selected.extend(inventory(shard))
        self.assertEqual(selected, all_names)
        self.invoke(runner, "--plan-shard", "0", "4", VEDB_MUTATION_SHARD="1/2", ok=False)

    def test_archived_faults(self):
        evidence = json.loads((ROOT / "tests/mutations-252.json").read_text())
        self.assertEqual(len(set(evidence["survivors"])), 50)
        self.assertEqual(len(set(evidence["timeouts"])), 3)
        self.assertEqual(evidence["seed"], "52785727126")

    @unittest.skipUnless(shutil.which("cargo-mutants"), "run by the mutation workflow")
    def test_real_focused_and_fallback_runs(self):
        self.write("Cargo.toml", '[package]\nname="sample"\nversion="0.1.0"\nedition="2021"\n')
        self.write("src/main.rs", "fn main() {}\n")
        self.write("tests/startup.rs", "#[test] fn starts() {}\n")
        self.write("src/database/cluster/tests/batched_recovery.rs",
                   "#[test] fn recycling_smoke() {}\n#[test] fn recycled_batches() {}\n")
        self.write("src/lib.rs", """pub mod core { pub mod secondary; }
pub mod database { pub mod cluster { pub mod tests { pub mod batched_recovery; } } }
""")
        self.invoke("cargo", "generate-lockfile", "--offline")
        shutil.copytree(ROOT / "scripts", self.root / "scripts", ignore=shutil.ignore_patterns("__pycache__"))
        base = self.commit("tiny project")
        self.git("update-ref", "refs/remotes/origin/main", base)
        # Entirely untracked production source. Only one of the two mutations
        # can fail the focused test. The other requires the broad fallback.
        file = "src/core/secondary.rs"
        self.write(file, """pub fn a() -> bool { true }
pub fn b() -> bool { true }
#[test] fn secondary_check() { assert!(a()); }
""")
        self.write("tests/startup.rs", "#[test] fn starts() { assert!(sample::core::secondary::b()); }\n")
        check = "./scripts/check", "mutations"
        self.assertIn("Selected 2 of 2", self.invoke(*check))
        out = self.root / "target/mutations/quick"
        report = json.loads((out / "report.json").read_text())
        self.assertEqual(len(report["caught"]), 2)
        logs = "".join(p.read_text() for p in (out / "mutants.out/log").glob("*.log"))
        self.assertEqual(logs.count("VEDB_FOCUS secondary"), 2)
        self.assertEqual(logs.count("VEDB_BROAD_FALLBACK"), 1)
        self.assertIn("Reused", self.invoke(*check))
        self.env.pop("CI", None)
        self.invoke(*check, "--slot", "../escape", ok=False)
        self.assertNotIn("Reused", self.invoke(*check, "--slot", "independent"))
        isolated = self.root / "target/mutations/slots/independent"
        self.assertTrue((isolated / "build").is_dir())
        self.assertEqual(json.loads((isolated / "quick/report.json").read_text())["caught"],
                         report["caught"])
        self.assertEqual(json.loads((out / "report.json").read_text()), report)
        self.assertNotIn("Reused", self.invoke(*check, HEGEL_SEED="91"))
        self.write("tests/startup.rs", "#[test] fn starts() {}\n")
        self.assertIn("MISSED", self.invoke(*check, ok=False, HEGEL_SEED="91"))
        survivor, = (p.read_text() for p in (out / "mutants.out/log").glob("*.log")
                     if "VEDB_STRESS_FALLBACK" in p.read_text())
        for test in ("secondary_check", "recycling_smoke", "recycled_batches"):
            self.assertEqual(survivor.count(f"::{test} ... ok"), 1, survivor)
        self.assertNotIn("changed by", (self.root / file).read_text())
        head = self.commit("survivor")
        missed = json.loads((out / "report.json").read_text())["missed"]
        self.write("job.json", json.dumps(dict(merge=head, seed="91", cases=100,
                                               survivors=missed, timeouts=[])))
        self.write(file, "compile_error!(\"replay must use the recorded revision\");\n")
        replay = "./scripts/mutations", "replay", "--report", "job.json"
        self.assertIn("MISSED", self.invoke(*replay, ok=False))
        self.assertIn("compile_error!", (self.root / file).read_text())
        self.invoke(*replay, "--group", "src/missing", ok=False)


def test_staged_adapter_preserves_stress_fallback(tmp_path):
    """Simulate cargo's exit protocol, including an expensive-test-only failure."""
    adapter = ROOT / "scripts/mutation-cargo"
    recovery = tmp_path / "src/database/cluster/tests/batched_recovery.rs"
    recovery.parent.mkdir(parents=True)
    recovery.write_text("#[test] fn recycling_smoke() {}")
    fake = tmp_path / "cargo"
    fake.write_text("""#!/usr/bin/env python3
import os, sys
with open("calls", "a") as out:
    print(*sys.argv[1:], file=out)
fault = os.environ.get("FAIL_AT")
if fault == "adapter-error" and "--skip" not in sys.argv and "primary_point" in sys.argv:
    sys.exit(101)
if fault in sys.argv and (fault == "--skip" or "--skip" not in sys.argv):
    print("test result: FAILED.")
    sys.exit(101)
""")
    fake.chmod(0o755)
    stress = "database::cluster::tests::batched_recovery::recycled_batches"
    calls = tmp_path / "calls"

    def run(fail_at="", quick=False, extra=()):
        calls.write_text("")
        result = subprocess.run(
            [adapter, "test", "--lib", *extra], cwd=tmp_path, timeout=10,
            env=dict(os.environ, VEDB_REAL_CARGO=str(fake), FAIL_AT=fail_at,
                     VEDB_QUICK_BASELINE=str(int(quick))))
        assert result.returncode == (101 if fail_at and fail_at != "adapter-error" else 0)
        return calls.read_text().splitlines()

    ordinary = f"test --lib -- --skip {stress}"
    final = f"test --lib -- {stress}"
    assert run() == ["test --lib"]
    assert run(quick=True) == [ordinary]
    bind = tmp_path / "src/core/bind.rs"
    bind.parent.mkdir()
    bind.write_text("/* ~ changed by cargo-mutants ~ */")
    assert run(extra=["--no-run"]) == ["test --lib --no-run"]
    focus, = run("primary_point")
    assert "primary_scan_tail" in focus
    remaining = ordinary + "".join(" --skip " + name for name in focus.split()[3:])
    assert run("--skip") == [focus, remaining]
    assert run(stress) == [focus, remaining, final]
    assert run() == [focus, remaining, final]
    assert run("adapter-error") == [focus, ordinary, final]
    for path, pattern in [("core/overflow.rs", "overflow_values::"),
                          ("core/tuple.rs", "overflow_values::"),
                          ("core/new.rs", "core::"), ("sql/new.rs", "sql::")]:
        target = tmp_path / "src" / path
        target.parent.mkdir(exist_ok=True)
        bind.rename(target)
        assert len(run(pattern)) == 1
        target.rename(bind)
    bind.rename(tmp_path / "src/unknown.rs")
    assert run() == [ordinary, final]
    recovery.unlink()
    assert run() == ["test --lib"]


if __name__ == "__main__":
    unittest.main()
