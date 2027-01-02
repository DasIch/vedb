"""Run PostgreSQL 18.7's entire core parallel schedule on disposable databases."""
from hashlib import sha256
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
from urllib.request import urlopen

import psycopg
import pytest

from servers import servers

REPORT = Path("target/pg-regress").resolve()
ARCHIVE = Path("target/upstream/postgresql-18.7.tar.bz2")
DIGEST = "441dfae4280cae3e0425e5f876f80559fb0731c140f1aae22b3e5a54d0411bfd"


def extract_release(tmp):
    ARCHIVE.parent.mkdir(parents=True, exist_ok=True)
    if not ARCHIVE.exists():
        with urlopen(f"https://ftp.postgresql.org/pub/source/v18.7/{ARCHIVE.name}",
                     timeout=60) as response:
            data = response.read(32 * 1024 * 1024)
        assert sha256(data).hexdigest() == DIGEST
        ARCHIVE.write_bytes(data)
    assert sha256(ARCHIVE.read_bytes()).hexdigest() == DIGEST
    with tarfile.open(ARCHIVE) as release:
        release.extractall(tmp, filter="data")
    return Path(tmp) / "postgresql-18.7"


def prepare(tmp):
    root = extract_release(tmp) / "src/test/regress"
    pgxs = Path(subprocess.check_output(["pg_config", "--pgxs"], text=True).strip())
    subprocess.run(["make", "-f", "-", "all"], cwd=root, check=True, text=True,
                   input=f"MODULES = regress\nPGXS := {pgxs}\ninclude $(PGXS)\n")
    return root, pgxs.parents[1] / "test/regress/pg_regress"


def reset_reports(out):
    out.mkdir(parents=True, exist_ok=True)
    for name in ("results.json", "raw-results.json", "schedule.log", "regression.diffs", "regression.out"):
        (out / name).unlink(missing_ok=True)
    for result in (out / "results").glob("*.out"):
        result.unlink()


def run_schedule(cmd, root, out, names, timeout=600):
    pending = json.dumps(dict.fromkeys(names, "unexecuted"), indent=2)
    for name in ("raw-results.json", "results.json"):
        (out / name).write_text(pending)
    with (out / "schedule.log").open("w") as log:
        try:
            return subprocess.run(cmd, cwd=root, stdout=log, stderr=subprocess.STDOUT,
                                  timeout=timeout)
        except subprocess.TimeoutExpired:
            log.write(f"Schedule timed out after {timeout} seconds\n")
            raise


def test_timeout_invalidates_previous_pass(tmp_path):
    reports = [tmp_path / name for name in ("results.json", "raw-results.json")]
    for path in reports:
        path.write_text(json.dumps({"one": "passed"}))
    reset_reports(tmp_path)
    assert not any(path.exists() for path in reports)
    with pytest.raises(subprocess.TimeoutExpired):
        run_schedule([sys.executable, "-c", "import time; time.sleep(10)"],
                     tmp_path, tmp_path, ["one"], timeout=0.1)
    for path in reports:
        assert json.loads(path.read_text()) == {"one": "unexecuted"}


@pytest.mark.parametrize("db", ["pg", "vedb"])
def test_schedule(db, monkeypatch):
    for key in list(os.environ):
        if key.startswith(("PG", "VEDB_")):
            monkeypatch.delenv(key)
    out = REPORT / db
    reset_reports(out)
    with tempfile.TemporaryDirectory() as tmp:
        root, runner = prepare(tmp)
        schedule = root / "parallel_schedule"
        names = [name for line in schedule.read_text().splitlines()
                 if line.startswith("test:") for name in line.split()[1:]]
        assert len(set(names)) == len(names) == 235
        with servers(prepared_transactions=True) as targets:
            target = targets[db == "vedb"]
            with psycopg.connect(target, user="postgres", dbname="postgres", autocommit=True) as conn:
                if db == "pg":
                    assert conn.info.server_version == 180007
                conn.execute("CREATE DATABASE regression")
            address = psycopg.conninfo.conninfo_to_dict(target)
            cmd = [runner, "--use-existing", "--dbname=regression", "--user=postgres",
                   "--host=" + address["host"], "--port=" + address["port"],
                   f"--schedule={schedule}", f"--inputdir={root}", f"--dlpath={root}",
                   f"--outputdir={out}"]
            result = run_schedule(cmd, root, out, names)
            transcript = (out / "schedule.log").read_text()
            rows = re.findall(r"^(not ok|ok) +[0-9]+ +[+-] +(\S+)", transcript, re.M)
            outcomes = dict.fromkeys(names, "unexecuted")
            for outcome, name in rows:
                assert outcomes[name] == "unexecuted", name
                outcomes[name] = "passed" if outcome == "ok" else "failed"
            (out / "raw-results.json").write_text(json.dumps(outcomes, indent=2))
            for name in names:
                path = out / "results" / f"{name}.out"
                if outcomes[name] == "passed":
                    outcomes[name] = execution_status(path.read_bytes() if path.exists() else b"")
            (out / "results.json").write_text(json.dumps(outcomes, indent=2))
            assert result.returncode == 0, transcript[-1200:]
            assert set(outcomes.values()) == {"passed"}
            assert not re.search(r"#\s*(SKIP|TODO)\b", transcript, re.I)


def execution_status(transcript):
    # pg_regress accepts alternate expected output for a fixture that quits
    # before its assertions. Require review of each environment-specific exit.
    if not transcript.strip():
        return "unexecuted"
    if transcript.rstrip().splitlines()[-1].strip() in (b"\\quit", b"\\q"):
        return "early-exit"
    return "passed"


def test_execution_status():
    assert execution_status(b"") == "unexecuted"
    assert execution_status(b"\\if :skip_test\n\\quit\n") == "early-exit"
    assert execution_status(b"\\if :skip_test\n\\quit\n\\endif\nSELECT 1;") == "passed"
