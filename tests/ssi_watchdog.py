"""Bound the whole driver, including native libpq and executor shutdown."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import bounded
sys.path.pop(0)


def supervise(args, timeout):
    # Keep socket paths short. pg_ctl detaches PostgreSQL from the child
    # process group, so recover abandoned clusters after forced termination.
    with tempfile.TemporaryDirectory(dir="/tmp") as work:
        env = dict(os.environ, TMPDIR=work, VEDB_SSI_WORKER="1")
        try:
            bounded.run([sys.executable, *args], env=env, timeout=timeout)
        finally:
            for pid in Path(work).glob("*/pg/postmaster.pid"):
                subprocess.run(["pg_ctl", "-D", pid.parent, "-m", "immediate",
                                "-w", "stop"], timeout=10, check=True)


def supervised(request):
    if os.environ.get("VEDB_SSI_WORKER"):
        return False
    supervise(["-m", "pytest", "-q", "-s", "-o", "faulthandler_timeout=90",
               request.node.nodeid], 120)
    return True
