from contextlib import contextmanager
import os
from pathlib import Path
import subprocess
import tempfile


@contextmanager
def servers(binary="target/debug/vedb"):
    with tempfile.TemporaryDirectory() as tmp:
        data = Path(tmp) / "pg"
        subprocess.run(["initdb", "-D", data, "-A", "trust", "-U", "postgres",
                        "--no-locale", "-E", "UTF8"], check=True, stdout=subprocess.DEVNULL)
        subprocess.run(["pg_ctl", "-D", data, "-l", Path(tmp) / "log",
                        "-o", f"-k {tmp} -h '' -p 5432", "-w", "start"], check=True)
        try:
            with subprocess.Popen([binary], stdout=subprocess.PIPE, text=True,
                                  env=dict(os.environ, VEDB_PORT="0", VEDB_DATA_DIR=tmp+"/vedb")) as db:
                try:
                    port = int(db.stdout.readline().split(":")[-1])
                    yield f"host={tmp} port=5432", f"host=127.0.0.1 port={port}"
                finally:
                    db.terminate()
        finally:
            subprocess.run(["pg_ctl", "-D", data, "-m", "immediate", "stop"], check=True)
