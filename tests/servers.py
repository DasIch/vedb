from contextlib import contextmanager
import os
from pathlib import Path
import socket
import subprocess
import tempfile


@contextmanager
def servers(binary="target/debug/vedb", *, tcp_password=None, prepared_transactions=False):
    with tempfile.TemporaryDirectory() as tmp:
        data = Path(tmp) / "pg"
        host, port = "''", 5432
        auth = ["-A", "trust"]
        if tcp_password:
            # Stock SQLAlchemy reconstructs multi-host URLs from host, port
            # and password. Keep the temporary TCP listener on loopback.
            host = "127.0.0.1"
            with socket.socket() as sock:
                sock.bind((host, 0))
                port = sock.getsockname()[1]
            pwfile = Path(tmp) / "password"
            pwfile.write_text(tcp_password + "\n")
            auth = ["--auth-local=trust", "--auth-host=scram-sha-256", f"--pwfile={pwfile}"]
        subprocess.run(["initdb", "-D", data, *auth, "-U", "postgres",
                        "--no-locale", "-E", "UTF8"], check=True, stdout=subprocess.DEVNULL)
        options = f"-k {tmp} -h {host} -p {port}"
        if tcp_password or prepared_transactions:
            options += " -c max_prepared_transactions=10"
        subprocess.run(["pg_ctl", "-D", data, "-l", Path(tmp) / "log",
                        "-o", options, "-w", "start"], check=True)
        reference = f"host={tmp} port={port}"
        try:
            with subprocess.Popen([binary], stdout=subprocess.PIPE, text=True,
                                  env=dict(os.environ, VEDB_PORT="0", VEDB_DATA_DIR=tmp+"/vedb")) as db:
                try:
                    port = int(db.stdout.readline().split(":")[-1])
                    yield reference, f"host=127.0.0.1 port={port}"
                finally:
                    db.terminate()
        finally:
            subprocess.run(["pg_ctl", "-D", data, "-m", "immediate", "stop"], check=True)
