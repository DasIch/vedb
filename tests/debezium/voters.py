"""Loopback, disposable three-voter cluster for the connector comparison."""
from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import secrets
import select
import socket
import subprocess
import time

from psycopg import pq


BINARY = Path("target/debug/vedb").resolve()


def execute(conn, command, *, terminal=False, timeout=15):
    return exchange(conn, conn.send_query, command, terminal=terminal, timeout=timeout)


def exchange(conn, send, *args, terminal=False, timeout=15):
    """Bound writes and reads, including a peer silent before ReadyForQuery."""
    deadline = time.monotonic() + timeout
    conn.nonblocking = 1
    send(*args)

    def wait(write=False):
        remaining = deadline - time.monotonic()
        readers, writers = ([], [conn.socket]) if write else ([conn.socket], [])
        if remaining <= 0 or not any(select.select(readers, writers, [], remaining)):
            raise TimeoutError(f"libpq timeout on {send.__name__}")

    while conn.flush():
        wait(write=True)

    def receive():
        while conn.is_busy():
            wait()
            conn.consume_input()
        return conn.get_result()

    result = receive()
    assert result is not None, conn.error_message
    # START_REPLICATION replies with COPY BOTH or an error. Read it before
    # any following TLS shutdown can replace a fatal diagnostic with EOF.
    if not terminal:
        assert receive() is None, "unexpected second result"
    return result


class Voters:
    def __init__(self, root, pg, stack):
        self.root = root
        self.password = secrets.token_hex(24)
        self.admin = secrets.token_hex(24)
        self.stack = stack
        self.roles = "VEDB-SQL-1 42\n"
        for i, (user, secret) in enumerate([("postgres", self.admin), ("cdc", self.password)], 1):
            verifier = pg.pgconn.encrypt_password(secret.encode(), user.encode(), b"scram-sha-256")
            self.roles += f"{i} {user} {verifier.decode()}" + (" admin\n" if i == 1 else "")
        (root / "roles").write_text(self.roles + "\n")
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                        "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
                        "-keyout", "sql.key", "-out", "sql.pem"], cwd=root,
                       capture_output=True, check=True)
        with ExitStack() as listeners:
            ports = [listeners.enter_context(socket.create_server(("127.0.0.1", 0))).getsockname()[1]
                     for _ in range(9)]
        self.ports = ports
        env = {k: v for k, v in os.environ.items() if not k.startswith("VEDB_")}
        for i in range(3):
            env.update(VEDB_CLUSTER_ID="42", VEDB_BOOTSTRAP="1", VEDB_NODE_ID=str(i+1),
                       VEDB_DATA_DIR=str(i), VEDB_TRANSFER="1", VEDB_PEERS=",".join(map(str, ports[6:])),
                       VEDB_PORT=str(ports[i]), VEDB_REPLICA_PORT=str(ports[i+3]),
                       VEDB_SQL_CERT="sql.pem", VEDB_SQL_KEY="sql.key", VEDB_SQL_ROLES="roles",
                       VEDB_ACTIVATE_LOGICAL_READER=str(BINARY))
            voter = stack.enter_context(subprocess.Popen([BINARY], cwd=root, env=env))
            stack.callback(voter.kill)
        self.connect(range(3))

    def connect(self, candidates):
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            for i in candidates:
                target = (f"host=127.0.0.1 port={self.ports[i]} password={self.admin} sslmode=verify-full "
                          f"sslrootcert={self.root}/sql.pem channel_binding=require gssencmode=disable "
                          "user=postgres dbname=postgres connect_timeout=3")
                db = pq.PGconn.connect(target.encode())
                if db.status == pq.ConnStatus.OK and execute(db, b"SELECT 1").ntuples == 1:
                    self.db = db
                    self.stack.callback(db.finish)
                    self.leader = i
                    self.port = self.ports[i]
                    return
                db.finish()
            time.sleep(.1)
        raise TimeoutError("no writable primary")

    def execute(self, query):
        result = execute(self.db, query.encode())
        assert result.status in (pq.ExecStatus.COMMAND_OK, pq.ExecStatus.TUPLES_OK), (
            query[:100], result.error_message)
        if result.ntuples:
            return result.get_value(0, 0).decode()

    def publish(self):
        tables = []
        for table in ("cdc_a", "cdc_b"):
            oid = self.execute(f"SELECT oid FROM pg_class WHERE relname='{table}'")
            tables.append(f"{table}={oid}")
        slot = self.execute("SELECT * FROM vedb_create_logical_slot()")
        roles = self.root / "new"
        roles.write_text(f"{self.roles} replication:{slot}:vedb_pub:{','.join(tables)}\n")
        roles.replace(self.root / "roles")
        return slot

    def transfer(self):
        follower = (self.leader + 1) % 3
        subprocess.run([BINARY, "transfer-leadership", str(self.leader), str(follower+1)],
                       cwd=self.root, timeout=15, check=True)
        self.connect([follower])


@contextmanager
def voters(root, pg):
    with ExitStack() as stack:
        yield Voters(root, pg, stack)
