"""PostgreSQL 18 SQL authentication matrix. See docs/client-authentication.md."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import ctypes
import os
from pathlib import Path
import re
import select
import socket
import ssl
import subprocess
import sys
import tempfile
import time

from psycopg import pq
from psycopg.conninfo import make_conninfo
import pytest


@contextmanager
def login(endpoint, **options):
    params = dict(endpoint, **options)
    if "sslcert" in params and params["user"] != endpoint["user"]:
        params.update(credential(Path(params["sslcert"]).parent, params["user"]))
    conn = pq.PGconn.connect(make_conninfo(**params).encode())
    try:
        assert conn.status == pq.ConnStatus.OK, conn.error_message
        assert conn.ssl_in_use and bool(conn.used_password) == ("sslcert" not in params)
        yield conn
    finally:
        conn.finish()


def reject(endpoint, **options):
    # libpq has no PGresult for a startup failure. Request PQERRORS_SQLSTATE
    # before the first poll, using the same library as psycopg[binary].
    assert pq.__impl__ == "binary", "install tests/requirements.txt"
    libpq = ctypes.CDLL(sys.modules[pq.PGconn.__module__].__file__)
    verbosity = libpq.PQsetErrorVerbosity
    verbosity.argtypes = [ctypes.c_void_p, ctypes.c_int]
    conn = pq.PGconn.connect_start(make_conninfo(**dict(endpoint, **options)).encode())
    try:
        verbosity(conn.pgconn_ptr, 3)
        deadline = time.monotonic() + 5
        while True:
            status = conn.connect_poll()
            if status == pq.PollingStatus.FAILED:
                return conn.error_message
            assert status in (pq.PollingStatus.READING, pq.PollingStatus.WRITING), status
            remaining = deadline - time.monotonic()
            assert remaining > 0, "authentication timed out"
            read = [conn.socket] if status == pq.PollingStatus.READING else []
            select.select(read, [] if read else [conn.socket], [], remaining)
    finally:
        conn.finish()


def query(conn, sql):
    conn.send_query(sql)
    deadline = time.monotonic() + 5

    def receive():
        while conn.is_busy():
            remaining = deadline - time.monotonic()
            assert remaining > 0 and select.select([conn.socket], [], [], remaining)[0], sql
            conn.consume_input()
        return conn.get_result()

    result = receive()
    assert result is not None and receive() is None, sql
    return result


def command(conn, sql):
    result = query(conn, sql)
    assert result.status == pq.ExecStatus.COMMAND_OK, result.error_message


@pytest.fixture(scope="module")
def isolated_environment():
    # Keep service files and host overrides away from the bootstrap session.
    with pytest.MonkeyPatch.context() as env:
        for key in list(os.environ):
            if key.startswith("PG"):
                env.delenv(key)
        yield


def client_certificates(root):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=root, capture_output=True, check=True, timeout=15)

    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
            "-subj", "/CN=SQL clients", "-addext", "basicConstraints=critical,CA:TRUE",
            "-keyout", "ca.key", "-out", "ca.crt")
    (root / "extensions").write_text("basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n")
    for name in ("postgres", "reader", "absent", "duplicate", "untrusted"):
        subject = {"duplicate": "/CN=reader/CN=postgres", "untrusted": "/CN=reader"}.get(
            name, f"/CN={name}")
        ca = "other" if name == "untrusted" else "ca"
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", subject,
                "-keyout", f"{name}.key", "-out", "client.csr")
        openssl("x509", "-req", "-in", "client.csr", "-days", "1", "-extfile", "extensions",
                "-CA", f"{ca}.crt", "-CAkey", f"{ca}.key", "-CAcreateserial", "-out", f"{name}.crt")
        (root / f"{name}.key").chmod(0o600)


def credential(root, name):
    return dict(sslcert=str(root / f"{name}.crt"), sslkey=str(root / f"{name}.key"))


@pytest.fixture(scope="module")
def endpoints(isolated_environment, request):
    method = getattr(request, "param", "scram-sha-256")
    with authenticated_servers(method, parent="/tmp", sample=True) as pair:
        yield pair


@contextmanager
def authenticated_servers(method="scram-sha-256", *, parent=None, sample=False):
    """Supervised callers use the watchdog TMPDIR for cleanup after timeouts."""
    binary = Path("target/debug/vedb").resolve()
    with tempfile.TemporaryDirectory(dir=parent) as work:
        root = Path(work)
        for name in ("server", "other"):
            subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                            "-days", "1", "-subj", "/CN=localhost",
                            "-addext", "subjectAltName=IP:127.0.0.1",
                            "-keyout", f"{name}.key", "-out", f"{name}.crt"],
                           cwd=root, capture_output=True, check=True, timeout=15)
        (root / "server.key").chmod(0o600)
        data = root / "pg"
        subprocess.run(["initdb", "-D", data, "-U", "postgres", "-A", "trust",
                        "--no-locale", "-E", "UTF8"], check=True, timeout=30,
                       stdout=subprocess.DEVNULL)
        (data / "pg_hba.conf").write_text(
            "local postgres postgres trust\n"
            f"hostssl all all 127.0.0.1/32 {method}\n"
            "hostnossl all all 127.0.0.1/32 reject\n")
        with socket.create_server(("127.0.0.1", 0)) as sock:
            port = sock.getsockname()[1]
        args = (f"-k {root} -h 127.0.0.1 -p {port} -c ssl=on "
                f"-c ssl_cert_file={root}/server.crt -c ssl_key_file={root}/server.key")
        if method == "cert":
            client_certificates(root)
            args += f" -c ssl_ca_file={root}/ca.crt"
        subprocess.run(["pg_ctl", "-D", data, "-l", root / "log", "-o", args,
                        "-t", "15", "-w", "start"], check=True, timeout=20)
        try:
            admin = pq.PGconn.connect(make_conninfo(
                host=str(root), port=port, user="postgres", dbname="postgres",
                connect_timeout=3).encode())
            try:
                assert admin.host == os.fsencode(root), admin.error_message
                assert admin.server_version // 10000 == 18, admin.error_message
                command(admin, b"ALTER ROLE postgres PASSWORD 'owner-pass'")
                command(admin, b"CREATE ROLE reader LOGIN PASSWORD 'reader-pass'")
                with (root / "roles").open("wb") as roles:
                    roles.write(b"VEDB-SQL-1 0\n")
                    for user, password, number in [(b"postgres", b"owner-pass", b"1"),
                                                   (b"reader", b"reader-pass", b"2")]:
                        secret = admin.encrypt_password(password, user, b"scram-sha-256")
                        roles.write(number + b" " + user + b" " + secret +
                                    (b" admin\n" if user == b"postgres" else b"\n"))
            finally:
                admin.finish()
            env = {k: v for k, v in os.environ.items() if not k.startswith("VEDB_")}
            env.update(VEDB_PORT="0", VEDB_DATA_DIR="vedb", VEDB_SQL_CERT="server.crt",
                       VEDB_SQL_KEY="server.key", VEDB_SQL_AUTH=method, VEDB_SQL_ROLES="roles")
            if method == "cert":
                env["VEDB_SQL_CLIENT_CA"] = "ca.crt"
            with subprocess.Popen([binary], cwd=root, env=env, stdout=subprocess.PIPE) as db:
                try:
                    assert select.select([db.stdout], [], [], 10)[0], "VEDB did not start"
                    vedb = int(os.read(db.stdout.fileno(), 128).split(b":")[-1])
                    common = dict(host="127.0.0.1", hostaddr="127.0.0.1", dbname="postgres",
                                  sslmode="verify-full", sslrootcert=str(root / "server.crt"),
                                  user="reader", password="reader-pass", gssencmode="disable",
                                  connect_timeout=3, require_auth=method,
                                  channel_binding="require" if method == "scram-sha-256" else "prefer")
                    if method == "cert":
                        common.update(credential(root, "reader"), require_auth="none",
                                      sslcertmode="require")
                    pair = [dict(common, port=p) for p in (port, vedb)]
                    if sample:
                        for endpoint in pair:
                            with login(endpoint, user="postgres", password="owner-pass") as owner:
                                command(owner, b"CREATE TABLE sample(i int)")
                                command(owner, b"INSERT INTO sample VALUES (42)")
                                command(owner, b"GRANT SELECT ON sample TO reader")
                    yield pair
                finally:
                    db.kill()
        finally:
            subprocess.run(["pg_ctl", "-D", data, "-m", "immediate", "-t", "15", "stop"],
                           check=True, timeout=20)


@pytest.mark.parametrize(("endpoints", "binding"), [
    ("cert", "prefer"), ("scram-sha-256", "require"), ("scram-sha-256", "prefer"),
    ("scram-sha-256", "disable"), ("password", "prefer"), ("password", "disable"),
], indirect=["endpoints"])
def test_login(endpoints, binding):
    for endpoint in endpoints:
        with login(endpoint, channel_binding=binding) as client:
            identity = query(client,
                f"SELECT usename FROM pg_stat_activity WHERE pid={client.backend_pid}".encode())
            assert identity.ntuples == 1 and identity.get_value(0, 0) == b"reader"
            rows = query(client, b"SELECT * FROM sample")
            assert rows.ntuples == 1 and rows.get_value(0, 0) == b"42"
            denied = query(client, b"INSERT INTO sample VALUES (7)")
            assert denied.error_field(pq.DiagnosticField.SQLSTATE) == b"42501"


@pytest.mark.parametrize("endpoints", ["scram-sha-256", "password"], indirect=True)
@pytest.mark.parametrize(("options", "states"), [
    pytest.param(dict(password="owner-pass"), [b"28P01"], id="wrong-password"),
    pytest.param(dict(user="absent"), [b"28P01"], id="unknown-role"),
    pytest.param(dict(sslmode="disable", channel_binding="disable"), [b"28000"], id="plaintext"),
    pytest.param(dict(sslmode="disable", channel_binding="require"), [b"28000"], id="binding-without-tls"),
    # Stock libpq retries over plaintext when sslmode=prefer. Neither attempt
    # may succeed, and the second must be rejected before password exchange.
    pytest.param(dict(sslmode="prefer", password="wrong", channel_binding="disable"),
                 [b"28P01", b"28000"], id="plaintext-retry"),
])
def test_server_rejection(endpoints, options, states):
    for endpoint in endpoints:
        error = reject(endpoint, **options)
        assert re.findall(rb":  ([0-9A-Z]{5})$", error, re.MULTILINE) == states, error


@pytest.mark.parametrize("endpoints", ["cert"], indirect=True)
def test_client_cert_rejection(endpoints):
    for endpoint in endpoints:
        root = Path(endpoint["sslcert"]).parent
        for options in [dict(user="postgres"), dict(sslcertmode="disable"),
                        dict(sslmode="disable", sslcertmode="disable")]:
            error = reject(endpoint, **options)
            assert re.findall(rb":  ([0-9A-Z]{5})$", error, re.MULTILINE) == [b"28000"], error
        error = reject(endpoint, user="absent", **credential(root, "absent"))
        assert b"28000" in error, error
        error = reject(endpoint, **credential(root, "untrusted"))
        assert b"SSL" in error, error
        error = reject(endpoint, channel_binding="require")
        assert b"channel binding required" in error, error
        error = reject(endpoint, require_auth="scram-sha-256")
        assert b'authentication method requirement "scram-sha-256" failed' in error, error
    # Reject ambiguous identities even if a provider picks the first CN.
    error = reject(endpoints[1], **credential(root, "duplicate"))
    assert b"28000" in error, error


@pytest.mark.parametrize("endpoints", ["password"], indirect=True)
def test_no_password_fallback(endpoints):
    for endpoint in endpoints:
        error = reject(endpoint, require_auth="scram-sha-256")
        assert b'authentication method requirement "scram-sha-256" failed' in error, error
        error = reject(endpoint, channel_binding="require")
        assert b"channel binding required" in error, error


@pytest.mark.parametrize("method", ["password", "md5", "none", "gss", "sspi", "oauth"])
def test_require_auth(endpoints, method):
    for endpoint in endpoints:
        error = reject(endpoint, require_auth=method)
        assert f'authentication method requirement "{method}" failed'.encode() in error, error


@pytest.mark.parametrize("endpoints", ["scram-sha-256", "password"], indirect=True)
@pytest.mark.parametrize("fault", ["wrong-host", "untrusted-root"])
def test_certificate(endpoints, fault):
    for endpoint in endpoints:
        if fault == "wrong-host":
            # Keep the loopback hostaddr and change only the verified identity.
            error = reject(endpoint, host="invalid.example")
            assert b"does not match host name" in error, error
        else:
            other = Path(endpoint["sslrootcert"]).with_name("other.crt")
            error = reject(endpoint, sslrootcert=str(other))
            assert b"certificate verify failed" in error, error


@pytest.mark.parametrize("binding", ["require", "prefer"])
@pytest.mark.parametrize("user", ["reader", "absent"])
def test_binding_mismatch(endpoints, binding, user):
    # Use two verified loopback TLS sessions. Only the leaf certificate
    # differs. Exchange exactly the startup, SASL and error frames.
    root = Path(endpoints[0]["sslrootcert"]).parent
    frontend = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    frontend.load_cert_chain(root / "other.crt", root / "other.key")
    backend = ssl.create_default_context(cafile=str(root / "server.crt"))
    host = "127.0.0.1"

    def read(stream, size):
        data = bytearray()
        while len(data) < size:
            chunk = stream.recv(size - len(data))
            assert chunk, "unexpected EOF during authentication"
            data.extend(chunk)
        return bytes(data)

    def frame(src, dst, tag):
        assert read(src, len(tag)) == tag
        length = read(src, 4)
        size = int.from_bytes(length, "big")
        assert 4 <= size <= 8192
        data = read(src, size - 4)
        dst.sendall(tag + length + data)
        return data

    for endpoint in endpoints:
        with socket.create_server((host, 0)) as listener, ThreadPoolExecutor(1) as pool:
            listener.settimeout(5)
            result = pool.submit(reject, endpoint, user=user, channel_binding=binding,
                                 port=listener.getsockname()[1],
                                 sslrootcert=str(root / "other.crt"))
            raw, _ = listener.accept()
            with raw, socket.create_connection((host, endpoint["port"]), timeout=5) as db:
                raw.settimeout(5)
                request = read(raw, 8)
                assert request == b"\x00\x00\x00\x08\x04\xd2\x16\x2f"
                db.sendall(request)
                assert read(db, 1) == b"S"
                raw.sendall(b"S")
                with frontend.wrap_socket(raw, server_side=True) as client, \
                        backend.wrap_socket(db, server_hostname=host) as server:
                    frame(client, server, b"")
                    frame(server, client, b"R")
                    assert frame(client, server, b"p").startswith(b"SCRAM-SHA-256-PLUS\0")
                    frame(server, client, b"R")
                    frame(client, server, b"p")
                    frame(server, client, b"E")
                    error = result.result(timeout=5)
                    assert re.findall(rb":  ([0-9A-Z]{5})$", error, re.MULTILINE) == [b"28000"], error
