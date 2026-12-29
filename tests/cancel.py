"""Cancel a backpressured scan through libpq 18, then reuse the transaction owner."""
import select
import signal
import socket
import sys

from psycopg.conninfo import make_conninfo
from psycopg import pq
from servers import servers


def run(target, reference):
    options = dict(user="postgres", dbname="postgres", sslmode="disable")
    if not reference and len(sys.argv) > 2:
        options.update(user="app", password="valid", sslmode="verify-full",
                       channel_binding="require", sslrootcert=sys.argv[2])
    conn = pq.PGconn.connect(make_conninfo(target, **options).encode())
    assert conn.status == pq.ConnStatus.OK, conn.error_message
    assert conn.backend_pid > 0
    assert conn.exec_(b"create table t(v int)").status == pq.ExecStatus.COMMAND_OK
    assert conn.exec_(b"begin").status == pq.ExecStatus.COMMAND_OK
    if reference:
        assert conn.exec_(b"insert into t select generate_series(1,500000)").status == pq.ExecStatus.COMMAND_OK
    else:
        for i in range(4096):
            insert = f"insert into t values({123456789 + i})".encode()
            assert conn.exec_(insert).status == pq.ExecStatus.COMMAND_OK
    with socket.fromfd(conn.socket, socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    assert conn.exec_(b"commit").status == pq.ExecStatus.COMMAND_OK
    assert conn.exec_(b"create table marker(v int)").status == pq.ExecStatus.COMMAND_OK
    # Keep output larger than the socket and TLS buffers even on loopback.
    # Widen the projection without adding input rows or more spill runs.
    columns = b",".join([b"v"] * 16)
    queries = [b"select " + columns + b" from t",
               b"select " + columns + b" from t order by v",
               b"select " + columns + b",count(*) from t group by v"]
    for query, extended in [(q, e) for q in queries for e in (False, True)]:
        assert conn.exec_(b"begin").status == pq.ExecStatus.COMMAND_OK
        assert conn.exec_(b"insert into marker values(1)").status == pq.ExecStatus.COMMAND_OK
        spill = query != queries[0]
        if extended:
            conn.send_query_params(query, [])
        else:
            conn.send_query(query)
        if spill:
            # Wait for the first merged row so cancellation cannot race
            # ahead of run creation, even when RowDescription arrives early.
            conn.set_single_row_mode()
            assert conn.get_result().status == pq.ExecStatus.SINGLE_TUPLE
        else:
            assert select.select([conn.socket], [], [], 10)[0]
        cancel = conn.cancel_conn()
        cancel.blocking()
        cancel.finish()
        result = conn.get_result()
        while spill and result.status == pq.ExecStatus.SINGLE_TUPLE:
            result = conn.get_result()
        assert result.error_field(pq.DiagnosticField.SQLSTATE) == b"57014", (
            query, extended, result.status, result.error_message)
        assert conn.get_result() is None
        assert conn.transaction_status == pq.TransactionStatus.INERROR
        error = conn.exec_(b"select 1")
        assert error.error_field(pq.DiagnosticField.SQLSTATE) == b"25P02"
        assert conn.exec_(b"rollback").status == pq.ExecStatus.COMMAND_OK
        assert conn.exec_(b"select * from marker").ntuples == 0
        assert conn.exec_(b"select 1").get_value(0, 0) == b"1"
    stale = conn.cancel_conn()
    conn.finish()
    stale.blocking()
    stale.finish()


signal.alarm(120)
with servers() as (pg, _):
    run(pg, True)
    run(f"host=127.0.0.1 port={sys.argv[1]}", False)
