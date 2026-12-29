"""Compare inner equijoins with PostgreSQL 18, including suspended portals."""
import ast
from collections import Counter
from pathlib import Path
import socket
import struct

from psycopg import pq
from diff_typed import observe
from visibility import servers
from wire import packet


def portal(conn, query, name=b"scan"):
    # libpq has no Execute(maxRows) entry point. Use the negotiated socket.
    assert conn.prepare(name, query).status == pq.ExecStatus.COMMAND_OK
    assert conn.exec_(b"begin").command_status == b"BEGIN"
    rows = []
    with socket.fromfd(conn.socket, socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(4)
        with sock.makefile("rb") as stream:
            sock.sendall(packet(b"B", b"p\0" + name + bytes(7)))
            while True:
                sock.sendall(packet(b"E", b"p\0" + struct.pack("!i", 1)) + packet(b"H"))
                while True:
                    tag = stream.read(1)
                    body = stream.read(struct.unpack("!I", stream.read(4))[0] - 4)
                    if tag == b"D":
                        row = []
                        pos = 2
                        for _ in range(struct.unpack_from("!H", body)[0]):
                            size = struct.unpack_from("!i", body, pos)[0]
                            pos += 4
                            row.append(None if size == -1 else body[pos:pos+size])
                            pos += max(size, 0)
                        rows.append(tuple(row))
                    elif tag in (b"s", b"C"):
                        break
                    else:
                        assert tag == b"2", (tag, body)
                if tag == b"C":
                    break
            sock.sendall(packet(b"S"))
            assert stream.read(6) == b"Z\0\0\0\x05T"
    assert conn.exec_(b"rollback").command_status == b"ROLLBACK"
    return rows


def check_col_id_keywords(conn):
    result = conn.exec_(
        b"select word from pg_get_keywords() where catcode in ('R', 'T') order by word collate \"C\""
    )
    assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
    expected = [result.get_value(i, 0).decode() for i in range(result.ntuples)]
    parser = Path(__file__).resolve().parents[1] / "src/sql/typed/parser.rs"
    source = parser.read_text().split("fn col_id(", 1)[1]
    literal = source.split("const RESERVED: &[&str] = &", 1)[1].split(";", 1)[0]
    actual = ast.literal_eval(literal)
    assert actual == sorted(set(actual)), "ColId binary search requires sorted, unique keywords"
    assert actual == expected, {"missing": set(expected) - set(actual),
                                "extra": set(actual) - set(expected)}


def malformed():
    for order in ["a join b", "b inner join a"]:
        for projection, key in [("k", "a.k"), ("z.k", "a.k"),
                                ("a.id", "a.k"), ("a.k", "a.missing")]:
            yield f"select {projection} from {order} on {key}=b.k"
    for prefix in ["", "/* π */ "]:
        for keyword in ["select", "user", "and", "distinct", "is", "null", "order", "group"]:
            yield f"{prefix}select * from a {keyword} join b on {keyword}.k=b.k"
        for keyword in ["left", "inner", "join", "on", "where", "order", "group", "right"]:
            yield f"{prefix}select * from a as {keyword} join b on {keyword}.k=b.k"
            yield f"{prefix}select * from a join b as {keyword} on a.k={keyword}.k"


def run(target, pg):
    conn = pq.PGconn.connect(f"{target} user=postgres dbname=postgres sslmode=disable".encode())
    try:
        assert conn.server_version // 10000 == 18
        if pg:
            check_col_id_keywords(conn)

        def command(sql):
            result = conn.exec_(sql.encode())
            assert result.status == pq.ExecStatus.COMMAND_OK, result.error_message

        for case, (left, right) in enumerate([
            ([], []), ([], [1, 1]), ([1, 1], []),
            ([1, 1, None], [1, 1, None]),
            ([1, 1, 2, None], [1, 1, 2, None]),
            ([1] * 30 + [2, None], [1] * 23 + [3] * 9),
            ([2] * 160, [1, 2]),
        ]):
            for name, keys, ty in [("a", left, "int"), ("b", right, "bigint")]:
                command(f"create table {name}(k {ty},v int)")
                for i, key in enumerate(keys):
                    val = [4, "NULL", 7, 9][i] if case == 4 and name == "b" else i
                    command(f"insert into {name} values({key if key else 'NULL'},{val})")
            if case == 4:
                for size in (3, 5, 8):
                    # The repeated b inputs join through their predecessor.
                    # Only one of the duplicate keys survives the late filter.
                    chain = "a join b on b.k=a.k" + "".join(
                        f" join b t{i} on t{i}.k={'b' if i == 2 else 't'+str(i-1)}.k"
                        for i in range(2, size))
                    query = f"select t{size-1}.v,a.v,b.k from {chain} where b.v=4".encode()
                    result = conn.exec_(query)
                    assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
                    *meta, rows = observe(result)
                    bag = Counter(map(tuple, rows))
                    assert sum(bag.values()) == 2 ** (size - 1)
                    assert Counter(portal(conn, query, f"chain{size}".encode())) == bag
                    yield size, meta, bag
            if case == 0:
                for sql in malformed():
                    result = conn.exec_(sql.encode())
                    assert result.status == pq.ExecStatus.FATAL_ERROR, sql
                    yield (sql, result.error_field(pq.DiagnosticField.SQLSTATE),
                           result.error_field(pq.DiagnosticField.STATEMENT_POSITION))
            for order in ["a inner join b", "b join a"]:
                query = f"select a.k,a.v,b.v from {order} on b.k=a.k".encode()
                for binary in (False, True):
                    result = conn.exec_params(query, [], result_format=1) if binary else conn.exec_(query)
                    assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
                    *meta, rows = observe(result)
                    bag = Counter(map(tuple, rows))
                    if case == 3:
                        assert len(rows) == 4 and all(r[0] is not None for r in rows)
                    if case == 4 and not binary and order.startswith("a"):
                        assert Counter(portal(conn, query)) == bag
                        grouped = b"select a.k,count(*),count(b.v) from a join b on a.k=b.k group by a.k"
                        assert Counter(portal(conn, grouped, b"counts")) == {
                            (b"1", b"4", b"2"): 1, (b"2", b"1", b"1"): 1}
                        assert Counter((k, v) for k, _, v in rows) == {
                            (b"1", b"4"): 2, (b"1", None): 2, (b"2", b"7"): 1}
                    yield case, order, binary, meta, bag
                    grouped = f"select a.k,count(*),count(b.v) from {order} on b.k=a.k group by a.k".encode()
                    counts = conn.exec_params(grouped, [], result_format=int(binary))
                    assert counts.status == pq.ExecStatus.TUPLES_OK, counts.error_message
                    *fields, groups = observe(counts)
                    yield case, order, binary, fields, Counter(map(tuple, groups))
                    if case == 4:
                        for suffix in [b" order by a.k asc limit 2", b" order by a.k asc"]:
                            ordered = grouped + suffix
                            result = conn.exec_params(ordered, [], result_format=int(binary))
                            assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
                            yield order, binary, suffix, observe(result)
                            if not binary:
                                expected = [(b"1", b"4", b"2"), (b"2", b"1", b"1")]
                                assert list(map(tuple, observe(result)[-1])) == expected
                                assert portal(conn, ordered, order.encode() + suffix) == expected
                if not pg:
                    report = conn.exec_(b"explain analyze " + query)
                    lines = [report.get_value(i, 0).decode() for i in range(report.ntuples)]
                    assert len(lines) == 3 and all("estimated rows=" in line for line in lines)
                    assert "expansions=6 " in lines[0]
                    assert lines[0].endswith(f"actual rows={len(rows)}")
                    if len(left) == len(right):
                        assert lines[1].startswith(f"Outer Scan on {order[0]} ")
                    print(case, order, lines)
            command("drop table a")
            command("drop table b")
        command("create table n(k numeric)")
        command("create table i(k bigint)")
        for key in ["1.00", "1.01", "'NaN'", "NULL"]:
            command(f"insert into n values({key})")
        for key in [1, 2, 3, 4]:
            command(f"insert into i values({key})")
        for query in [b"select n.k,i.k,round(n.k) from n join i on n.k=i.k",
                      b"select n.k,i.k,round(n.k) from i join n on i.k=n.k",
                      b"select x.k,y.k from n x join n y on x.k=y.k"]:
            for binary in (False, True):
                result = conn.exec_params(query, [], result_format=int(binary))
                assert result.status == pq.ExecStatus.TUPLES_OK, result.error_message
                *meta, rows = observe(result)
                assert len(rows) == (3 if b"n x" in query else 1)
                yield query, binary, meta, Counter(map(tuple, rows))
        command("set time zone 'Europe/Berlin'")
        command("create table civil(k timestamp)")
        command("create table moments(k timestamptz)")
        for value in ["'2025-10-26 02:30:00'", "NULL"]:
            command(f"insert into civil values({value})")
        for value in ["'2025-10-26 00:30:00+00'", "'2025-10-26 01:30:00+00'"]:
            command(f"insert into moments values({value})")
        for order in ["civil join moments", "moments join civil"]:
            query = f"select civil.k,moments.k from {order} on civil.k=moments.k".encode()
            for binary in (False, True):
                result = conn.exec_params(query, [], result_format=int(binary))
                assert result.ntuples == 1, result.error_message
                yield query, binary, observe(result)
        command("create table items(id bigint generated always as identity, v int)")
        command("create table refs(k int)")
        command("insert into items(v) values(42)")
        command("insert into refs values(1)")
        command("insert into refs values(null)")
        for order in ["items join refs", "refs join items"]:
            query = f"select items.id,items.v from {order} on items.id=refs.k".encode()
            for binary in (False, True):
                result = conn.exec_params(query, [], result_format=int(binary))
                assert result.ntuples == 1, result.error_message
                yield query, binary, observe(result)
        yield "currval", observe(conn.exec_(b"select currval('items_id_seq')"))
    finally:
        conn.finish()


if __name__ == "__main__":
    with servers() as targets:
        for pg, vedb in zip(run(targets[0], True), run(targets[1], False), strict=True):
            assert pg == vedb, (pg, vedb)
