"""Probe the PG18 logical replication catalogs from the consumer login."""
from psycopg import pq

from voters import exchange, execute


PUBLICATION = (
    ("oid", 26), ("pubname", 19), ("pubowner", 26), ("puballtables", 16),
    ("pubinsert", 16), ("pubupdate", 16), ("pubdelete", 16), ("pubtruncate", 16),
    ("pubviaroot", 16), ("pubgencols", 18),
)
SLOT = (
    ("slot_name", 19), ("plugin", 19), ("slot_type", 25), ("datoid", 26),
    ("database", 19), ("temporary", 16), ("active", 16), ("active_pid", 23),
    ("xmin", 28), ("catalog_xmin", 28), ("restart_lsn", 3220),
    ("confirmed_flush_lsn", 3220), ("wal_status", 25), ("safe_wal_size", 20),
    ("two_phase", 16), ("two_phase_at", 3220), ("inactive_since", 1184),
    ("conflicting", 16), ("invalidation_reason", 25), ("failover", 16), ("synced", 16),
)


def fields(result, schema, status):
    assert result.status == status, result.error_message
    actual = [(result.fname(i), result.ftype(i), result.fmod(i)) for i in range(result.nfields)]
    assert actual == [(name.encode(), oid, -1) for name, oid in schema], actual


def probe(conn, relation, schema, key, name):
    invalid = f"SELECT unknown_column FROM {relation}".encode()
    for failure in (execute(conn, invalid), exchange(conn, conn.send_prepare, b"", invalid)):
        assert failure.status == pq.ExecStatus.FATAL_ERROR, failure.status
        assert failure.error_field(pq.DiagnosticField.SQLSTATE) == b"42703", failure.error_message

    columns = ", ".join(column for column, _ in schema)
    sql = f"SELECT {columns} FROM {relation} WHERE {key} = "
    prepared = exchange(conn, conn.send_prepare, b"", (sql + "$1").encode(), [25])
    assert prepared.status == pq.ExecStatus.COMMAND_OK, prepared.error_message
    description = exchange(conn, conn.send_describe_prepared, b"")
    fields(description, schema, pq.ExecStatus.COMMAND_OK)
    assert description.nparams == 1 and description.param_type(0) == 25
    for value, count in (("absent", 0), (name, 1)):
        # Simple queries discard unnamed prepared statements.
        extended = exchange(conn, conn.send_query_prepared, b"", [value.encode()])
        fields(extended, schema, pq.ExecStatus.TUPLES_OK)
        assert extended.ntuples == count
        if not count:
            continue
        row = {column: extended.get_value(0, i) for i, (column, _) in enumerate(schema)}
    if relation == "pg_replication_slots":
        binary = exchange(conn, conn.send_query_prepared, b"", [name.encode()], None, 1)
        fields(binary, schema, pq.ExecStatus.TUPLES_OK)
        assert binary.ntuples == 1
        for i, (column, oid) in enumerate(schema):
            if oid == 3220:
                value = row[column]
                expected = None if value is None else position(value).to_bytes(8, "big")
                actual = binary.get_value(0, i)
                if column == "restart_lsn" and expected is not None:
                    assert len(actual) == 8 and actual >= expected
                else:
                    assert actual == expected
    for value, count in (("absent", 0), (name, 1)):
        simple = execute(conn, (sql + f"'{value}'").encode())
        fields(simple, schema, pq.ExecStatus.TUPLES_OK)
        assert simple.ntuples == count
        if count:
            actual = {column: simple.get_value(0, i) for i, (column, _) in enumerate(schema)}
            # With no pinned inputs VEDB reports the next applied index.
            # Even a catalog read can advance this between statements.
            if row.get("restart_lsn") is not None:
                assert position(actual["restart_lsn"]) >= position(row["restart_lsn"])
                row["restart_lsn"] = actual["restart_lsn"]
            assert row == actual, (row, actual)
    return row


def position(value):
    high, low = value.split(b"/")
    return (int(high, 16) << 32) + int(low, 16)


def reject_lsn_casts(conn):
    for target in ("boolean", "integer"):
        query = f"SELECT restart_lsn::{target} FROM pg_replication_slots".encode()
        result = exchange(conn, conn.send_prepare, b"", query)
        assert result.status == pq.ExecStatus.FATAL_ERROR
        assert result.error_field(pq.DiagnosticField.SQLSTATE) == b"42846", result.error_message


def discover(conn, cluster, slot, *, active=False, expired=False, saved=None):
    reject_lsn_casts(conn)
    pub = probe(conn, "pg_publication", PUBLICATION, "pubname", "vedb_pub")
    assert pub["pubname"] == b"vedb_pub" and pub["pubgencols"] == b"n"
    assert pub["puballtables"] == pub["pubviaroot"] == b"f"
    assert pub["pubinsert"] == pub["pubupdate"] == pub["pubdelete"] == b"t"
    assert pub["pubtruncate"] == (b"f" if cluster else b"t")
    if cluster:
        assert pub["oid"] is pub["pubowner"] is None
    else:
        assert int(pub["oid"]) > 0 and int(pub["pubowner"]) > 0

    row = probe(conn, "pg_replication_slots", SLOT, "slot_name", slot)
    assert row["slot_name"] == slot.encode() and row["database"] == b"postgres"
    assert row["plugin"] == b"pgoutput" and row["slot_type"] == b"logical"
    assert row["active"] == (b"t" if active else b"f"), row
    assert row["temporary"] == row["two_phase"] == row["conflicting"] == b"f"
    assert row["failover"] == row["synced"] == b"f"
    assert row["two_phase_at"] is row["safe_wal_size"] is row["xmin"] is None
    if cluster:
        assert row["datoid"] == b"1"
        assert row["active_pid"] is row["catalog_xmin"] is row["inactive_since"] is None
    else:
        assert int(row["datoid"]) > 0 and int(row["catalog_xmin"]) > 0
        assert (row["active_pid"] is not None) == active
        assert (row["inactive_since"] is None) == active
    if expired:
        assert row["wal_status"] == b"lost"
        assert row["invalidation_reason"] == (b"wal_removed" if cluster else b"idle_timeout")
        if cluster:
            assert row["restart_lsn"] is row["confirmed_flush_lsn"] is None
            return
    else:
        assert row["wal_status"] == b"reserved" and row["invalidation_reason"] is None
    confirmed = position(row["confirmed_flush_lsn"])
    restart = position(row["restart_lsn"])
    if cluster:
        assert restart > confirmed, row
    else:
        assert restart <= confirmed, row
    if saved is not None:
        assert confirmed == saved, (confirmed, saved)
    return confirmed
