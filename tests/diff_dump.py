"""PostgreSQL controls for the logical migration release checks."""
import pytest

from comparison import observe
from logical_dump import execute, isolate, round_trip, tool
from servers import servers
from ssi_watchdog import supervised
from sessions import session


@pytest.mark.parametrize("archive", [False, True], ids=["plain", "custom"])
@pytest.mark.parametrize("contents", ["schema", "data", "full"])
def test_postgres_round_trip(tmp_path, request, monkeypatch, archive, contents):
    if supervised(request):
        return
    isolate(monkeypatch)
    round_trip(tmp_path, "postgres", archive, contents)


def test_psql_restore_input(tmp_path, request, monkeypatch):
    """Check stock psql file loading independently of dump startup and role DDL."""
    if supervised(request):
        return
    isolate(monkeypatch)
    path = tmp_path / "input.sql"
    path.write_text(r"""
        CREATE SCHEMA inventory;
        CREATE TABLE inventory.item (id bigint, payload bytea);
        INSERT INTO inventory.item VALUES (1,'\x00ff27');
        INSERT INTO inventory.item VALUES (2,NULL);
        INSERT INTO inventory.item VALUES (2,NULL);
        INSERT INTO inventory.item VALUES (3,'\x');
    """)

    def restore(target):
        tool("psql", target, "-X", "-v", "ON_ERROR_STOP=1", "--file", path)
        with session(target) as conn:
            return observe(execute(conn, "SELECT * FROM inventory.item ORDER BY id"))

    with servers() as (pg, vedb):
        expected = restore(pg)
        assert expected[-1] == [[b"1", b"\\x00ff27"], [b"2", None],
                                [b"2", None], [b"3", b"\\x"]]
        assert restore(vedb) == expected
