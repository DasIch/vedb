"""VEDB collation maintenance uses autocommit in both libpq protocols."""

from sessions import run, session


def test_collation_maintenance(targets, extended):
    _, vedb = targets
    with session(vedb) as conn:
        def execute(sql):
            return run(conn, sql, extended)

        assert execute("CREATE TABLE t(k text COLLATE vedb_ascii UNIQUE)") == b"CREATE TABLE"
        assert execute("INSERT INTO t VALUES ('A')") == b"INSERT 0 1"
        for operation in ["UPGRADE", "REVERT", "UPGRADE", "VALIDATE"]:
            sql = f"ALTER TABLE t {operation} COLLATION"
            assert execute("BEGIN") == b"BEGIN"
            assert execute(sql) == b"25001"
            assert execute("ROLLBACK") == b"ROLLBACK"
            assert execute(sql) == b"ALTER TABLE"
            if operation == "UPGRADE":
                assert execute("INSERT INTO t VALUES ('x')") == b"55000"
        assert execute("INSERT INTO t VALUES ('a')") == b"23505"
        assert execute("SELECT * FROM t WHERE k='a'") == b"A"
