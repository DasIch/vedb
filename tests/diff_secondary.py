"""Cross-check suspended range and heap scans during a relocating key change."""
import pytest

from sessions import run, session, suspended_column


@pytest.mark.parametrize("outcome", ["COMMIT", "ROLLBACK"])
@pytest.mark.parametrize("range_filter", [b"k>=46", b"46<=k"])
def test_secondary_key_change(targets, outcome, range_filter):
    indexed = b"SELECT id FROM t WHERE " + range_filter
    heap = b"SELECT id FROM t WHERE k+0>=46"
    original = list(range(92, 96))
    for target in targets:
        with session(target) as a, session(target) as b, session(target) as writer:
            assert run(writer, "CREATE TABLE t(k int,id int,v text)") == b"CREATE TABLE"
            for i in range(96):
                assert run(writer, f"INSERT INTO t VALUES ({i // 2},{i},'a')") == b"INSERT 0 1"
            with suspended_column(a, indexed) as keys, suspended_column(b, heap) as rows:
                # The first row can differ between plans. Move an unread
                # duplicate into an existing key on a new version page.
                unread = next(i for i in original if str(i).encode() not in keys + rows)
                assert run(writer, "BEGIN") == b"BEGIN"
                change = f"UPDATE t SET k=9,v='{'x' * 3000}' WHERE id={unread}"
                assert run(writer, change) == b"UPDATE 1"
                assert run(writer, outcome) == outcome.encode()
            assert sorted(map(int, keys)) == sorted(map(int, rows)) == original
            moved = [unread] if outcome == "COMMIT" else []
            for conn, expr in [(a, "k"), (b, "k+0")]:
                for predicate, expected in [
                    (">=46", [i for i in original if i not in moved]),
                    ("=9", [18, 19] + moved),
                ]:
                    result = conn.exec_(f"SELECT id FROM t WHERE {expr}{predicate}".encode())
                    assert sorted(int(result.get_value(i, 0)) for i in range(result.ntuples)) == expected
                assert run(conn, "ROLLBACK") == b"ROLLBACK"
