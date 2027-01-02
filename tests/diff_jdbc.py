"""Generate bounded valid and malformed pgJDBC-style catalog projections."""
from hypothesis import example, given, settings, strategies as st
from psycopg import pq

from comparison import observe
from sessions import session


@settings(max_examples=16, deadline=None)
@example(values=[23, 20], desc=True, quoted=False)
@example(values=[-1, 0, 0], desc=False, quoted=True)
@given(values=st.lists(st.integers(-32768, 32767), min_size=2, max_size=6),
       desc=st.booleans(), quoted=st.booleans())
def test_catalog_driver_shapes(shared_targets, values, desc, quoted):
    first = values[0]
    alias = '"x"' if quoted else 'x'
    direction = "desc" if desc else "asc"
    branches = " union all ".join(f"select {n} as x" for n in values)
    cases = [
        (f"select case x when '{first}' then 0 else x end as {alias},"
         f"nullif(x,'{first}') as y from ({branches}) v order by {alias} {direction}, y", None),
        (f"select * from ({branches} union all select {first},1) v", b"42601"),
        (f"select * from ({branches} union all select true) v", b"42804"),
    ]
    with session(shared_targets[0]) as pg, session(shared_targets[1]) as db:
        for sql, state in cases:
            for extended in [False, True]:
                compare(pg, db, sql, state, extended, len(values))


def test_catalog_sort_positions_and_trim(shared_targets, extended):
    source = " from (select 2 as x union all select 1) v order by "
    cases = [
        ("select *" + source + "1 limit 1", None),
        ("select x,0-x as y" + source + "(2) desc limit 1", None),
        ("select x" + source + "0", b"42P10"),
        ("select x" + source + "-1", b"42P10"),
        ("select x" + source + "2", b"42P10"),
        ("select x" + source + "'x'", b"42601"),
        ("select trim(both 'i4' from typname) from pg_type where oid=23", None),
        ("select trim(both 1 from 121) from pg_type where oid=23", b"42883"),
        ("select trim(both 1 from '121') from pg_type where oid=23", b"42883"),
        ("select trim(both '1' from 121) from pg_type where oid=23", b"42883"),
    ]
    with session(shared_targets[0]) as pg, session(shared_targets[1]) as db:
        for sql, state in cases:
            compare(pg, db, sql, state, extended, 1)


def compare(pg, db, sql, state, extended, count):
    results = [c.exec_params(sql.encode(), []) if extended else c.exec_(sql.encode())
               for c in (pg, db)]
    assert all(r.error_field(pq.DiagnosticField.SQLSTATE) == state for r in results), sql
    if state is None:
        assert results[0].ntuples == count
        assert observe(results[0]) == observe(results[1]), sql
