"""Compare unordered grouped results and descriptors through libpq."""
import random
import pytest
from collections import Counter

from psycopg import pq
from comparison import observe


def run(target, seed):
    rng = random.Random(seed)
    conn = pq.PGconn.connect(f"{target} user=postgres dbname=postgres sslmode=disable".encode())
    try:
        assert conn.server_version // 10000 == 18

        def submit(query):
            result = conn.exec_(query.encode())
            assert result.status == pq.ExecStatus.COMMAND_OK, (query, result.error_message)

        def compare(query):
            for result in [conn.exec_(query.encode()), conn.exec_params(query.encode(), [], result_format=1)]:
                *metadata, rows = observe(result)
                position = result.error_field(pq.DiagnosticField.STATEMENT_POSITION)
                yield query, metadata, position, Counter(map(tuple, rows))

        submit("create table times(wall timestamp, instant timestamptz)")
        for stamp in ["2024-11-03 01:30-04", "2024-11-03 05:30+00", "2024-11-03 01:30-05"]:
            submit(f"insert into times values(timestamp '{stamp}', timestamptz '{stamp}')")
        for zone in ["America/New_York", "Asia/Kathmandu", "UTC"]:
            submit(f"set time zone '{zone}'")
            for key in ["wall", "instant"]:
                yield from compare(f"select {key}, count(*) from times group by {key}")
        submit("create table amounts(k numeric,v numeric)")
        for k, v in [("1.2", "NULL"), ("1.20", "2.5"), ("'NaN'", "NULL"),
                     ("'NaN'", "3"), ("NULL", "4"), ("-7.03", "0")]:
            submit(f"insert into amounts values({k},{v})")
        yield from compare("select k,count(*),count(v) from amounts group by k")
        submit("create table t(k int,v int)")
        query = "select k, count(*), count(v) from t group by k"
        yield from compare(query)
        for k, v in [(1, 4), (1, "null"), ("null", 7)] * 2:
            submit(f"insert into t values({k},{v})")
        yield from compare(query)
        submit("begin")
        for k in list(range(2, 128)) + [1] * 256:
            submit(f"insert into t values({k},{rng.choice(['null', 1, 2])})")
        submit("commit")
        yield from compare(query)
        # Keys repeated across multiple runs must coalesce, including NULL.
        submit("begin")
        for k in list(range(129, 390)) + [1, 200, "null", 350, 1]:
            submit(f"insert into t values({k},{rng.choice(['null', 1, 2])})")
        submit("commit")
        yield from compare(query)
        yield from compare(query + " order by k desc nulls last limit 140")
        # Compare batch-eligible predicates with equivalent scalar expressions.
        for predicate in ("v is not null", "v + 0 is not null", "k is null",
                          "v > 1 and (k is null or k <= 3)",
                          "v + 0 > 1 and (k is null or k <= 3)",
                          "not (k = 1 or v <> 2)", "not (k + 0 = 1 or v <> 2)"):
            yield from compare(f"select k,count(*),count(v) from t where {predicate} group by k")
            yield from compare(f"select v is null as missing,k,v from t where {predicate}")
        # A filtered-out denominator must never be evaluated.
        yield from compare("select k,10/(v-1) as ratio from t where v <> 1")
        for _ in range(24):
            key = rng.choice(["k", "v"])
            column = rng.choice(["k", "v", "*"])
            predicate = rng.choice(["k is null", "v is not null", "k > 5", "v = 1 or k is null"])
            yield from compare(f"select count({column}) as n,{key} from t where {predicate} group by {key}")
            yield from compare(f"select count(missing{rng.randrange(100)}) from t group by {key}")
        for q in ["select v,count(*) from t group by k", "select k from t group by missing",
                  "select t.v,count(*) from t join amounts a on a.k=t.k group by t.k",
                  "/* π */ select count( from t group by k", "select k from t group by where",
                  "select count(*) from t group by null", "select count(*) from t group by true",
                  "select count( from t group by k", "select count(*) from t group by"]:
            yield from compare(q)
    finally:
        conn.finish()


@pytest.mark.seeds(103)
def test_group(targets, seed):
    streams = [run(t, seed) for t in targets]
    for i, (pg, vedb) in enumerate(zip(*streams, strict=True)):
        assert pg == vedb, f"seed={seed} step={i} PostgreSQL={pg} VEDB={vedb}"
