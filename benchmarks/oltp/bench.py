"""One engine and key width per fresh container. Inputs are generated locally."""
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import time
from collections import defaultdict
from contextlib import contextmanager, ExitStack
from math import ceil

CG = Path("/sys/fs/cgroup")


def check(actual, expected):
    if actual != expected:
        raise ValueError(f"{str(actual)[:200]} != {str(expected)[:200]}")


def writes():
    os.sync()
    return sum(int(field[7:]) for field in (CG / "io.stat").read_text().split()
               if field.startswith("wbytes="))


def query(conn, sql):
    if hasattr(conn, "exec_"):
        from psycopg import pq
        result = conn.exec_(sql.encode())
        if result.status not in (pq.ExecStatus.COMMAND_OK, pq.ExecStatus.TUPLES_OK):
            raise RuntimeError(result.error_message)
        return [tuple(result.get_value(i, j).decode() for j in range(result.nfields))
                for i in range(result.ntuples)]
    with conn.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchall() if cursor.description else []


@contextmanager
def database(engine):
    from psycopg import pq

    with ExitStack() as stack:
        def launch(*args, **kwargs):
            proc = stack.enter_context(subprocess.Popen(args, **kwargs))
            stack.callback(proc.terminate)
            return proc

        def pg(dsn):
            c = pq.PGconn.connect(dsn.encode())
            stack.callback(c.finish)
            check(c.status, pq.ConnStatus.OK)
            return c

        if engine == "vedb":
            proc = launch("vedb", env=dict(os.environ, VEDB_PORT="0", VEDB_DATA_DIR="/data/db",
                          VEDB_ACTIVATE_INDEX_READER="/usr/local/bin/vedb",
                          VEDB_CHECKPOINT_ENTRIES="128"), stdout=subprocess.PIPE, text=True)
            port = int(proc.stdout.readline().split(":")[-1])
            dsn = f"host=127.0.0.1 port={port} user=postgres dbname=postgres sslmode=disable"
        elif engine == "pg18":
            subprocess.run(["initdb", "-D", "db", "--no-locale", "-E", "UTF8"],
                           stdout=subprocess.DEVNULL, check=True)
            launch("postgres", "-D", "db", "-k", "/data", "-h", "")
            dsn = "host=/data dbname=postgres"
        else:
            import pymysql
            subprocess.run(["mariadb-install-db", "--datadir=/data/db",
                            "--auth-root-authentication-method=normal"],
                           stdout=subprocess.DEVNULL, check=True)
            launch("mariadbd", "--datadir=/data/db", "--socket=/data/mysql.sock",
                   "--pid-file=/data/pid", "--skip-networking", "--innodb-flush-log-at-trx-commit=1")

        def connect():
            if engine != "innodb":
                return pg(dsn)
            conn = pymysql.connect(unix_socket="/data/mysql.sock", user="root", autocommit=True)
            stack.callback(conn.close)
            query(conn, "USE test")
            return conn

        retry = pymysql.err.OperationalError if engine == "innodb" else ValueError
        for _ in range(200):
            try:
                writer = connect()
                break
            except retry:
                time.sleep(.05)
        else:
            raise TimeoutError(engine)
        yield writer, connect()


class SQL:
    def __init__(self, engine, connections, lane):
        self.engine = engine
        self.previous = {}
        self.writer, self.reader = connections
        self.primary = lane == "primary"
        key = "bigint" if lane == "wide" else "int"
        pk = " PRIMARY KEY"
        # VEDB currently accepts constraints only on the first integer.
        first = pk if self.primary else ""
        second = pk if not self.primary and engine != "vedb" else ""
        suffix = " ENGINE=InnoDB" if engine == "innodb" else ""
        self.do(f"CREATE TABLE t(k {key}{first},id int{second},v text){suffix}")
        if not self.primary and engine != "vedb":
            self.do("CREATE INDEX sk ON t(k)")
        if engine == "pg18":
            check(int(self.do("SHOW server_version_num")[0][0]) // 10000, 18)
            self.do("SET enable_seqscan=off")
            query(self.reader, "SET enable_seqscan=off")

    def do(self, sql):
        return query(self.writer, sql)

    def put(self, row, prev=None, rollback=False):
        k, i, v = row
        if prev is None:
            self.do(f"INSERT INTO t VALUES ({k},{i},'{v}')")
            return
        if rollback:
            self.do("BEGIN")
        key = f"k={k}," if prev[0] != k else ""
        self.do(f"UPDATE t SET {key}v='{v}' WHERE k={prev[0]} AND id={i}")
        if rollback:
            self.do("ROLLBACK")

    def pin(self):
        if self.engine == "innodb":
            query(self.reader, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            query(self.reader, "START TRANSACTION WITH CONSISTENT SNAPSHOT")
        else:
            query(self.reader, "BEGIN ISOLATION LEVEL REPEATABLE READ")

    def release(self):
        query(self.reader, "COMMIT")

    def read(self, lo=None, hi=None, old=False):
        if lo is None:
            predicate = "k+0>=0"
        elif hi is None:
            predicate = f"k={lo}"
        else:
            predicate = f"k>={lo} AND k<{hi}"
        hint = ""
        if self.engine == "innodb" and lo is not None:
            hint = " FORCE INDEX (PRIMARY)" if self.primary else " FORCE INDEX (sk)"
        rows = query(self.reader if old else self.writer,
                     f"SELECT k,id,v FROM t{hint} WHERE {predicate}")
        return [(int(k), int(i), v) for k, i, v in rows]

    def cycle(self):
        if self.engine == "pg18":
            self.do("CHECKPOINT")
        elif self.engine == "innodb":
            self.do("FLUSH TABLES t FOR EXPORT")
            self.do("UNLOCK TABLES")

    def changed_pages(self, paths, size):
        # Count a page at most once per sample interval. Multiple rewrites
        # and identical images make this a lower bound on data file churn.
        changed = 0
        for path in paths:
            image = path.read_bytes()
            previous = self.previous.get(path, b"")
            self.previous[path] = image
            for i in range(0, len(image), size):
                if previous[i:i+size] != image[i:i+size]:
                    changed += size
        return changed

    def retention(self):
        if self.engine == "vedb":
            return dict(field.split("=") for field in self.do("SHOW vedb_heap")[0][0].split())

    def metrics(self):
        if self.engine == "vedb":
            heap = self.retention()
            return dict(index_bytes=Path("db/index.v1").stat().st_size,
                        changed_index_bytes=self.changed_pages([Path("db/index.v1")], 4096),
                        checkpoint=Path("db/checkpoint.v1").stat().st_mtime_ns, heap=heap)
        if self.engine == "pg18":
            self.do("SELECT pg_stat_force_next_flush()")
            n, hot, moved, size = map(int, self.do(
                "SELECT n_tup_upd,n_tup_hot_upd,n_tup_newpage_upd,pg_indexes_size(relid) "
                "FROM pg_stat_user_tables WHERE relname='t'")[0])
            paths = [Path("db") / path for path, in self.do(
                "SELECT pg_relation_filepath(indexrelid) FROM pg_index WHERE indrelid='t'::regclass")]
            return dict(index_bytes=size, updates=n, hot=hot, moved=moved,
                        changed_index_bytes=self.changed_pages(paths, 8192),
                        hot_rate=hot / n if n else None)
        self.do("ANALYZE TABLE t")
        size, clustered = self.do(
            "SELECT index_length,data_length FROM information_schema.tables "
            "WHERE table_schema='test' AND table_name='t'")[0]
        return dict(index_bytes=size, clustered_bytes=clustered)


class Rocks:
    def __init__(self, lane):
        from rocksdict import Options, Rdict, WriteOptions
        self.width = 8 if lane == "wide" else 4
        options = Options(raw_mode=True)
        options.create_if_missing(True)
        self.db = Rdict("db", options)
        self.index = None
        if lane != "primary":
            self.index = self.db.create_column_family("sk", options)
            self.handle = self.db.get_column_family_handle("sk")
        self.opts = WriteOptions()
        self.opts.sync = True

    def put(self, row, prev=None, rollback=False):
        from rocksdict import WriteBatch
        k, i, v = row
        batch = WriteBatch(raw_mode=True)
        pk = i.to_bytes(4, "big")
        key = k.to_bytes(self.width, "big")
        batch.put(pk, key + v.encode())
        if self.index is not None and (prev is None or prev[0] != k):
            if prev is not None:
                batch.delete(prev[0].to_bytes(self.width, "big") + pk, self.handle)
            batch.put(key + pk, b"", self.handle)
        if not rollback:
            self.db.write(batch, self.opts)

    def pin(self):
        self.old = self.db.iter()
        self.old_index = self.index.iter() if self.index is not None else None

    def release(self):
        del self.old, self.old_index

    def read(self, lo=None, hi=None, old=False):
        # Iterators pin their sequence at construction. There are no writes
        # between creation of the primary and secondary cursors.
        db = self.old if old else self.db.iter()
        secondary = self.index is not None and lo is not None
        cursor = db
        if secondary:
            cursor = self.old_index if old else self.index.iter()
        if lo is None:
            cursor.seek_to_first()
            stop = None
        else:
            cursor.seek(lo.to_bytes(self.width, "big"))
            stop = (hi if hi is not None else lo + 1).to_bytes(self.width, "big")
        rows = []
        while cursor.valid() and (stop is None or cursor.key() < stop):
            if secondary:
                pk = cursor.key()[self.width:]
                db.seek(pk)
                check(db.valid(), True)
                check(db.key(), pk)
            rows.append((db.key(), db.value()))
            cursor.next()
        cursor.status()
        db.status()
        return [(int.from_bytes(v[:self.width], "big"), int.from_bytes(pk, "big"),
                 v[self.width:].decode()) for pk, v in rows]

    def cycle(self):
        for cf in (self.db, self.index):
            if cf is not None:
                cf.flush()
                cf.compact_range(None, None)

    def retention(self):
        return None

    def metrics(self):
        prop = "rocksdb.total-sst-files-size"
        return dict(index_bytes=self.index.property_int_value(prop) if self.index is not None else 0,
                    clustered_bytes=self.db.property_int_value(prop))


def verify(db, rows, keys, old=False):
    check(sorted(db.read(old=old)), sorted(rows))
    by_key = defaultdict(list)
    for row in rows:
        by_key[row[0]].append(row)
    for k in keys:
        check(sorted(db.read(k, old=old)), sorted(by_key[k]))


def workload(db, lane, count, seed, counter=writes):
    rng = random.Random(seed)
    times = defaultdict(list)
    width = 8 if lane == "wide" else 4
    offset = 2 ** 32 if width == 8 else 0
    primary = lane == "primary"

    def timed(label, fn, *args):
        start = time.perf_counter_ns()
        value = fn(*args)
        times[label].append(time.perf_counter_ns() - start)
        return value

    def key(i):
        return i if primary else offset + i // 4

    rows = [(key(i), i, "a" * 64) for i in range(count)]
    logical = count * (width + 4 + 64)
    before = counter()
    for i, row in enumerate(rows):
        timed("insert", db.put, row)
        if i == count // 2 - 1:
            timed("maintenance", db.cycle)
    timed("maintenance", db.cycle)
    baseline = db.metrics()
    original = rows.copy()
    keys = {r[0] for r in rows}
    db.pin()
    verify(db, original, keys, True)
    for step, i in enumerate(rng.sample(range(count), count)):
        prev = rows[i]
        change = not primary and step % 2 == 0
        k = prev[0] + count if change else prev[0]
        keys.add(k)
        payload = "x" * (3000 if step % 5 == 0 else 64)
        row = (k, i, payload)
        if step % 11 == 0:
            timed("rollback", db.put, row, prev, True)
            for probe in {prev[0], k}:
                check(sorted(db.read(probe)), sorted(r for r in rows if r[0] == probe))
        timed("changed" if change else "unchanged", db.put, row, prev)
        logical += len(payload) + (width if change else 0)
        rows[i] = row
        expected = original[i:i+1] if primary else original[i//4*4:i//4*4+4]
        check(sorted(timed("old_read", db.read, prev[0], None, True)), expected)
    verify(db, original, keys, True)
    verify(db, rows, keys)
    held = db.retention()
    db.release()
    timed("maintenance", db.cycle)
    held_end = db.metrics()
    for i in rng.sample(range(count), count):
        prev = rows[i]
        row = (prev[0], i, "b" * 64)
        timed("released_update", db.put, row, prev)
        logical += 64
        rows[i] = row
        if primary:
            start = min(i, count - 16)
            result = timed("range", db.read, start, start + 16)
            check(sorted(result), rows[start:start+16])
        else:
            result = timed("lookup", db.read, row[0])
            check(sorted(result), sorted(r for r in rows if r[0] == row[0]))
    timed("maintenance", db.cycle)
    verify(db, rows, keys)
    end = db.metrics()
    physical = counter() - before
    if physical <= 0 or end["index_bytes"] is None:
        raise ValueError("unavailable I/O counters")
    if "checkpoint" in end and len({x["checkpoint"] for x in (baseline, held_end, end)}) != 3:
        raise ValueError("missing checkpoint cycle")
    return dict(rows=count, seed=seed, lane=lane, logical_bytes=logical,
                block_bytes=physical, amplification=physical / logical,
                ingest_per_second=count * 1e9 / sum(times["insert"] + times["maintenance"][:2]),
                baseline=baseline, pinned_heap=held, after_release=held_end, final=end,
                p99_us={k: sorted(v)[ceil(.99 * len(v)) - 1] / 1000 for k, v in times.items()})


if __name__ == "__main__":
    engine, lane, count = sys.argv[1:]
    if engine not in ("pg18", "vedb", "innodb", "rocksdb") or lane not in ("primary", "narrow", "wide"):
        raise ValueError("unknown engine or table shape")
    if int(count) < 128 or int(count) % 4:
        raise ValueError("use a multiple of four with at least 128 rows")
    check((CG / "memory.max").read_text().strip(), str(1 << 30))
    check((CG / "memory.swap.max").read_text().strip(), "0")
    with ExitStack() as stack:
        if engine == "rocksdb":
            db = Rocks(lane)
        else:
            db = SQL(engine, stack.enter_context(database(engine)), lane)
        result = workload(db, lane, int(count), 98)
    print(json.dumps(dict(engine=engine, **result)))
