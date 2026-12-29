"""Client oracles for the single-column and three-voter register workloads."""
import json
import re
import sys


class Violation(AssertionError):
    def __init__(self, step, reason):
        self.step = step
        super().__init__(reason)


def check_repeatable(history):
    # Row identity is the insertion event. Keep the last modifying event
    # even when an UPDATE writes the same value again.
    committed = {}
    pending = {}
    snapshots = {}
    failed = set()
    end = -1
    for i, event in enumerate(history["events"]):
        if event["ambiguous"] or not end < event["invoke"] < event["complete"]:
            raise ValueError("repeatable schedules require ordered, definite results")
        end = event["complete"]
        who, sql = event["session"], event["sql"].upper()
        if sql.startswith("BEGIN"):
            pending.setdefault(who, {})
            continue
        if sql in ("ROLLBACK", "COMMIT"):
            if sql == "COMMIT" and who not in failed:
                committed.update(pending.get(who, {}))
            pending.pop(who, None)
            snapshots.pop(who, None)
            failed.discard(who)
            continue
        if who in failed:
            if event["sqlstate"] != "25P02":
                raise Violation(i, "expected aborted transaction")
            continue
        view = committed
        writes = committed
        if who in pending:
            writes = pending[who]
            view = snapshots.setdefault(who, committed.copy()) | writes
        expected = None
        changes = {}
        if sql.startswith("INSERT"):
            changes[i] = (i, int(re.search(r"VALUES *\((-?\d+)\)", sql)[1]))
        elif sql.startswith("UPDATE"):
            match = re.fullmatch(r"UPDATE T SET V=(-?\d+)(?: WHERE V=(-?\d+))?", sql)
            if not match:
                raise ValueError(sql)
            value = int(match[1])
            old = int(match[2]) if match[2] is not None else None
            for key, row in view.items():
                if old is None or row[1] == old:
                    if key not in writes and committed[key] != row:
                        expected = "40001"
                    changes[key] = (i, value)
        elif sql.startswith("SELECT"):
            predicate = re.fullmatch(r"SELECT V FROM T(?: WHERE V=(-?\d+))?", sql)[1]
            rows = sorted(v for _, v in view.values() if predicate is None or v == int(predicate))
            if rows != sorted(event["rows"]):
                raise Violation(i, f"impossible read by {who}, expected {rows}")
        else:
            raise ValueError(sql)
        if expected != event["sqlstate"]:
            raise Violation(i, f"unexpected SQLSTATE, expected {expected}")
        if expected:
            failed.add(who)
        else:
            writes.update(changes)


def check_registers(history):
    """Enumerate statement orders and outcomes for disjoint register writers."""
    isolation = history["isolation"]
    if isolation not in ("READ COMMITTED", "REPEATABLE READ"):
        raise ValueError(isolation)
    events = history["events"]
    if not events:
        raise ValueError("empty register history")

    def apply(state, event):
        committed, sessions = state
        who, sql = event["session"], event["sql"]
        if event["sqlstate"] or (event["ambiguous"] and sql != "COMMIT"):
            raise ValueError(event)
        if sql == f"BEGIN ISOLATION LEVEL {isolation}" and who not in sessions:
            yield committed, sessions | {who: (None, {})}
            return
        snapshot, writes = sessions[who]
        if sql == "COMMIT":
            rest = {k: v for k, v in sessions.items() if k != who}
            yield committed | writes, rest
            if event["ambiguous"]:
                yield committed, rest
            return
        if snapshot is None or isolation == "READ COMMITTED":
            snapshot = committed
        if read := re.fullmatch(r"SELECT v FROM registers WHERE k=(\d+)", sql):
            key = int(read[1])
            if event["rows"] != [(snapshot | writes)[key]]:
                return
        elif update := re.fullmatch(r"UPDATE registers SET v=(\d+) WHERE k=(\d+)", sql):
            writes = writes | {int(update[2]): int(update[1])}
        else:
            raise ValueError(sql)
        yield committed, sessions | {who: (snapshot, writes)}

    # A held COMMIT overlaps at most one read. Keep either ordering if
    # consistent with observations, without consulting the Raft trace.
    worlds = [(dict.fromkeys(range(4), 0), {})]
    i = 0
    end = -1
    while i < len(events):
        a = events[i]
        if not end < a["invoke"] < a["complete"]:
            raise ValueError("unsupported overlap")
        end = a["complete"]
        orders = [(a,)]
        if i + 1 < len(events) and events[i+1]["invoke"] < end:
            b = events[i+1]
            if not (a["session"] != b["session"] and
                    a["invoke"] < b["invoke"] < b["complete"] < end):
                raise ValueError("unsupported overlap")
            orders = [(a, b), (b, a)]
        possible = []
        for order in orders:
            outcomes = worlds
            for event in order:
                outcomes = [new for state in outcomes for new in apply(state, event)]
            for state in outcomes:
                if state not in possible:
                    possible.append(state)
        if not possible:
            raise Violation(i, "impossible register observation")
        worlds = possible
        i += len(orders[0])
    if any(sessions for _, sessions in worlds):
        raise ValueError("unfinished register transaction")


def check(history):
    if history.get("target") == "three-voter-registers":
        return check_registers(history)
    if history["isolation"] == "REPEATABLE READ":
        return check_repeatable(history)
    if history["isolation"] != "READ COMMITTED":
        raise ValueError("unsupported isolation")
    # Keep every still possible committed multiset. A lost COMMIT branches
    # once, and later observations eliminate worlds permanently.
    worlds = {()}
    pending = {}
    failed = set()
    end = -1
    for i, event in enumerate(history["events"]):
        if not end < event["invoke"] < event["complete"]:
            raise ValueError("overlapping or unordered operations")
        end = event["complete"]
        who, sql = event["session"], event["sql"].upper()
        if event["ambiguous"] and (sql != "COMMIT" or event["sqlstate"]):
            raise ValueError("only a disconnected COMMIT can be ambiguous")
        if event["sqlstate"]:
            if who in pending:
                failed.add(who)
            continue
        if sql.startswith("BEGIN"):
            pending.setdefault(who, [])
        elif sql in ("ROLLBACK", "COMMIT"):
            writes = pending.pop(who, [])
            if sql == "COMMIT" and who not in failed:
                committed = {tuple(sorted((*rows, *writes))) for rows in worlds}
                worlds = worlds | committed if event["ambiguous"] else committed
            failed.discard(who)
        elif who in failed:
            raise Violation(i, f"succeeded in aborted transaction")
        elif sql.startswith("INSERT"):
            value = int(re.search(r"VALUES *\((-?\d+)\)", sql)[1])
            if who in pending:
                pending[who].append(value)
            else:
                worlds = {tuple(sorted((*rows, value))) for rows in worlds}
        elif sql.startswith("SELECT"):
            actual = sorted(event["rows"])
            own = pending.get(who, [])
            worlds = {rows for rows in worlds if sorted((*rows, *own)) == actual}
            if not worlds:
                raise Violation(i, f"impossible read by {who}: {actual}")
        else:
            raise ValueError(sql)


def replay(path):
    count = 0
    with open(path) as source:
        for count, line in enumerate(source, 1):
            history = json.loads(line)
            try:
                check(history)
            except Violation as error:
                raise AssertionError(f"{path} line {count}, seed {history['seed']}, step {error.step}: {error}") from error
    if not count:
        raise ValueError("empty history file")
    print(f"{path}: {count} histories checked")


if __name__ == "__main__":
    for path in sys.argv[1:]:
        replay(path)
