"""Client oracle for serial statement schedules over one initially empty int4 table."""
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


def check(history):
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
