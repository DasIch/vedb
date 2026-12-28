"""Client oracle for serial statement schedules over one initially empty int4 table."""
import json
import re
import sys


class Violation(AssertionError):
    def __init__(self, step, reason):
        self.step = step
        super().__init__(reason)


def check(history):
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
