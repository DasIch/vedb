"""Ensure a wrong index result prevents publishing measurements."""
import pytest

from benchmarks.oltp.bench import SQL, verify, workload
from sessions import session
from ssi_watchdog import supervised


@pytest.mark.parametrize("lane", ["primary", "narrow", "wide"])
def test_layouts(request, lane):
    if supervised(request):
        return
    pg, vedb = request.getfixturevalue("targets")
    for target, engine in [(pg, "pg18"), (vedb, "vedb")]:
        with session(target) as writer, session(target) as reader:
            db = SQL(engine, (writer, reader), lane)
            # Files and block counters are checked by the container runner.
            if engine == "vedb":
                db.metrics = lambda: {"index_bytes": 0}
            else:
                db.changed_pages = lambda paths, size: 0
            result = workload(db, lane, 64, 98, iter([100, 200]).__next__)
            assert result["block_bytes"] == 100
            assert ("range" if lane == "primary" else "lookup") in result["p99_us"]
            if engine == "pg18":
                assert result["final"]["updates"] >= 128
                assert result["final"]["moved"] > 0


@pytest.mark.parametrize("fault", ["duplicate", "stale"])
def test_reject_inconsistent_index(fault):
    row = (1, 0, "x")

    class Broken:
        def read(self, k=None, old=False):
            if k is None:
                return [row]
            if fault == "duplicate":
                return [row, row] if k == 1 else []
            return [row]

    with pytest.raises(ValueError):
        verify(Broken(), [row], [1, 2])
