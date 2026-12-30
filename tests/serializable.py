"""ADR 030 primary prototype. The driver owns one session per transaction.

Supply *all* predicates (even misses), old and new write keys, and the same
snapshot order as the SQL sessions. Only the session owner edits footprints.
The server continues to enforce first-updater wins and durable outcomes.
"""
from dataclasses import dataclass, field
from threading import Lock


@dataclass
class Footprint:
    # Inclusive integer ranges. None denotes the whole relation.
    spans: set = field(default_factory=set)
    promoted: bool = False

    def add(self, relation, bounds=None):
        if self.promoted or (relation, None) in self.spans:
            return
        if bounds is None:
            self.spans = {span for span in self.spans if span[0] != relation}
        self.spans.add((relation, bounds))
        if len(self.spans) > 8:
            # First escalate to relation granularity. Even many disjoint
            # relations must fit, so fall back to covering every relation.
            self.spans = {(name, None) for name, _ in self.spans}
            if len(self.spans) > 8:
                self.promoted = True
                self.spans.clear()

    def intersects(self, other):
        if self.promoted:
            return other.promoted or bool(other.spans)
        if other.promoted:
            return bool(self.spans)
        return any(r == s and (a is None or b is None or
                               max(a[0], b[0]) <= min(a[1], b[1]))
                   for r, a in self.spans for s, b in other.spans)


@dataclass(eq=False)
class Transaction:
    snapshot: int
    safe: bool
    reads: Footprint = field(default_factory=Footprint)
    writes: Footprint = field(default_factory=Footprint)


def dangerous(history):
    # Reconstruct rw antidependencies from both endpoints, even when the
    # read happened after an invisible writer committed. Position = 1..n.
    edges = [(i, j) for i, reader in enumerate(history, 1)
             for j, writer in enumerate(history, 1)
             if i != j and not reader.safe and reader.snapshot < j and writer.snapshot < i
             and reader.reads.intersects(writer.writes)]
    # Tin -> pivot -> Tout with Tout first to commit. Tin may equal Tout
    # (a two-transaction cycle). Reject the last participant to reserve.
    return any(pivot == middle and out < pivot and out <= incoming
               for incoming, pivot in edges for middle, out in edges)


class Primary:
    """One epoch. A busy client retries admission after pending work drains."""

    def __init__(self, mode="ssi", capacity=32):
        assert mode in ("ssi", "commit-order")
        self.mode = mode
        self.capacity = capacity
        self.lock = Lock()
        self.active = set()
        self.history = []
        self.pending = []
        self.fenced = False

    def begin(self, deferrable=False):
        with self.lock:
            if self.fenced:
                raise ConnectionError("lost leadership")
            # No snapshot between reservation and publication. Waiting for
            # all possible writers to finish proves a deferrable read safe.
            if self.pending or (deferrable and any(not t.safe for t in self.active)):
                return None
            if len(self.active) + len(self.history) >= self.capacity:
                return None
            tx = Transaction(len(self.history), deferrable)
            self.active.add(tx)
            return tx

    def reserve(self, tx):
        with self.lock:
            if self.fenced or tx not in self.active:
                raise ConnectionError("expired transaction")
            if tx.safe and (tx.writes.promoted or tx.writes.spans):
                raise ValueError("read-only snapshot")
            self.active.remove(tx)
            if tx.safe:
                conflict = False
            elif self.mode == "ssi":
                conflict = dangerous(self.history + [tx])
            else:
                conflict = any(tx.reads.intersects(other.writes)
                               for other in self.history[tx.snapshot:])
            if conflict:
                self._collect()
                return b"40001"
            self.history.append(tx)
            self.pending.append(tx)
            return b"COMMIT"

    def publish(self, tx, commit):
        # The driver sends approved outcomes in reservation order. An
        # uncertain SQL outcome must fence the epoch before any new work.
        with self.lock:
            if self.fenced or not self.pending or self.pending[0] is not tx:
                raise ConnectionError("expired or out-of-order approval")
            try:
                if commit() != b"COMMIT":
                    raise ConnectionError("unconfirmed outcome")
            except BaseException:
                self._fence()
                raise
            self.pending.pop(0)
            self._collect()

    def _collect(self):
        # Keep chains through previously committed participants until
        # quiescence. Capacity backpressure forces periodic quiescence.
        if not self.active and not self.pending:
            self.history.clear()

    def _fence(self):
        self.fenced = True
        self.active.clear()
        self.pending.clear()
        self.history.clear()

    def lose_leadership(self):
        with self.lock:
            self._fence()
