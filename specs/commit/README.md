# Commit acknowledgement through failover

Run from the repository root with Java and the [TLA+ tools v1.7.4 release](https://github.com/tlaplus/tlaplus/releases/tag/v1.7.4).

```sh
export TLA_JAR="$(mktemp -d)/tla2tools.jar"
curl -fL https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar -o "$TLA_JAR"
specs/commit/check.sh
specs/commit/check.sh witnesses > /tmp/commit-witnesses.log
grep -E '^(Seeking|State |Error: Invariant)' /tmp/commit-witnesses.log
```

The default command runs [Commit.cfg](Commit.cfg) with the correct model and
propagates TLC's exit status. A breadth-first run with OpenJDK 27.0.1.1,
TLC 2.19 (5a47802), one worker and fingerprint polynomial 0 took 1 second.
TLC generated 49,933 states, found 10,041 distinct states, reached depth 44
and finished with zero states queued and no errors. Counts refer to the
exhaustive run. The separate witness searches stop on reaching their goals.

## Scope and assumptions

* A, B and C have intact disks. Assume Raft election safety (one leader per
  term), log matching and preservation of the committed prefix. A leads
  term 1, B wins with C in term 2 and B wins again after restart in term 3.
  The election guard requires B to retain committed history. No votes,
  timeouts or competing campaigns are simulated.
* The baseline is a committed table `t(v int)` with acknowledged row 42.
  Positions 1 and 2 are the committed provisional statements inserting 1
  and 2 for one open writer. A has applied both. The initial state folds
  away prior barriers, including the admission barrier before proposing
  COMMIT. Isolation can therefore begin just before proposal.
* There are at most five entries per log. Position 3 can hold the term-1
  COMMIT or a replacing term-2 barrier. The successor appends its barrier
  and, if necessary, an abort. Term 3 adds one barrier. The two fresh reads
  each use their term's barrier and wait for any cleanup to apply.
* The active majority path is A to B, then B to C. Other traffic is omitted
  except for A's catch-up. One append or response can be in flight, with
  one volatile batch per voter. The leader log is fixed during a send, so
  the message needs only its kind. Scheduling can delay delivery, drop
  either message and retry arbitrarily often. Election clears outstanding
  traffic and unflushed buffers. An append already received can finish
  flushing during isolation.
* In the crash scenarios A fails at election and restarts once on healing.
  The first observation waits for A to catch up. B crashes and restarts
  once between observations. C can lag throughout. A separate partition
  path keeps A alive with a pending request through the term change.

## From implementation to observations

| Model action | Implementation boundary |
| --- | --- |
| `Propose`, `Deliver`, `Disconnect` | [Replica::start and Replica::drive](../../src/database/cluster.rs) admit a primary request, advance from barrier to apply, then check leadership term and target position. Delivery models the client seeing the reply. A disconnected proposal can still finish. |
| `FlushLeader`, `Send`, `Receive`, `FlushPeer`, `Learn` | [Voter::pending and Voter::flushed](../../src/voter.rs) bracket [Node::flush_ready](../../src/database.rs) and journal sync. The second durable copy of a current-term entry advances `history`. Its response advances the leader's `known` frontier separately. |
| `Apply`, `Cleanup`, `Read` | [Node::apply](../../src/database.rs) replays entries in order. The first-query path in `Replica::drive` proposes a replicated abort for an inherited open writer. Only COMMIT publishes staged rows. |
| `Elect`, `Heal`, `CatchUp`, `CrashB`, `RestartB` | `Replica::recover` and `Voter::recover` reconstruct from durable state. The model resets the core to the baseline and replays the matching disk prefix. A's catch-up combines receipt and durable suffix replacement into one batch. |

`Quorum` and `Applied` check durable copies and applied prefixes.
`Success` preserves the exact request entry. The transition property
`Safety` checks the delivery step against the pending identity, term,
position, known commitment and local application, even if a later crash
clears the core. It also checks prefix preservation, fresh read readiness
and that an isolated A cannot advance history without a previously
received batch at B.

`Visibility` checks every possible replica observation against that voter's
applied prefix. `Stable` checks only fresh primary reads, including equality
across restart. Bags count occurrences of 1, 2 and 42, so order is irrelevant
and duplicates matter. The scenario label records the interruption and
never chooses what replay publishes.

## Witnesses and deterministic test mapping

Each search adds one negated reachability invariant. The runner requires
TLC to report that specific violation. Inspect the final `reads` and trace
back through `Elect` to see the interruption. The first five goals require
both reads, separated by `CrashB` and `RestartB`.

| Shared case with [#146](https://github.com/DasIch/vedb/issues/146) | Negated goal | Interruption | Rows on each read |
| --- | --- | --- | --- |
| Open writer | `NoOpen` | Crash before `Propose`. B applies the abort. | [42] |
| Uncertain commit, discarded | `NoDiscard` | `Disconnect` before quorum. B replaces position 3. | [42] |
| Uncertain commit, survives | `NoSurvive` | `Disconnect` before quorum. B then flushes the proposal before election. | [1, 2, 42] |
| Lost reply | `NoLost` | A applied COMMIT and crashed before `Deliver`. | [1, 2, 42] |
| Acknowledged | `NoDelayed` | Crash immediately after `Deliver` while B still lags. | [1, 2, 42] |

`NoReplacement` reaches a live A with the old request pending after applying
a different entry at its target. `NoIsolatedProposal` reaches an isolated A
with only its own durable copy. All seven searches found witnesses.
The [Rust failovers test](../../src/database/cluster/tests/schedules/commit.rs)
checks the same five pairs of primary reads after A catches up and after
B restarts and wins again. The two uncertain cases branch at disconnect
before B flushes. Only the surviving case delivers the append to B before
A crashes. The client oracle permits either complete outcome until a
read resolves it. The fixed assertions additionally enforce the row bags
in the table. The Rust admission barrier adds a log position before COMMIT,
so tests identify the proposal by its actual term and index.

`displaced_request` covers the local-only proposal in `NoIsolatedProposal`
and the overwritten target in `NoReplacement`. It holds an old barrier
response across B's election and delays A's request check until A applies
the replacement. The request must be fenced. See the
[run and replay commands](../../docs/testing.md#three-voter-commit-schedules).

## Negative controls

Run these independently. Both should exit unsuccessfully (TLC status 12
in the reference run). The runner changes only a temporary configuration.

```sh
specs/commit/check.sh early
specs/commit/check.sh partial
```

* `early` bypasses the applied-position gate. After `Propose → Deliver`,
  `Success` fails with the proposal still in A's volatile buffer and
  `history` ending at position 2.
* `partial` publishes just 1 on commit. After both flushes, `Learn` and
  `Apply`, `Visibility` fails with A showing [42, 1] at position 3.

This bounded safety check cannot establish unbounded progress, Raft
correctness or conformance of the Rust implementation. It excludes disk
loss, membership changes, archive restore and storage or wire format
behaviour. See [ADR 005](../../docs/adr/005-commit-contract.md),
[ADR 007](../../docs/adr/007-read-routing.md) and
[ADR 028](../../docs/adr/028-transaction-lifecycle.md).
