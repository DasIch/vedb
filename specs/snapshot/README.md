# Repeatable-read visibility across heap appends

From the repository root, set `TLA_JAR` using the [TLC setup](../commit/README.md)
and run with Java.

```sh
specs/snapshot/check.sh
specs/snapshot/check.sh witnesses > /tmp/snapshot-witnesses.log
grep -E '^(Seeking|State |Error: Invariant)' /tmp/snapshot-witnesses.log
```

With OpenJDK 27.0.1.1 and TLC 2.19 (5a47802), the default breadth-first
check with one worker and fingerprint polynomial 0 generated 13,350 states,
found 4,658 distinct states and reached depth 15. It finished with zero
states queued and no errors.

## What is checked

`Visibility` compares a full scan for each pinned reader after every step
with the committed row identities captured at its first query plus its own
subsequent insert. A read has no side effects, so checking every state
covers repeated reads without a separate scheduling action. The oracle
adds identities on autocommit and explicit commit and never consults a
page, slot, watermark or frontier. Unique identities allow set equality.

The heap starts with committed row 0. Up to three single-row autocommits
append rows 1 through 3 in order. A's first transaction may insert one
provisional row X (4), then commit or abort. Its slot stays allocated.
Two pages of three slots cover every interleaving. Each reader can begin,
query, release once, begin again and acquire a second pin. The second pin
can stay live through the end of the run. Stuttering allows any schedule
to stop.

## Mapping to Rust

| Model | Storage behavior |
| --- | --- |
| `Begin`, `FirstQuery` | [Heap::plan](../../src/core/plan.rs) defers acquisition until a qualifying command. [Heap::pin_snapshot](../../src/core/snapshot.rs) captures applied position and page count. Capacity represents an unrestricted exclusive slot bound. |
| `Auto`, `Record` | [Heap page installation](../../src/core.rs) calls [Heap::record_append](../../src/core/snapshot.rs) for writerless growth on existing pages. Each live pin keeps the minimum prior slot count for each page it covers. A newly allocated page falls outside all older pins. |
| `Insert`, `Release` | Installation records a writer for X. Its outcome is open, aborted or a positive commit position. Ending a transaction drops its last pin and clears its bounds. A new generation cannot claim the previous writer's row. |
| `Read`, `Visible`, `Includes` | [Heap scan](../../src/core/scan.rs) uses [Heap::visible_insert and Snapshot::includes](../../src/core/snapshot.rs). A writer's row requires ownership or commit through the pin's frontier. Other rows require a covered page and a slot strictly below the watermark. |

Assume atomic local application in order, successful pin admission and no
other references retaining a released pin. Each append and writer outcome
advances the applied position. Intervening unrelated log entries are elided.
The first query is a scan. The model starts after routing and any required
read barrier under [ADR 007](../../docs/adr/007-read-routing.md). It checks
the insert subset of [ADR 029](../../docs/adr/029-mvcc-snapshot-representation.md).
It excludes updates, deletes, savepoints, multi-row commands, concurrent
explicit writers, replication, failover and crash recovery. This bounded
safety result cannot establish progress or Rust correctness.

## Reachability

Each witness search adds a negated goal to the default configuration.
The runner requires TLC to violate that specific invariant. All eight
searches reached their goals. The flags `hadOne` and `sawOpen` record
history for witnesses only.

| Goal | Reached observation |
| --- | --- |
| `NoDelayedPin` | A begins before row 1 and sees it on its first query. |
| `NoStagger` | A and B hold different first-page bounds, 1 and 2, after two appends. |
| `NoGrowth` | B pins one page and excludes row 3 on the next page. |
| `NoOwn` | A sees its open insert while B cannot. |
| `NoOwnGrowth` | A sees its own insert on a page beyond its pin. |
| `NoLateCommit` | B pins while X is open and still excludes X after commit. |
| `NoAbort` | A reacquires after abort and cannot see X. |
| `NoReacquire` | A reacquires after commit and sees X. |

In [the Rust tests](../../src/core/tests.rs), `live_snapshot_histories`
checks staggered readers, own inserts and committed or aborted writes.
`repeatable_read_retains_old_versions_and_own_commands` also covers a
delayed first query and a writer committing after capture. The model
forces page growth with only three slots and explores pin reuse explicitly.

## Negative controls

Run separately. Each temporary configuration caused TLC to exit with
status 12 and a violation of `Visibility`.

```sh
specs/snapshot/check.sh latest
specs/snapshot/check.sh inclusive
```

* `latest` takes `Begin → FirstQuery → Auto → Auto`. Replacing bound 1
  with 2 exposes row 1 to a reader expecting only row 0.
* `inclusive` takes `Begin → FirstQuery → Auto`. Accepting slot 1 at
  bound 1 exposes row 1 immediately.
