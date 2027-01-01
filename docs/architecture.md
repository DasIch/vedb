# How a statement runs

VEDB uses one Rust package. Its binary owns sockets, asynchronous waits and
protocol encoding. The library owns SQL, execution, storage and replication.
See the [domain model](domain.md) for concepts and the [ADRs](adr/README.md)
for design decisions.

```mermaid
flowchart TD
    Wire[PostgreSQL session] --> Locks[Lock manager]
    Locks --> Run[Statement run]
    Embedded[Embedded API] --> Run
    Run --> Gate[Standalone or cluster admission]
    Gate --> Decide[Core decision]
    Decide --> Bind[Parse and bind]
    Bind --> Plan[Plan against the current session and heap]
    Plan --> Proposal{Proposal?}
    Proposal -->|Yes| Apply[Persist, commit and apply redo]
    Apply --> Publish[Publish next session and output]
    Proposal -->|No| Publish
    Publish -->|Continuation| Run
    Publish -->|Complete| Result[Result set]
```

## Where to make changes

| Concern | Owner | Invariant |
|---|---|---|
| Syntax and diagnostics | [SQL](../src/sql.rs) and [syntax](../src/sql/syntax.rs) | Preserve source spans. A Simple Query batch is checked before any of its statements execute. |
| Binding | [Binder](../src/core/bind.rs) and [typed expressions](../src/sql/typed.rs) | Recheck names and privileges after waits. Typed expressions only see [binding inputs](../src/sql/parameters.rs) and schema lookup. |
| Grants and progress | [Execution](../src/execution.rs) and [lock manager](../src/locks.rs) | A new Bind starts with fresh grants. A continuation retains the frozen selection, cursor and pins. |
| Session transitions | [Session](../src/core/session.rs) and [savepoints](../src/core/savepoint.rs) | Restore transaction settings together. Preserve session settings and sequence values across rollback. |
| Writer visibility | [Transactions](../src/core/transactions.rs) | Resolve each open writer once. Its WAL reservation lasts through resolution. |
| Reader retention | [Snapshots](../src/core/snapshot.rs) and [purge](../src/core/purge.rs) | Readers constrain reuse on the primary. Replay fences invalidated snapshots before serving them. |
| Durability | [Database](../src/database.rs), [cluster](../src/database/cluster.rs) and [journal](../src/journal.rs) | A proposal's session becomes visible only after committed apply. |
| Protocol output | [Results](../src/execution/result.rs) and [wire encoder](../src/protocol.rs) | A suspended portal retains the scan, memory credits and source identity. |

The heap mutex protects one consistent view of catalog, version, writer and
page state. These components share an atomic apply boundary. Splitting that
lock would require a separate visibility and lock-order design.

## Example change

For a multi-batch write, define the selection in the binder and produce a
bounded proposal in the [plan](../src/core/plan.rs). Return progress in the
[continuation](../src/execution/continuation.rs). The
[statement run](../src/execution/statement.rs) chooses the next request and
whether the caller must finalize an implicit transaction. The caller owns
the wait and cancellation signal. Cleanup must survive cancellation.

Exercise the operation through embedded execution, both wire protocols,
and a simulated leader change between batches. Check the surviving rows
after checkpoint and suffix replay. New features target the
[current format policy](upgrades.md).
