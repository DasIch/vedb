# VEDB ubiquitous language

Use these terms in issues, design discussions, code and reviews. The model
describes current behavior unless a term is marked as a target. A box represents a domain concept and an arrow
reads as a sentence. For example, a session connects to one database.
The arrows describe relationships, not execution order.

```mermaid
classDiagram
    Session --> "1" Database : connects to
    Session --> "0..1" Transaction : has open
    Session --> "0..*" TemporaryTable : owns privately
    TemporaryTable --> ForegroundMemoryPool : reserves image storage from
    Savepoint --> TemporaryTable : preserves local state of
    TemporaryTable --> Relation : supplies rows for permanent inserts into
    UnloggedTable --> Relation : uses the catalog identity of
    UnloggedTable --> LocalRowIdentity : tracks edits by
    UnloggedTable --> LeadershipGeneration : fences local rows by
    UnloggedTable --> ForegroundMemoryPool : reserves image storage from
    Savepoint --> UnloggedTable : preserves private changes to
    Snapshot --> UnloggedTable : pins committed images of
    KeyLock --> UnloggedTable : serializes writers to
    UnloggedTable --> Relation : supplies rows for permanent inserts into
    Session --> Portal : binds
    Portal --> PreparedStatement : executes
    Portal --> ForegroundMemoryPool : reserves workspace from
    Portal --> SpillDiskPool : reserves temporary files from
    NodeMemoryBudget --> ForegroundMemoryPool : caps
    Transaction --> PredicateMarker : records prototype reads with
    PredicateMarker --> Relation : covers keys in
    Transaction --> "0..*" Savepoint : can roll back to
    Savepoint --> "0..1" UndoMarker : records a primary boundary with
    UndoMarker --> Writer : partitions changes by
    Transaction --> TransactionSettings : scopes
    Savepoint --> TransactionSettings : preserves
    Transaction --> Snapshot : reads through
    Transaction --> "0..1" Writer : acquires for writes or explicit ID requests
    Database --> Catalog : scopes
    Catalog --> "0..*" ExtensionInstallation : records per database (target)
    ExtensionInstallation --> FirstPartyExtension : selects a version of
    Catalog --> Relation : binds names to
    Catalog --> ColumnDefault : supplies missing trailing values from
    TableRewrite --> Relation : replaces visible rows in
    TableRewrite --> Writer : publishes through
    Relation --> "0..32" RangePartition : routes versions to
    RangePartition --> Relation : has a catalog identity in
    Relation --> Home : contains
    Relation --> SecondaryIndex : supports integer lookups through
    Transaction --> RowLock : holds
    RowLock --> Home : protects
    Relation --> "0..1" UniqueConstraint : declares
    Catalog --> LogicalIndex : exposes
    LogicalIndex --> UniqueConstraint : represents
    IdentitySequence --> Relation : supplies one column of
    Catalog --> IdentitySequence : exposes ownership of
    UniqueConstraint --> SecondaryIndex : checks integer candidates through
    UniqueConstraint --> CollatedIndex : checks text candidates through
    CollatedIndex --> Home : locates
    CollatedIndex --> Collation : records validated version of
    Catalog --> Collation : selects active version of
    Transaction --> KeyLock : holds
    KeyLock --> UniqueConstraint : serializes writers for
    SecondaryIndex --> IndexLeaf : stores keys in
    IndexLeaf --> Home : identifies candidates at
    RedoCommand --> IndexLeaf : may carry
    Checkpoint --> IndexLeaf : may contain
    Home --> RowVersion : tracks
    RowVersion --> "0..*" OverflowReference : may store
    OverflowReference --> "1..*" OverflowChunk : resolves to while retained
    RedoCommand --> OverflowChunk : creates
    Checkpoint --> OverflowChunk : retains
    PurgeHorizon --> OverflowChunk : bounds reclamation of
    Snapshot --> PurgeHorizon : limits
    PurgeBatch --> PurgeHorizon : respects on the primary
    PurgeBatch --> RowVersion : retires
    RedoCommand --> PurgeBatch : may carry
    Snapshot --> RowVersion : bounds visibility of
    Writer --> ProvisionalChange : owns
    Outcome --> Writer : resolves
    StatementRun --> Decision : advances through
    StatementRun --> "0..1" Continuation : resumes from
    Session --> Decision : supplies state for
    Decision --> "0..1" Proposal : produces
    Proposal --> RedoCommand : encodes
    RedoCommand <|-- ProvisionalChange
    RedoCommand <|-- Outcome
    RedoCommand <|-- CaptureBarrier
    CaptureBarrier --> LogicalInput : enables
    RedoCommand --> "0..1" LogicalInput : carries
    LogicalInput --> Relation : identifies
    Database --> "0..*" Subscription : receives changes through (target)
    Subscription --> Publication : follows at the publisher (target)
    Publication --> "1..*" Relation : selects by identity
    Session --> "0..1" LoginRole : authenticates as
    LoginRole <|-- ReplicationLogin
    ReplicationLogin --> "1" Publication : may stream
    ReplicationLogin --> "1" LogicalSlot : may acknowledge
    LogicalSlot --> LogicalInput : retains for replay
    LogicalSlot --> LogicalLSN : acknowledges and bounds the reported restart at
    LogicalLSN --> LogEntry : identifies
    Snapshot --> LogicalLSN : fixes the stream handoff at
    Checkpoint --> LogicalSlot : preserves
    LogEntry --> RedoCommand : may carry
    Cluster --> Voter : includes
    Voter --> Journal : persists Raft state in
    Journal --> LogEntry : records
    Journal --> RollbackReservation : protects
    RollbackReservation --> Writer : protects cleanup for
    Voter --> LogEntry : applies committed
    Voter --> Checkpoint : saves
    Checkpoint --> AppliedIndex : records
    Voter --> AppliedIndex : reports
    ArchiveHistory --> Base : contains
    ArchiveHistory --> LogEntry : preserves committed
    Restore --> Base : starts from
    Restore --> LogEntry : replays later
```

## Sessions and SQL

| Term | Meaning in VEDB |
| --- | --- |
| Local row identity | A primary-local identifier that follows one unlogged row across updates and compaction. A clean restart can assign fresh identifiers because no readers survive it. |
| Unlogged table | A relation with a replicated definition and primary-local rows shared by sessions. Local changes become visible with the transaction’s SQL outcome. Backups and replicas carry only its definition. |
| Leadership generation | The leader term and its local admission generation. A transfer attempt advances the admission generation, fencing earlier sessions and local images even if the transfer fails. |
| Temporary table | A session-private, in-memory table whose definition and rows roll back with SQL. Its ON COMMIT action preserves rows, deletes rows or drops the table. Permanent copies use the transaction’s ordinary writer. |
| Session | SQL state for one connection, including the selected database, role, settings and transaction state. |
| Database | Named SQL namespace selected at connection time. Several databases can share one replicated log. |
| Foreground memory pool | Shared byte credits for temporary and unlogged table images, SQL requests and workspaces on both listeners of a server process. A suspended portal retains its workspace credits. |
| Spill disk pool | Shared byte credits for temporary sort and grouped count runs across both listeners of one server process. Each run holds its reservation until its file closes. |
| Node memory budget | Optional limit used at startup to cap the foreground memory pool after reserving capacity for the engine, checkpoint staging, recovery and headroom. |
| Prepared statement | SQL saved for reuse within a connection. |
| Portal | A prepared statement bound to parameter values and result formats. Execution can pause and resume here. |
| Transaction settings | Pending session changes and local overrides for the open transaction. Commit applies pending changes. Transaction end and session expiry discard local overrides. |
| Transaction | Unit of SQL work that commits or rolls back together. An explicit transaction can remain open in a failed state. |
| Savepoint | Named boundary in an open transaction. Rolling back to it discards later changes and restores the locks and transactional settings held there. |
| Undo marker | Redo command that starts a group of provisional versions for one writer. A rollback marker also invalidates the groups from its target onward. |
| Writer | Identity assigned to group an open transaction's provisional writes and undo markers. An explicit request for a transaction ID can allocate the writer before the first write. |
| Predicate marker | In the [SERIALIZABLE prototype](testing.md#serializable-prototype), a retained read footprint covering a key range, a whole relation or all relations. It covers absent keys and survives changes to physical homes. |
| Snapshot | A local view that bounds which versions a reader can see. Read Committed refreshes the view per statement. Repeatable Read can retain it across statements. |

See [session state](../src/core/session.rs), [extended queries](../src/extended.rs)
and [snapshot pins](../src/core/snapshot.rs).

## Names and rows

| Term | Meaning in VEDB |
| --- | --- |
| Column default | A constant stored in a catalog version for an added column. It supplies the value for older rows and for inserts that omit the column or specify DEFAULT. |
| Table rewrite | A physical replacement of a relation's visible rows under a new column layout. One writer publishes the replacement versions and catalog change together, preserving homes and integer keys. |
| FirstPartyExtension | Extension shipped with PostgreSQL, including optional builds. [ADR 003](adr/003-extension-boundary.md) defines the compatibility target. |
| ExtensionInstallation | Database-local record of an installed extension, its version, owner, namespace and member dependencies. This is a compatibility target under [ADR 003](adr/003-extension-boundary.md). |
| Catalog | Metadata that maps SQL names to relations and records their descriptors and ownership. |
| Range partition | A named child relation covering a lower-inclusive, upper-exclusive interval of its parent’s first integer column. A visible row version belongs to the interval containing its key. Its home stays in the parent heap across key changes. |
| Relation | Stable identity of a stored object such as a table. Its database ID and first heap page survive a rename. |
| Home | The page and slot identifying a row. Updates keep this address. An insert can reuse a deleted or discarded home once readers and frozen selections release it. |
| Purge horizon | The oldest applied position still needed by a local reader, or the current applied position when no reader holds a pin. Open writers separately protect their rollback history. |
| Purge batch | A replicated step retiring an obsolete update page or assigning a vacant home to a new row along with a foreground write. |
| Secondary index | A bounded, non-unique lookup on the first integer field of a relation. It retains candidate homes across key changes. Readers recheck each visible row version. |
| Collation | Versioned comparison rules that define text equality and ordering. The catalog selects the active version for a collated field. |
| Collated index | A bounded lookup from text comparison keys to visible homes. It can serve ranges and enforce uniqueness when its validated version matches the active collation. |
| Logical index | The catalog representation of a declared primary or unique key. Its identity follows the table across renames and remains independent of the internal lookup structure. |
| Identity sequence | A sequence owned by an identity column. Its catalog dependency identifies the owning relation and column number. |
| Unique constraint | A rule that allows at most one live row per non-NULL value on the first integer field or a single collated text field. A primary key also forbids NULL. |
| Row lock | A transaction grant on one stable home. KEY SHARE allows concurrent readers and non-key updates. An update to the constrained key or a deletion requires an exclusive grant. |
| Key lock | An exclusive grant on one constrained integer value or on all keys of a collated index. It protects old and replacement keys while a writer can still commit. |
| Index leaf | A sorted page of up to 64 integer keys and slot numbers. A checkpoint leaf identifies home slots directly. A redo leaf identifies inserted or updated rows in the accompanying image, which supplies the home mapping. |
| Overflow reference | A length, creating log position and ordinal in a row version that identify an immutable text or bytea payload. Unchanged fields share the reference across versions. |
| Overflow chunk | An immutable slice of a large field logged with its first row version. Readers and rollback history retain the chunks until the purge horizon permits reclamation. |
| Row version | A row's values at one point in its history. A deletion marker tells readers when the row disappears. |

See [catalog bindings](../src/core/catalog.rs) and [update history](../src/core/update.rs).

## From SQL to replication

| Term | Meaning in VEDB |
| --- | --- |
| Statement run | Execution of one SQL statement across one or more decisions. It finishes an implicit transaction it opened and leaves an explicit transaction to the caller. |
| Continuation | Progress and frozen selection used to resume a statement under the same grants. |
| Decision | The SQL engine's candidate next session state, reply and optional proposal. Discarding it leaves the session and heap unchanged. |
| Proposal | Encoded work submitted for replication. Submission alone gives no guarantee of commitment. |
| Redo command | An instruction that each voter can apply deterministically without running the original SQL again. |
| Capture barrier | A committed redo command that enables logical capture with no open writers. Decoding can begin at this position. |
| Logical input | The versioned relation, schema and row data in a captured mutation. It preserves old and new values after heap and overflow reclamation. The writer outcome and savepoint history determine which changes survive. |
| Logical LSN | A Raft log index within one history. A transaction streams at the index of its committed outcome. A snapshot includes committed effects through its applied index. |
| Subscription | Database-local configuration for consuming changes from publications on a logical replication publisher. This is a compatibility target under [ADR 033](adr/033-logical-change-capture.md). |
| Publication | A named set of permanent public tables in postgres, identified by table name and catalog OID. Its pgoutput stream includes the complete old row for each update or delete. |
| Login role | A cluster-wide identity in the external SQL login registry. A session sees the role names, IDs and capabilities from its authentication snapshot. |
| Replication login | A login role bound to one publication and one logical slot. Streaming also requires SELECT on every published table. |
| Logical slot | Replicated consumer state with an inclusive acknowledged LSN and the earliest input needed for replay. A slot retains older open writer inputs until resolution or explicit invalidation. The reported restart LSN is the earlier of the acknowledged LSN and the first input still needed for replay. |
| Provisional change | Redo associated with a writer. Other transactions cannot see the change while the writer is open. |
| Outcome | Redo that commits or aborts a writer's provisional changes together. |
| Log entry | One indexed position in the Raft log. An entry can carry redo or serve as a barrier for a primary read. |
| Cluster | Servers replicating one ordered history through Raft. In the three-voter deployment, two votes form a majority. |
| Voter | A voting Raft member. The leader serves primary SQL traffic. Followers can serve read-only replica sessions using local state. |
| Applied index | Highest log position processed locally through the committed prefix. A follower's applied index can lag the leader's. |

**Raft commit and SQL commit answer different questions.** Consider
`BEGIN`, then `INSERT`, then `ROLLBACK`. Raft can commit the insert's
log entry, fixing its place in the replicated history. Applying it makes
the row available to its writer. The abort outcome leaves the row invisible
to other transactions. A SQL commit instead allows later snapshots to see
the row once the voter has applied the commit outcome.

See [decisions](../src/core.rs), [redo commands](../src/core/redo.rs),
[read routing](cluster.md#route-queries) and the [failover model](../specs/commit/README.md).

## Restart and restore

| Term | Meaning in VEDB |
| --- | --- |
| Journal | A voter's local write-ahead log (WAL). It persists Raft state and entries, including entries whose commitment is still undecided. |
| Rollback reservation | Journal capacity protected for an open writer’s final outcome and its quorum barrier. Each voter reconstructs the total from open writers and accounts for pending proposals before admitting more growth. |
| Checkpoint | Local restart state at an applied index. Recovery loads it and replays the required journal suffix. |
| Archive history | One independent lineage of archived data identified by cluster and history IDs. Uploads can lag Raft commitment. |
| Base | A full backup at one log position in an archive history. |
| Restore | Building a new cluster from a base and the contiguous committed entries needed to reach the recovery target. |

Use a [checkpoint](server.md#local-restart-checkpoints) to restart the same
voter. Use a [base](backups.md) to restore a cluster. A reader's snapshot
serves neither recovery purpose.
