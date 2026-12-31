# ADR 024: Format upgrades

Status: Accepted · Area: Operations

## Decision and rationale

Version consensus commands, WAL, pages and backup formats. Separate software deployment from format activation. Classify each format change and declare its last safe downgrade point and PITR boundary before rollout.

- **Rolling-compatible:** New binaries read the old format and keep writing it during mixed-version operation. Activate the new format through a Raft-committed capability epoch after checking voter and recovery-tool compatibility. Keep recovery readers for the retention window. Incompatible binaries must refuse participation after activation.
- **Migration-required:** Quiesce writes and perform a coordinated offline migration when mixed-format operation is unsafe. Verify a restorable pre-migration backup and archive through the cutover. If migration starts a new recovery chain, retain the old chain and matching recovery tooling for pre-cutover targets and create and verify a new base before reopening writes. Record the history and position on each side so operators can select the right chain.

## Alternatives considered

Automatic conversion at process startup can strand older voters. Requiring every format change to be online imposes mixed-format support even for rare incompatible rewrites.

## Review gate

During a mixed-version rollout, transfer leadership and confirm writes stay in the old format until activation. Restore from an old base through new WAL and reject incompatible downgrade before writing. For an offline cutover, interrupt the migration, exercise the documented recovery path, and restore independently to targets on both sides of any chain boundary.

## References

- <https://raft.github.io/raft.pdf>
- <https://www.postgresql.org/docs/18/continuous-archiving.html>
- <https://github.com/zalando/postgres-operator/blob/master/docs/administrator.md#minor-and-major-version-upgrade>

## VED1 to VED2 is migration-required

The original VED2 release changed the WAL magic and prefixed every Raft
peer frame with the same four bytes. A VED1 receiver reads that prefix as an oversized message.
A VED2 receiver requires the prefix before reading the length. Mixed voters
cannot replicate or vote together. Keep the old deployment fenced throughout
cutover because two independent quorums could otherwise accept writes.

1. Quiesce clients, stop all voters and disable automatic restarts. Archive
   every complete data directory through cutover, including member identities.
   Record the cluster and member IDs, binary version, final WAL segment and
   byte offset per volume. Verify recovery from copies with the old binary
   on an isolated network. Keep the originals and matching tools.
2. Run `vedb upgrade /path/to/old /path/to/new` on each stopped volume
   using the new binary and a fresh destination. The converter locks the
   source, preserves Raft terms, indexes, membership and transaction outcomes,
   and omits only an incomplete final frame. If interrupted or unsuccessful,
   discard the destination and retry from the intact source. Never remove
   `incomplete.wal` manually.
3. Before allowing writes, archive the converted volumes as a new base.
   Record the corresponding VED2 positions and verify an isolated restore
   with the new binary, including election and committed row visibility.
   Point every `VEDB_DATA_DIR` at its converted volume with the same peer
   configuration. Start all members with the new binary and reopen traffic.

The last safe rollback is before accepting writes on VED2. Stop all new
processes and restart the entire old deployment from its VED1 volumes.
Older binaries reject VED2 frames. No reverse conversion is provided.
WAL byte offsets change, so keep separate recovery chains. Use the old
base, archive and reader for pre-cutover restores and the verified VED2
base and VED2 archive thereafter. Never splice segments across the boundary.
Local restart replays the journal. [Archive recovery](../../README.md#archive-inspection)
supports an inclusive SQL commit position or UTC microsecond target from
a verified base under [ADR 021](021-point-in-time-recovery.md). Earlier
pre-time bases support position targets. VED2 journal magic is independent
of the peer generation. VED3 and earlier peers require the separate
[timed WAL cutover](../../README.md#timed-wal-cutover).

### VED2 encoding

The checksummed frame body remains a length-delimited Raft hard state and
entries. Empty normal entries remain no-ops and membership entries retain
their Raft encoding. A raw command starts with version 1
and an opcode, each one byte. Integers below are little-endian u64 unless
specified otherwise.

| Opcode | Body in order |
| --- | --- |
| 1 | Database ID, page number, versioned page |
| 2 | Database ID, page number, versioned page, writer ID |
| 3 | Writer ID to commit |
| 4 | Writer ID to abort |
| 30 | Activate format epoch 2 (one byte, value 2) |

A versioned page starts with one version byte (1), followed by the original
4096-byte image with LSN, count, relation and column names, slots and tuples.
Only the offline VED1 reader interprets legacy lengths and suffixes, including
images without database IDs. Unknown versions fail recovery before tail
repair or campaigning, even in an uncommitted suffix.

## Rolling format epoch 2

The VED4 baseline can roll to epoch 2 with unchanged VED2 journal, VEA1
archive envelope, VEM1 manifest and version 1 pages. See the [operator
procedure](../../README.md#rolling-format-activation). The epoch covers
SQL commit checksums. A future incompatible page layout needs its own
migration or separately authorized epoch. Reserve opcode 31 for future
logical capture activation and opcodes 32 and above for physical redo
extensions. Unknown opcodes remain invalid.

| Reader | Peer frames | SQL commit tags | Retained bases |
| --- | --- | --- | --- |
| Previous VED4 voter and tools | VED4 | 1, 2 | VEC1–3 |
| Upgraded voter and tools, before activation | VED4, VED5 | 1, 2 until activation | VEC1–4 |
| Upgraded voter and tools, after activation | Capable peers only | 4 required for subsequent commits | VEC1–4 with contiguous WAL |

Tag 1 is the raw command version. Tag 2 wraps a commit with its UTC
microsecond label followed by a raw opcode 1 or 3 command. Tag 3 carries
only a UTC fence label. Tag 4 adds a little-endian u32 CRC32 of the raw
command between the label and that command. Fences, provisional images,
aborts, membership changes and no-ops keep their encodings. The activation
record is neither a SQL commit nor a time fence. It may fall between a
provisional image and the corresponding commit.

VED4 protobuf message field 1000 advertises a reader (1), a reader with
local activation requested and recovery executable verified (2), or
protected traffic (3). Its absence denotes a legacy peer. Only an idle
leader with a stable three-voter configuration can propose the unique
activation record. It requires its own request and successful append
responses carrying 2 from both other current voter IDs in its term at the
exact applied log tip. Raft still determines commit. The first activation
append and traffic sent after activation use VED5 framing with value 3,
which legacy listeners reject. Activated voters ignore peers lacking
capability, including join requests. Compatible lagging voters can still
send VED4 while catching up.

The last guaranteed downgrade point precedes the activation proposal.
Even a local uncommitted activation entry makes old recovery fail closed.
Only committed application changes SQL writes. Retain the new recovery
binary for the entire history. VEC1 lacks time, VEC2 carries the last
commit label and VEC3 marks an inclusive time fence. VEC4 prefixes VEC2
or VEC3 with the four bytes `VEC4` to preserve activation across a new
seed. A retained earlier base crosses activation by replaying the
contiguous suffix in the same history.

Run `python3 tests/upgrade.py VED1 VED4 CURRENT` with executable paths
built from revisions `71be613`, `2688719` and the candidate. The drill
interrupts the offline converter with a bad tail, restores independent
copies with each generation, transfers leadership in a mixed cluster
and attempts a downgrade after activation. The archive test in
`src/archive/replay.rs` exercises both restore targets with the AWS Emulator.

## Transactional catalog records

The [rolling catalog upgrade](../upgrades.md#transactional-catalog) uses the
first Raft catalog command as its capability switch. Field 1001 on peer
messages advertises a catalog reader (1) or protected traffic (3). VED6
frames protect the first append and traffic after application. A switched
member ignores peers without catalog support. Earlier binaries cannot read
these frames, catalog records or VEC5 bases. The server executable includes
the recovery reader. Operators must retain a matching copy before enabling
these statements. The checksum epoch and its activation remain independent.

Raw opcode 32 is an autocommit catalog row. Opcode 33 prefixes the row with
its transaction's writer ID. Both encode the database ID, root page number
and expected schema version as little-endian u64 values, followed by the
old name, new name and column, each with a one-byte length. An empty old
name allocates a new relation with expected version zero. An empty new name
drops it. Otherwise the change renames it. The row's log position gives its
new version. The original autocommit CREATE image imports a legacy binding
with version one plus its root page number. New physical pages identify
their relation by `#` followed by its immutable decimal root page number.
An existing page keeps its physical identity across renames.

VEC5 prefixes a VEC2–4 base with the magic, little-endian u64 catalog byte
length and ordered catalog changes. Each change includes its version and
writer ID (zero for autocommit), a one-byte payload length and the catalog
row. The base's outcome map governs both catalog and data visibility.
An older base can cross the switch by replaying the contiguous suffix.

## Typed heap pages

The [typed row cutover](../upgrades.md#typed-rows) uses the first typed
catalog or image entry as the committed capability switch. Field 1003 on
peer messages advertises a typed reader (1) or protected traffic (3).
VED8 protects the first append and traffic after application. A switched
member ignores peers without typed support. The catalog and checksum
switches remain independent.

Catalog opcodes 32 and 33 and VEC5 retain their framing. A bare column
name denotes one int4. A descriptor starting with `!` lists comma-separated
fields in ordinal order. Each field starts with a type byte followed by
its name. The type bytes `s i l b t x` mean int2, int4, int8, bool, text
and bytea respectively. The physical page repeats the descriptor at byte
74. A rename preserves the root and descriptor.

A version 2 image sets the high bit of the little-endian slot count.
Slots are little-endian u16 offsets in insertion order, with tuples packed
backwards. Each tuple starts with one NULL bit per field, least significant
bit first. NULL occupies no payload bytes. Fixed fields use PostgreSQL
binary network byte order. UTF8 and bytea carry a little-endian u16 byte
length and raw bytes. The first NULL on an existing int4 table allocates
a version 2 continuation page. Earlier pages remain version 1. Checkpoints
retain each page version and restore the switch from the images.

Run `python3 tests/upgrade.py --typed PREVIOUS CURRENT` with executable
paths for 30901ce and the new build. This transfers leadership between
mixed readers before activation, checks typed CREATE is blocked, upgrades
the last voter and writes a NULL. It then verifies downgrade refusal and
both old and typed rows after a current-binary restart.

## Table access records

[Table access activation](../upgrades.md#table-access) uses field 1002
(reader 1, protected 3) and VED7 framing for the first append and
post-activation traffic. When typed rows are active, VED8 carries both
capabilities. Table access also requires catalog support. The first
access record persists this decision, including for aborted transactions.

In opcodes 32 and 33 and the VEC5 catalog section, an access record adds
byte 0x80 immediately before the old name length and ten bytes after
the column descriptor. These are an operation (1 owner, 2 grant, 3 revoke),
privilege bits (1 SELECT, 2 INSERT, 3 both, 7 ALL, 0 for owner), and a
little-endian u64 cluster role ID. Zero denotes PUBLIC on grants and
revocations. Authenticated CREATE includes an owner. Later access changes
use identical old and new names, scoped by database, root and version.
The previous encodings remain valid for unowned CREATE, rename and drop.

## Row updates

Field 1006 advertises reader (1) or protected (3) support. VEDB framing
protects the first update append and subsequent traffic. The first applied
update activates both this format and typed pages. The [upgrade boundary](../upgrades.md#row-updates)
includes provisional writes.

Version 1 opcodes 40 (autocommit) and 41 (provisional) encode a one-byte
count from 1 through 64, then database, newly allocated target page and
writer (zero for autocommit) as little-endian u64 values. The typed page
image precedes the sorted home list. Each target slot maps by ordinal to
a little-endian u64 home page and u16 slot. Allocation never reuses a
page or slot, so a page fixes the database and relation incarnation and
the allocation generation is always zero. The home directory stores
direct targets in redo order. Each older target and the original tuple
remain immutable undo images. Aborting changes only writer visibility.

VECU wraps the existing checkpoint. It stores each immutable target as
its update record in physical allocation order among ordinary page images.
Recovery rebuilds the home directory and uses the existing outcome map
for all versions. Target pages never enter the table scan list.

Run `python3 tests/upgrade.py --update PREVIOUS CURRENT` with executable
paths for a2a388e and the new build to exercise mixed-reader gating,
transfer, downgrade refusal and restart.

## Numeric columns

The [numeric cutover](../upgrades.md#numeric-columns) extends typed
descriptors with `n` for numeric. A non-NULL numeric uses a little-endian
u16 byte length followed by canonical decimal text, retaining fractional
zeros, or the three bytes `NaN`. The catalog, page and VEC5 framing remain
unchanged. The first numeric descriptor activates a separate capability.
Peer field 1009 advertises a reader (1) or protected traffic (3). VED9
protects the first append and subsequent traffic after committed application.
Older voters reject the frame and cannot decode the new descriptor.

Run `python3 tests/upgrade.py --numeric PREVIOUS CURRENT` with a previous
binary built from f867db9. This checks mixed-reader leadership transfers,
refusal before upgrade, activation, downgrade refusal and restart.

## Timestamp fields

The typed descriptor bytes `d` and `u` denote timestamp and timestamptz.
Both use signed big-endian i64 microseconds since 2000-01-01. The first
stores the local date and time and the second stores an instant in UTC.
Recovery never needs session settings or time zone data to interpret
stored bytes.

The first temporal descriptor requires reader capability 1007 from every
voter. The first append and subsequent traffic use protected value 3 and
VEDC framing. Checkpoint restore recognizes the descriptor in page images.
Run `python3 tests/upgrade.py --temporal PREVIOUS CURRENT` with the
pre-temporal typed server and current binary to test mixed readers,
leadership transfer and downgrade refusal.

## Sequence reservations

The [sequence rollout](../upgrades.md#sequences) uses field 1008 with
reader value 1 and protected value 3. VEDD frames protect the first append
and subsequent traffic after activation, including the other active
capabilities. Sequence declarations also require typed and catalog support.
Catalog descriptors prefix the ordinary column encoding with
`!@column/start/increment/cache;` in decimal. Zero denotes a standalone
sequence. A positive one-based column number denotes BY DEFAULT and its
negative denotes ALWAYS. The root is never reused.

Version 1 opcode 48 commits a reservation independently of SQL writer
outcomes. Its four little-endian words are database and root (u64), then
first and last values (i64). Replay verifies the exact next range.
The timed commit envelope also covers reservations. A VES1 checkpoint
prefix stores the u64 number of allocators followed in database and root
order by those two u64 IDs, a one-byte endpoint presence flag, and the
last reserved i64 or zero when absent. Restoring requires a matching
entry for every sequence root, including aborted and dropped roots.
When both formats are active, VECU wraps VES1. VEDD carries all active capabilities, including numeric and timestamp support for tables with an identity.
Session ranges and currval are volatile.

Run `python3 tests/upgrade.py --sequence PREVIOUS CURRENT` with executable
paths for a2a388e and the new build to check mixed-version rejection,
leadership transfer, downgrade refusal and restart.


## Row deletion

Field 1012 advertises reader (1) or protected (3) support. VEDG framing
protects the first deletion append and later traffic. Applying a deletion
also activates typed pages and the update format. Old readers must be
[upgraded first](../upgrades.md#row-deletion).

Version 1 opcodes 42 (autocommit) and 43 (provisional) use the
[update layout](#row-updates) with a nonempty home list and an empty
typed page. Every byte after the page header must be zero. Each home
receives a tombstone at the page LSN. A visible tombstone ends version
lookup. Older snapshots and readers of aborted changes can still follow
the history to the previous version. VECU checkpoints retain these records
alongside updates, including their original writer IDs.

## Secondary index pages

The [rolling rollout](../upgrades.md#secondary-index-pages) uses VED4
extension 1013. Values 1, 2 and 3 indicate reader support, a verified
request and protection respectively. The primary requires both other
voters to acknowledge its current term and applied prefix with value 2.
The first activation append and traffic after application use VEDH framing.
All earlier feature checks still apply. The standalone server commits
activation locally. The activation command is the three bytes `1,30,3`.

After activation an insert or non-delete update prefixes its version 1
command with byte 5 and a sorted index leaf. The prefix is inside any
timestamp and checksum envelope. The enclosing log entry supplies the
position and checksum protection. A leaf has a one-byte count from 0 to 64
and pairs of little-endian i64 key and u16 slot in strict ascending order.
For an insert slot 0 refers to the appended tuple. For an update the slot
selects a home in the existing update list. NULL and unchanged keys need
no new posting. Replay checks each key against the row image and rejects
missing coverage before installing the page.

VSI1 wraps the prior checkpoint format with the index. All multibyte
fields are little endian. A u16 partition count precedes partitions in
increasing home page order. Each has a u64 page number, a u16 entry
count and sorted leaves of 64 entries each except the last, with direct
home slots. A u16 overflow mask length follows. If positive, it precedes
inclusive i64 low and high keys and one byte per slot, either 0 or 1,
ending at the last set slot. Restore loads the persisted partitions,
checks bounds and verifies coverage against every retained heap version.
Legacy checkpoints still derive the index from validated heap images.

Allow up to 2 MiB extra for a full index in each image plus the existing
[backup staging allowances](../backups.md). An indexed update can add
642 bytes to a command. Run `python tests/upgrade.py --index PREVIOUS CURRENT`
with binaries from 909c9a3 and the new revision. The archive suite covers
replay across activation and recovery from an indexed base.

## Unique constraints

After [upgrading readers](../upgrades.md#unique-constraints), field 1014
advertises reader (1) or protected (3) support. VEDI framing protects
the first constrained catalog append and subsequent traffic, including
when secondary index pages are active. All earlier capability checks apply.

The catalog and typed page header prefix the column descriptor with
`!P` for PRIMARY KEY or `!U` for UNIQUE, after any sequence metadata.
Both refer to the first integer column. The descriptor still fits in
63 bytes. Each checkpoint restores the capability from catalog history,
including aborted and dropped roots. Key locks are local to the leader.

## Savepoints

Field 1015 advertises reader (1) or protected (3) support.
VEDJ framing protects the first marker append and subsequent traffic.
Follow the [reader upgrade](../upgrades.md#savepoints) before first use.

Version 1 opcode 6 carries two little-endian u64 values, the writer
and the target marker position. A zero target starts a savepoint.
A nonzero target invalidates that writer's live groups from the target
onward. Both operations start a fresh group identified by the entry's
log position. RELEASE changes only session state. One final writer
outcome publishes all remaining groups together.

Checkpoints interleave markers with catalog records in log order, using
the reserved writer value 2^64 − 2 and a 16-byte body matching the
command payload. Insert slot owners and update batches carry the group
position where one exists. Recovery reconstructs ownership and rollback
before serving rows. It retains invalidated groups so that physical page
contents, slot addresses and index candidates stay stable.

## Collated indexes

Field 1016 advertises support for both immutable versions of
`vedb_ascii`. Reader (1) and protected (3) follow the catalog protocol.
VEDK protects the first append and subsequent traffic, including when
savepoints are active. The initial typed
page descriptor starts with `!C11` followed by the ordinary text descriptor.
Only the catalog prefix changes. Its digits identify the active and
validated versions respectively. Same-name catalog changes without an ACL
edit are reserved for the transitions from 11 to 21 and from 21 to 11 or
22. Replay retains the original relation and field.

Checkpoints retain these catalog records, including aborted and dropped
definitions. Data and outcome records invalidate the derived tree.
Each reader builds it locally from visible versions using the rules in
[the upgrade procedure](../upgrades.md#collated-indexes).

## Incremental reclamation

Field 1017 advertises purge support with the catalog reader (1) and
protected (3) values. VEDL protects the first append and later messages.
Before the first use, the leader keeps appending ordinary pages until
every voter supports purge, typed tuples and update records in this term.

Version 1 uses the update payload with these additional opcodes.

| Opcode | Operation |
| --- | --- |
| 44, 45 | Replace an obsolete batch with an update or deletion |
| 46 | Append an update page for an insert into a vacant home |
| 47 | Replace an obsolete batch for an insert into a vacant home |
| 49, 50 | Replace an obsolete batch with a provisional update or deletion |

Each replacement names the existing physical page. Its new log position
identifies the generation. The page must follow every referenced home
in allocation order. Replay verifies that every old slot has a committed
successor or belongs to discarded work. The leader checks local pins
before proposal. A follower cancels older conflicting snapshots on apply.
A speculative new writer may roll back without requiring any retired slot.

A checkpoint stores the latest image per physical page. VEP1 and one
byte recording prior delete activation (0 or 1) precede VECU after the
first purge. Restore orders update chains by page log position, rebuilds
reference counts and retains the capability even after all tombstone
pages have been replaced. Each replacement is an independent atomic
step. Replaying a suffix resumes from the applied prefix without a
separate durable queue.

## VEDM overflow payloads

Upgrade the recovery tools and all voters before INSERT or UPDATE can
spill text or bytea. This includes fields over 3,072 bytes and tuples
over 3,956 bytes in total. Re-encoding an old inline field on a
neighboring update can also activate overflow.
Field 1018 advertises reader (1) or protected (3) support. The leader
checks current-term voter acknowledgements before the first overflow
record. VEDM protects that append and subsequent traffic. The last safe
downgrade is before that append, even if its transaction later aborts.
The new reader can recover an older base through that position. Keep
the upgraded PITR reader for the remainder of this history.

Envelope 6 wraps the index envelope or ordinary page command inside the
commit timestamp and checksum, when present. It carries a little-endian
64-bit purge horizon, a byte count of new payloads and each payload as a
16-bit length followed by its bytes. The reserved variable-width length
65535 in a typed text or bytea field introduces a reference. It contains
the creating log position (64 bits), zero-based ordinal (8 bits) and byte
length (16 bits). A reference can be carried forward within one home and
column. Application splits the new payload into immutable 1 KiB chunks.
A later row write reclaims chunks once no live or rollback version
requires them and fences conflicting follower readers.

After activation VEO1 follows any VSI1 index and precedes any VEP1
header. It stores a 64-bit count and each reference without the sentinel,
followed by its payload. Next come a 64-bit retained slot count, the next
sweep cursor and the retained slots in page order. Each cursor and slot
contains a 64-bit page number and a 64-bit slot index. Each foreground
record examines at most 128 slots and 16 subsequent versions per slot,
retaining uncertain owners. Restoring this cursor and owner set preserves
the same sweep order and allocation decisions after restart.
A stale physical tuple may refer to a reclaimed payload only when
discarded or superseded by a committed version. Restore rebuilds the
slot references and checks owners before accepting reads.

## VEDN transactional column changes

Field 1019 advertises reader (1) or protected (3) support for altered
descriptors. The leader requires current-term acknowledgements from
every voter before proposing the first such catalog record. VEDN protects
the append and subsequent traffic. The activation survives rollback
and recovery through catalog history. Follow the
[upgrade steps](../upgrades.md#transactional-column-changes) before use.

The 63-byte descriptor can carry a prefix `!A<defaults>;`. The list
contains one signed decimal int4 per added trailing column, in order,
separated by commas. An integer width change alone has an empty list.
The suffix uses the existing field and integer constraint encoding.
The root keeps the original descriptor. Every later page records its
physical layout, including any columns already materialized. Each
missing trailing field draws its value from the corresponding catalog
default. The logical descriptor chosen during binding survives a
suspended scan.

Integer width changes reuse the existing writer, update images and
outcome. Each page of replacement values targets the same homes with
the same logical integer keys. The provisional catalog version and
all replacement images share the writer's savepoint segment. Promotion
discards an unfinished writer. A committed outcome makes the whole
rewrite visible together. The [commit model](../../specs/commit/README.md)
continues to abstract these provisional records as changes sharing a
single outcome. No new acknowledgement or commit transition is needed.

## VEDO local range partitions

Field 1020 advertises partition reader (1) or protected (3) support.
Require all current-term voter acknowledgements before proposing the
first partition descriptor. VEDO fences the activating append and later
traffic. Rebuild activation from catalog history, including aborted
transactions. Follow the [upgrade procedure](../upgrades.md#range-partitions).

A parent prefixes the ordinary integer-keyed descriptor with `!R`.
A child stores `!B<root>,<low>,<high>;<base>`, using the database-local
decimal parent root, signed decimal bounds and the parent descriptor
without its prefix. Recovery verifies matching parent layout, finite
nonempty disjoint ranges and the 32-child limit. Both use the existing
63-byte descriptor budget.

The parent owns every home and historical index posting. A key change
writes a replacement version under the same home. Its visible key
determines interval membership, so a move inherits the existing writer
outcome and the [commit model](../../specs/commit/README.md) needs no
additional action. No checkpoint or archive side file is required.

## VEDP logical capture

This [rolling-compatible switch](../upgrades.md#logical-capture) uses
field 1021 for reader (1), request (2) and protected (3). The primary
requires matching member, term and applied prefix acknowledgements
from all three requesting voters, stable membership and no open writer.
The append containing the capture barrier and subsequent traffic use
VEDP. Applying the unique command `[1,30,4]` enables capture. Prefix
the checkpoint with `VEL1` from then on, before any index section.

Within the existing time and checksum wrapper, before overflow and index
sections, tag 7 carries a little-endian u16 length and one logical input
for each row mutation batch. Version 1 starts with a version byte,
three little-endian u64 values (database, relation root and binding
version), a byte-length-prefixed catalog descriptor, an operation byte
(`I`, `U` or `D`) and a one-byte row count. The descriptor identifies the
historical field names and types. Each affected row carries its full
before image for updates and deletes and its full after image for
inserts and updates. Each field uses a little-endian u16 byte count
(65535 for NULL) followed by PostgreSQL binary data. Capturing FULL
also preserves old keys when key values change. Recovery checks the
input against the same physical mutation before applying it.

The [commit model](../../specs/commit/README.md) already represents a
committed prefix and a separate writer outcome. The barrier changes no SQL
visibility and the additional data shares the mutation's existing Raft
entry. A decoder follows the writer's savepoint cuts and emits only at
commit. Decoding needs the retained authoritative entries starting at
the barrier. A later checkpoint restores capture mode but cannot replace
discarded decoder history.

## VEDQ unlogged tables

Field 1022 advertises reader (1) or protected (3) support. Require all
voters to acknowledge support in the current term. VEDQ protects the
first append of a catalog descriptor prefixed with `!L` and subsequent
traffic. The suffix uses the existing plain or integer constraint
encoding. Reconstruct activation from catalog history, including aborted
DDL. Follow the [upgrade procedure](../upgrades.md#unlogged-tables).

The catalog root remains empty. No local row, savepoint image or key set
enters shared redo or checkpoint data. The SQL gate publishes private
images after applying any permanent outcome and before admitting the next
statement. The [commit model](../../specs/commit/README.md) still covers
permanent writes. Local images reset on failover, outside its durability
guarantee.

At orderly shutdown the primary writes a private VUL1 image with member
ID (zero for standalone), term, applied index and table count. Each table
records database ID, root, row count and nullable length-prefixed
fields in catalog order. Timestamp and timestamptz use signed big-endian
microseconds since 2000-01-01 (UTC for timestamptz), preserving instants
outside the SQL text parser’s year range. Other fields use UTF-8 text.
Lengths use little-endian u32 with all bits set
for NULL. Other integers use little-endian u64. A trailing CRC32 covers
all preceding bytes. Consume the file once and sync the directory before
admission. Accept only the same member and applied position, accounting
for the standalone campaign barrier, and only the immediately following
leader term. Fail closed to empty local tables when continuity, checksum
or memory admission fails.
