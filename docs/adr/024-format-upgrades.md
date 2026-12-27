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
