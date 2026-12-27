# ADR 032: Access control

Status: Accepted · Area: Operations

## Question

Which identities are trusted?

## Recommendation and rationale

Use established TLS and SCRAM libraries for PG clients, mutual TLS for nodes, and distinct least-privilege archive roles. Separate SQL roles, replication identities and archive storage credentials. A node certificate authenticates the peer; committed Raft membership determines voting authority. Enforce object privileges in the binder and execution paths.

## Alternatives not recommended now

Trusting the private network conflates clients and voters; a shared administration credential expands backup deletion risk.

## Review gate

Verify SQL credentials cannot authorize replication, a node certificate alone cannot confer a vote, and an uploader cannot delete archived WAL. Exercise credential rotation and privilege revocation between SQL statement preparation and execution.

## References

- <https://www.postgresql.org/docs/18/client-authentication.html>
- <https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html>
