# ADR 022: Access control

Status: Accepted · Area: Operations

## Question

Which identities are trusted?

## Recommendation and rationale

Use established TLS and SCRAM libraries for PG clients, mutual TLS for nodes, and distinct least-privilege archive roles. Separate SQL roles, replication identities and archive storage credentials. A node certificate authenticates the peer; committed Raft membership determines voting authority. Enforce object privileges in the binder and execution paths.

### Catalog visibility

Match PostgreSQL 18 visibility by default for each catalog and information
schema view. In particular, a role can discover names in pg_class without
permission to read the table. Preserve PostgreSQL's restrictions on
sensitive fields and data access. Offer stricter metadata filtering only
as an explicit opt-in. This supersedes the earlier default of hiding
ungranted relations. Before rollout, document the newly visible metadata.

Compare pg_class, pg_attribute, pg_attrdef and information_schema through
libpq as owner, administrator and unrelated role before grant, after grant
and after revocation. Check actual SELECT and INSERT authorization separately.

### Client authentication scope

Support modern PostgreSQL 18 client authentication methods. Exclude
deprecated or insecure methods from required compatibility, including MD5,
cleartext password exchange over unencrypted connections and unauthenticated
trust. Record each method, transport and prerequisite in the release matrix.
Verify success, rejection and prevention of unintended fallback against
equivalently configured servers. This scope leaves local development
configuration and Raft peer authentication unchanged.

## Alternatives not recommended now

Trusting the private network conflates clients and voters; a shared administration credential expands backup deletion risk.

## Review gate

Verify SQL credentials cannot authorize replication, a node certificate alone cannot confer a vote, and an uploader cannot delete archived WAL. Exercise credential rotation and privilege revocation between SQL statement preparation and execution.

## References

- <https://www.postgresql.org/docs/18/client-authentication.html>
- <https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html>
