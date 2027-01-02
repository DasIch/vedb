# PostgreSQL 18 client authentication matrix

[ADR 022](adr/022-access-control.md#client-authentication-scope) covers SQL
clients. The [server configuration](server.md) for Raft peers is independent.
The PostgreSQL [authentication rules](https://www.postgresql.org/docs/18/auth-pg-hba-conf.html)
select a method. The client can additionally restrict it through
[libpq connection parameters](https://www.postgresql.org/docs/18/libpq-connect.html#LIBPQ-CONNECT-REQUIRE-AUTH).

Run `.venv/bin/python -m pytest -v tests/diff_auth.py` after
`./scripts/doctor --bootstrap --check visibility --check quality`.
The [comparisons](../tests/diff_auth.py) use disposable PostgreSQL 18 and
VEDB servers, separate owner and reader credentials, and stock libpq from
the pinned psycopg binary package. The visibility job runs these tests.
Reconcile the test IDs below with [#309](https://github.com/DasIch/vedb/issues/309)
on the release build. Pending rows block [#337](https://github.com/DasIch/vedb/issues/337).

| Method | Transport and prerequisites | Comparison |
| --- | --- | --- |
| scram-sha-256 with channel binding | TCP, verified TLS server certificate, SCRAM verifier and libpq with channel binding | `test_login[scram-sha-256-require]` and `test_login[scram-sha-256-prefer]`, rejection in `test_binding_mismatch` |
| scram-sha-256 without binding | TCP, verified TLS server certificate and SCRAM verifier | `test_login[scram-sha-256-disable]` |
| reject | TCP without TLS to a listener requiring TLS | `test_server_rejection` cases `plaintext`, `binding-without-tls` and `plaintext-retry` for both methods |
| password | Verified TLS and a server configured to request a password | `test_login[password-prefer]`, `test_login[password-disable]` and `test_no_password_fallback[password]` |
| cert | TLS, trusted client CA, client certificate and role mapping | Exact common name mapping in `test_login[cert-prefer]` and `test_client_cert_rejection` |
| gss | TCP with Kerberos credentials, service keytab and principal map | Pending GSSAPI support and test realm |
| sspi | TCP, Windows SSPI and mapped account | Pending Windows provider and runner |
| oauth | Verified TLS, issuer, validator and libpq token acquisition | Pending provider and validator |
| ldap | Verified TLS client connection and protected directory bind | Pending directory provider and test directory |
| pam | Verified TLS and configured PAM service | Pending PAM integration and service |
| radius | Verified TLS, protected RADIUS service and shared secret | Pending RADIUS integration and service |
| peer | Unix socket, kernel credentials and user mapping | Pending SQL socket transport and mapping |
| ident | TCP and a trusted ident service on the client host | Pending method selection and trusted fixture |

For each successful login, the server must report the reader's identity
through `pg_stat_activity`, return the granted row and reject an insert with
`42501`. The server rejection tests check `28P01` for the wrong password and
unknown role, then exercise a failed TLS login with a plaintext retry
(`28P01`, `28000` in order). Requiring binding without TLS reaches the
listener's TLS rejection. The fixture runs each rejection against both
`scram-sha-256` and `password`, with the method appended to its case ID.
With [password mode](server.md#choose-the-sql-authentication-method),
`test_no_password_fallback` also verifies that clients requiring SCRAM
or channel binding refuse the connection.

In [certificate mode](server.md#choose-the-sql-authentication-method),
`test_client_cert_rejection` checks missing credentials, a certificate
for another role, a matching certificate for an unknown role and plaintext
connections. Each must fail with `28000`. An untrusted issuer fails during
TLS. Clients requiring SCRAM or channel binding must refuse the connection.
The VEDB fixture also rejects duplicate common names to avoid an ambiguous
role mapping. Custom name maps remain outside this comparison.

`test_binding_mismatch` connects stock libpq to each disposable server
over two verified loopback TLS connections with different certificates.
Both connections must complete TLS and libpq must select SCRAM-SHA-256-PLUS.
The fixture forwards the startup and authentication messages unchanged.
Both servers must reject the binding with `28000` for the reader and an
absent role, whether the client requires or prefers binding. This is
distinct from a bad password on a matching channel (`28P01`).

`test_certificate` checks the server hostname and trust root.
`test_require_auth` checks that libpq refuses SCRAM when restricted to
password, md5, none, gss, sspi or oauth. These client failures occur before
a server SQLSTATE. They give no evidence of successful provider logins.

Before marking a pending row complete, provision equivalent endpoints.
Repeat the role, grant and denial checks, compare bad credentials and
rejected fallback including all returned SQLSTATEs, and check certificate
and channel-binding failures where applicable. Keep provider failures
separate from the SCRAM controls.

## Exclusions under ADR 022

| Method | Transport | Reason |
| --- | --- | --- |
| md5 | Any | Deprecated password authentication |
| password | Unencrypted TCP | Exposes a reusable password |
| trust | Any | Accepts a claimed identity without proof |

Only the private PostgreSQL bootstrap socket uses trust in this fixture.
The tests leave local development authentication unchanged.
