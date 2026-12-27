# VEDB

Run `cargo run` and connect from another terminal with stock PostgreSQL tools.

```sh
PGHOST=127.0.0.1 PGPORT=55432 psql -XAtc 'SELECT 1'
```

Set `VEDB_PORT` to change the server port. The server binds only to IPv4
loopback and accepts local connections without authentication or encryption.

The simple query protocol supports a single `SELECT` of a decimal integer
from 0 through 2147483647, with an optional trailing semicolon. Unsupported
SQL returns an error and leaves the session ready for another query.

Run `cargo test --locked` for unit tests. With `psql` on PATH, run
`cargo build --locked && bash tests/psql.sh` for the acceptance test.
It starts a temporary server on an available port and deliberately issues
one unsupported query to check error recovery.
