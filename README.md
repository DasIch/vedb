# VEDB

On Apple Silicon, put `protoc` 3.x on PATH for the Raft build (tested with 3.21.12).
Run `cargo run` and connect from another terminal with stock PostgreSQL tools.

```sh
PGHOST=127.0.0.1 PGPORT=55432 psql -XAtc 'SELECT 1'
```

Set `VEDB_PORT` to change the server port. The server binds only to IPv4
loopback and accepts local connections without authentication or encryption.

Set `VEDB_DATA_DIR` to choose a data directory (default `./vedb-data`).
Use one server per directory. Startup replays the single voter's journal
before accepting queries. The journal grows without compaction.

The simple query protocol accepts one statement per request. Each write
autocommits after Raft persistence, commitment and local application.
For example, run these statements in an interactive psql session.

```sql
CREATE TABLE numbers (answer integer);
INSERT INTO numbers VALUES (42);
SELECT answer FROM numbers;
SELECT * FROM numbers;
```

Tables have one signed int4 column. Names are unquoted ASCII identifiers
starting with a letter, up to 63 bytes. Literal `SELECT` accepts nonnegative
int4 values. Explicit transaction blocks are unsupported.

Run `cargo test --locked` for unit tests. With `psql` on PATH, run
`cargo build --locked && bash tests/psql.sh` for the acceptance test.
It starts a temporary server on an available port and deliberately issues
one unsupported query to check error recovery. It also kills the server
after an acknowledged insert and checks the column and row after restart.
