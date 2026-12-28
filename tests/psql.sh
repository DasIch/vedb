#!/usr/bin/env bash
set -euo pipefail

tmp=$(mktemp -d)
export VEDB_DATA_DIR="$tmp/data"
start_server() {
    : >"$tmp/server"
    VEDB_PORT=0 target/debug/vedb >"$tmp/server" &
    pid=$!
    trap 'kill "$pid" 2>/dev/null || true; wait "$pid" || true; rm -rf "$tmp"' EXIT

    export PGHOST=127.0.0.1 PGDATABASE=postgres PGUSER=postgres PGCONNECT_TIMEOUT=5
    for _ in {1..100}; do
        PGPORT=$(sed -n 's/^Listening on 127\.0\.0\.1://p' "$tmp/server")
        if [[ -n "$PGPORT" ]]; then break; fi
        sleep 0.05
    done
    export PGPORT="${PGPORT:?server failed to start}"

}
start_server

psql -XAtc 'SELECT 1' >"$tmp/result"
printf '1\n' | diff -u - "$tmp/result"

# One psql session. Check the error before the next query resets SQLSTATE.
psql -XAt >"$tmp/result" <<'SQL'
SELECT 2 + 3 * 4 AS "MixedCase";
SELECT $$inside;literal$$;
CREATE EXTENSION IF NOT EXISTS vedb;
\echo :SQLSTATE
SELECT 42;
SQL
printf '14\ninside;literal\n0A000\n42\n' | diff -u - "$tmp/result"

psql -XAt -v ON_ERROR_STOP=1 >"$tmp/result" <<'SQL'
CREATE TABLE numbers (answer integer);
INSERT INTO numbers VALUES (42);
SQL
printf 'CREATE TABLE\nINSERT 0 1\n' | diff -u - "$tmp/result"

kill -KILL "$pid"
wait "$pid" || true
start_server
psql -XA -P footer=off -v ON_ERROR_STOP=1 >"$tmp/result" <<'SQL'
SELECT * FROM numbers;
SELECT answer FROM numbers;
SQL
printf 'answer\n42\nanswer\n42\n' | diff -u - "$tmp/result"
