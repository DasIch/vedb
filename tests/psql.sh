#!/usr/bin/env bash
set -euo pipefail

tmp=$(mktemp -d)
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

psql -XAtc 'SELECT 1' >"$tmp/result"
printf '1\n' | diff -u - "$tmp/result"

# One psql session. Check the error before the next query resets SQLSTATE.
psql -XAt >"$tmp/result" <<'SQL'
SELECT * FROM unsupported;
\echo :SQLSTATE
SELECT 42;
SQL
printf '0A000\n42\n' | diff -u - "$tmp/result"
