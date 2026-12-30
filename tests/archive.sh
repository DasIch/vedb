#!/usr/bin/env bash
# Run the supplied Cargo command against an isolated AWS Emulator instance.
set -euo pipefail
if [[ ${VEDB_RESOURCES:-} != container ]]; then
    exec ./scripts/with-resources container bash "$0" "$@"
fi
engine=${CONTAINER_ENGINE:-docker}
tmp=$(mktemp -d)
container=
cleanup() {
    if [[ -n "$container" ]]; then "$engine" rm -f "$container" >/dev/null; fi
    rm -rf "$tmp"
}
trap cleanup EXIT
"$engine" build --iidfile "$tmp/image" - < tests/emulator.Dockerfile
container=$("$engine" run -d -p 127.0.0.1::9297 "$(cat "$tmp/image")" -a off)
binding=$("$engine" port "$container" 9297/tcp)
[[ "$binding" =~ ^127\.0\.0\.1:[0-9]+$ ]] || { echo "Unexpected emulator binding: $binding" >&2; exit 1; }
export VEDB_TEST_EMULATOR_CONTAINER="$container"
export VEDB_TEST_EMULATOR_PORT=${binding##*:}
export AWS_CA_BUNDLE="$tmp/ca.pem"
for _ in {1..60}; do
    if "$engine" cp "$container:/root/.aws/emulator/9297/ca.pem" "$AWS_CA_BUNDLE" 2>/dev/null; then break; fi
    sleep 1
done
export VEDB_TEST_ARCHIVE_BUCKET="vedb-$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
curl -q -fsS --noproxy '*' --cacert "$AWS_CA_BUNDLE" --retry 5 --retry-connrefused \
    --aws-sigv4 aws:amz:us-east-1:s3 -u test:test -X PUT \
    "https://$binding/$VEDB_TEST_ARCHIVE_BUCKET"
"$@"
