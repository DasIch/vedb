#!/bin/sh
set -eu
# Pin the signed package indexes in both stages. Only snapshot archives
# may outlive their Valid-Until time. Keep Release signature checks enabled.
rm /etc/apt/sources.list.d/debian.sources
cat > /etc/apt/sources.list <<'EOF'
deb [check-valid-until=no] https://snapshot.debian.org/archive/debian/20261220T000000Z/ bookworm main
deb [check-valid-until=no] https://snapshot.debian.org/archive/debian-security/20261220T000000Z/ bookworm-security main
EOF
apt-get update -o APT::Update::Error-Mode=any
apt-get install -y --no-install-recommends "$@"
rm -rf /var/lib/apt/lists/*
