# Run a three-server cluster

Each server has a vote. Two voters must agree to make progress. The
leader serves primary SQL traffic and the other two can serve read-only
queries. Each server needs its own persistent directory.

## Start a local cluster

Use a trusted host. All ports in this example accept unauthenticated
loopback traffic. Choose a unique nonzero unsigned 64-bit cluster ID.

**Set `VEDB_BOOTSTRAP=1` only on the first launch of the three original
voters.** Remove it from restart commands. Bootstrapping an empty volume
again can recreate a voter that has forgotten its votes.

```sh
cargo build --locked
for id in 1 2 3; do
  VEDB_CLUSTER_ID=71023 VEDB_BOOTSTRAP=1 VEDB_NODE_ID=$id VEDB_PEERS=56001,56002,56003 \
    VEDB_DATA_DIR="./voter-$id" VEDB_PORT=$((55000 + id)) \
    VEDB_REPLICA_PORT=$((57000 + id)) target/debug/vedb &
done
```

After the election, find the primary. Errors on the other ports are expected.

```sh
for port in 55001 55002 55003; do
  if psql -d postgres -XAt -h 127.0.0.1 -p "$port" -c 'SELECT 1'; then
    echo "Primary on $port"
    break
  fi
done
```

To stop this local example, stop the three background jobs in the shell
where you started them. On restart, use the same cluster ID, ordered peer list, node slot (1–3)
and data directory. VEDB checks the local `member` file and replays its
journal. Keep them together. Never copy or roll back an individual voter.

## Route queries

| Port | Who accepts new connections | What the client sees |
| --- | --- | --- |
| `VEDB_PORT` (55001–55003 above) | Leader | Each statement waits for a new Raft entry to commit and apply. Even reads need a majority and grow the journal. |
| `VEDB_REPLICA_PORT` (57001–57003 above) | Followers | Each statement sees locally applied commits. Reads can lag or go backwards after reconnecting elsewhere. |

Replica sessions stay read-only even after promotion. Writes fail with
`25006`. Use `SHOW vedb_applied_index` on either port to check local progress.

## Failover

1. Reconnect if login fails with `57P03` or the former primary closes a
   session with `08006`. Use the probe above to find the new leader.
2. Wait for the new leader to abort unfinished transactions through Raft.
3. **If a commit reply was lost, check the data before retrying.** The
   transaction may have committed. VEDB never replays SQL and a retry
   can duplicate rows.

If two servers are unavailable, restore connectivity or restart intact
members. A single journal can lack acknowledged writes. If the majority
is permanently lost, [restore a separate cluster](backups.md#restore-a-cluster).
Never bootstrap to repair a partition or reuse a cluster ID for recovery.

## Move leadership for maintenance

Set `VEDB_TRANSFER=1` on voters that may initiate a transfer. This creates
a private Unix socket at `admin/transfer` under the data directory. Keep
the directory private and the socket path short.

As the server user on the current leader, pass its directory and the
target's full member ID (first field of the target's `member` file).
This example targets original member 2.

```sh
target/debug/vedb transfer-leadership /data/voter1 2
```

Choose another voter and wait for any membership change to finish.
The leader finishes the active statement, disconnects primary clients
and pauses new work, replacements and idle time fences. It confirms a
majority and waits for the target to catch up before requesting an election.

Success means the old leader saw the target win a newer term. The drain
lasts up to 30 Raft ticks (normally 1.5 seconds). Server and client timeouts
are four and five seconds. An election can finish after a timeout.
Follow the [failover steps](#failover) even if the command fails.

## Run on separate hosts

Use three ordered `ID@IP:PORT` entries to require mutual TLS between
voters. Configure [SQL authentication](server.md) separately. On host 1
of a new cluster, set these variables before starting the server.

```sh
export VEDB_CLUSTER_ID=71023 VEDB_NODE_ID=1 VEDB_BOOTSTRAP=1
export VEDB_PEERS=1@192.0.2.1:5600,2@192.0.2.2:5600,3@192.0.2.3:5600
export VEDB_PEER_CA=/run/vedb/peer-ca.pem
export VEDB_PEER_CERT=/run/vedb/peer-chain.pem
export VEDB_PEER_KEY=/run/vedb/peer-key.pem
```

Use reachable IPv4 or bracketed IPv6 addresses. Ports may repeat on
different hosts. Set `VEDB_NODE_ID` to 2 and 3 on the other hosts.
Remove `VEDB_BOOTSTRAP` after the first launch.

- Use a dedicated peer CA and separate PEM keys and certificates for
  each voter. Restrict access to the peer hosts and protect private keys.
- Issue each certificate for client and server use with one DNS name
  in the subject alternative name field, `peer.<full-member-ID>.cluster-<cluster-ID>.vedb`.
  Host 1 uses `peer.1.cluster-71023.vedb`.
- VEDB records the transport and addresses on disk. Plaintext voters
  cannot join. To restore with TLS, pass the endpoint list to
  `archive-restore` and issue certificates for the new cluster ID.
- Rotate keys one voter at a time. Replace the PEM files, restart and
  wait for quorum and catch-up. To change CAs, first deploy both roots
  everywhere, then replace certificates, then remove the old root.

For [Kubernetes](../deploy/kubernetes/README.md), a TLS peer can bind a
local IP with `VEDB_RAFT_HOST` while keeping the advertised Service address
on disk. VEDR peer frames run inside TLS. Use the same build on all members.

## Replace a lost volume

Keep two surviving voters available. When the leader retains the full log
from an empty database, Raft can stream it directly. For a restored cluster
or a missing log prefix, install an archive snapshot before starting the
replacement.

1. Stop the lost member and keep its old volume out of service permanently.
2. For TLS peers, choose an unused member ID above 3 with the same
   remainder modulo 3 as the original slot. For instance, change `2@`
   to `5@`, keep the address and issue a certificate for 5. Restart
   survivors with the new list. Plan for a write outage during restarts.
3. Configure an empty directory in the same slot (`VEDB_NODE_ID=2` in the
   example) with bootstrap disabled. Loopback clusters assign a fresh
   member ID automatically. If the prefix is missing, follow the
   [snapshot procedure](#install-an-archive-snapshot) below.
4. Start the receiver. The majority admits the new member as a learner,
   streams the remaining log and
   promotes it to voter. If interrupted, restart with the same directory.
   Wait for replica SQL or a successful primary query on the replacement
   before stopping another voter.

## Install an archive snapshot

Use this for [restored clusters](backups.md#start-the-restored-voters)
and for a disconnected member that needs entries older than the leader
retains. Check that all three slots run the same build. Keep
the receiver stopped. For a returning follower, use its existing directory
and full member ID. Never reuse a lost voter's ID on an empty volume.

1. Enable [archiving](backups.md) and `VEDB_TRANSFER=1` on the primary.
   Keep the verified base and all following archive objects available
   through installation. At the primary, as the server user, run

   ```sh
   vedb snapshot-handoff /data/voter1 handoff.bin
   ```

   The private admin socket captures the applied position, term, committed
   membership, retired IDs, history and state digest. This briefly pauses
   the voter while it hashes the state. Bound the image with
   `VEDB_RESTORE_BYTES` (64 MiB by default). Use a new output filename.
   Transfer the file privately over an authenticated channel to the
   receiver. Its checksum detects damage. Trust only a current handoff
   from your primary.

2. Set the receiver's `VEDB_DATA_DIR`, `VEDB_NODE_ID`, `VEDB_PEERS`,
   `VEDB_CLUSTER_ID` and matching archive bucket, history and read
   credentials. For example, with a retained base at index 42, run

   ```sh
   vedb install-snapshot 42 handoff.bin
   ```

   The command verifies the base, replays contiguous archived entries
   through the handoff and checks the resulting image. Open writers stay
   open. Budget additional memory for replay and disk for a separate
   generation. A missing object or upload lag blocks installation. Keep
   serving on the majority and retry after archive recovery. For a stale
   position, obtain a newer handoff beyond the receiver's log. Repeat if
   the leader's retained suffix moves past the handoff.

3. After successful installation, start the receiver with normal voter
   credentials and bootstrap disabled. Keep read access to the chosen
   base and bridge entries for upload verification, or configure a newer
   verified `VEDB_ARCHIVE_BASE`. Check replica or primary SQL for a
   write committed after the handoff. A returning voter keeps its vote.
   A new member enters as a learner and must catch up before promotion.

The `member` file switches atomically to `snapshot.<index>`. If interrupted,
check it for the expected `snapshot <index>` marker. Restart normally
if published, otherwise retry installation in the same directory.
Keep the entire directory together, including prior generations. An
installed volume requires the new binary. Never edit the marker or
restore an older volume to downgrade.
