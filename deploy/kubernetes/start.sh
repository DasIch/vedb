#!/bin/sh
set -eu
umask 077
case "$POD_NAME" in
    vedb-0) slot=1; id=$ID_0 ;;
    vedb-1) slot=2; id=$ID_1 ;;
    vedb-2) slot=3; id=$ID_2 ;;
    *) echo "Unexpected pod name" >&2; exit 1 ;;
esac
export VEDB_NODE_ID=$slot
export VEDB_PEERS="$ID_0@${VEDB_SLOT_0_SERVICE_HOST:?}:5600,$ID_1@${VEDB_SLOT_1_SERVICE_HOST:?}:5600,$ID_2@${VEDB_SLOT_2_SERVICE_HOST:?}:5600"
export VEDB_BOOTSTRAP=0
mkdir -p "$VEDB_DATA_DIR"
if [ ! -e "$VEDB_DATA_DIR/member" ]; then
    echo "Awaiting one-time authorization for member $id" >&2
    until [ -f "$VEDB_DATA_DIR/initialize-$VEDB_CLUSTER_ID-$id" ]; do sleep 2; done
    rm "$VEDB_DATA_DIR/initialize-$VEDB_CLUSTER_ID-$id"
    if [ "$id" = "$slot" ]; then export VEDB_BOOTSTRAP=1; fi
fi
exec vedb
