#!/bin/sh
set -eu

jar=${TLA_JAR:?Set TLA_JAR to the path of tla2tools.jar}
case "$jar" in
    /*) ;;
    *) jar="$PWD/$jar" ;;
esac
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp "$(dirname "$0")"/Snapshot.tla "$(dirname "$0")"/Snapshot.cfg "$work/"
cd "$work"

check() {
    java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers 1 -fp 0 Snapshot
}

case ${1:-check} in
    check) check ;;
    latest|inclusive)
        sed "s/Fault = \"none\"/Fault = \"$1\"/" Snapshot.cfg > fault.cfg
        mv fault.cfg Snapshot.cfg
        check ;;
    witnesses)
        cp Snapshot.cfg base.cfg
        for goal in NoDelayedPin NoStagger NoGrowth NoOwn NoOwnGrowth NoLateCommit NoAbort NoReacquire
        do
            echo "Seeking a violation of $goal"
            cp base.cfg Snapshot.cfg
            echo "INVARIANT $goal" >> Snapshot.cfg
            status=0
            check > trace 2>&1 || status=$?
            cat trace
            if [ "$status" -eq 0 ] || ! grep -Fq "Error: Invariant $goal is violated." trace
            then
                echo "Missing witness for $goal" >&2
                exit 1
            fi
        done ;;
    *) echo "Usage: $0 [check|witnesses|latest|inclusive]" >&2; exit 2 ;;
esac
