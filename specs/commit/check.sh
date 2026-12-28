#!/bin/sh
set -eu

jar=${TLA_JAR:?Set TLA_JAR to the path of tla2tools.jar}
case "$jar" in
    /*) ;;
    *) jar="$PWD/$jar" ;;
esac
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp "$(dirname "$0")"/Commit.tla "$(dirname "$0")"/Commit.cfg "$work/"
cd "$work"

check() {
    java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers 1 -fp 0 Commit
}

case ${1:-check} in
    check) check ;;
    early|partial)
        sed "s/Fault = \"none\"/Fault = \"$1\"/" Commit.cfg > fault.cfg
        mv fault.cfg Commit.cfg
        check ;;
    witnesses)
        cp Commit.cfg base.cfg
        for goal in NoOpen NoDiscard NoSurvive NoLost NoDelayed NoReplacement NoIsolatedProposal
        do
            echo "Seeking a violation of $goal"
            cp base.cfg Commit.cfg
            echo "INVARIANT $goal" >> Commit.cfg
            status=0
            check > trace 2>&1 || status=$?
            cat trace
            if [ "$status" -eq 0 ] || ! grep -Fq "Error: Invariant $goal is violated." trace
            then
                echo "Missing witness for $goal" >&2
                exit 1
            fi
        done ;;
    *) echo "Usage: $0 [check|witnesses|early|partial]" >&2; exit 2 ;;
esac
