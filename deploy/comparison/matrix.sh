#!/usr/bin/env bash
# Run one cell at a time on an otherwise idle machine.
set -euo pipefail
measure() {
    python deploy/comparison/local.py "$1" --writers "$2" --readers "$3" --seconds "$4" --fault "$5"
}
for mode in vedb async quorum; do
    python deploy/comparison/local.py "$mode" --seconds 3 --sweep
    for fault in slow quorum; do
        measure "$mode" 2 1 9 "$fault"
    done
    measure "$mode" 2 1 48 leader
done
