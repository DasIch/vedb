"""Reconcile SQL Service selectors. All authority stays with the listeners."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import ssl
import subprocess
import sys
import time
from urllib.request import Request, urlopen

ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
ROLE = "vedb.org/route"
NAMES = ("vedb-0", "vedb-1", "vedb-2")


def api(name, patch=None):
    namespace = (ACCOUNT / "namespace").read_text().strip()
    url = f"https://kubernetes.default.svc/api/v1/namespaces/{namespace}/pods/{name}"
    request = Request(url, method="PATCH" if patch else "GET",
                      data=json.dumps(patch).encode() if patch else None,
                      headers={"Authorization": "Bearer " + (ACCOUNT / "token").read_text().strip(),
                               "Content-Type": "application/merge-patch+json"})
    with urlopen(request, context=ssl.create_default_context(cafile=ACCOUNT / "ca.crt"),
                 timeout=2) as response:
        return json.load(response)


def probe(address, port):
    # PGHOST authenticates the Service DNS name. PGHOSTADDR bypasses Service
    # selection so an unlabelled candidate can be tested independently.
    try:
        result = subprocess.run(
            ["psql", "-XAtqw", "-p", str(port), "-d", "postgres", "-c", "SHOW vedb_applied_index"],
            env=dict(os.environ, PGHOSTADDR=address, PGCONNECT_TIMEOUT="2"),
            timeout=3, capture_output=True, text=True)
    except subprocess.TimeoutExpired:
        return None
    value = result.stdout.strip()
    if not result.returncode and value.isdecimal():
        return int(value)
    return None


def routes(addresses, check):
    # Only route followers which have replayed through this round's primary
    # barrier. Concurrent commits may immediately make a replica lag again.
    with ThreadPoolExecutor(max_workers=3) as pool:
        def sample(port, names):
            return dict(zip(names, pool.map(lambda n: check(addresses[n], port), names)))

        leaders = {n: i for n, i in sample(5432, list(addresses)).items() if i is not None}
        if len(leaders) != 1:
            return {}
        leader, barrier = next(iter(leaders.items()))
        followers = sample(5433, [n for n in addresses if n != leader])
        # Followers may learn the new commit on the next heartbeat.
        retry = [n for n, i in followers.items() if i is not None and i < barrier]
        if retry:
            time.sleep(0.25)
            followers.update(sample(5433, retry))
        result = {leader: "primary"}
        result.update({n: "replica" for n, i in followers.items() if i is not None and i >= barrier})
        return result


def reconcile(request=api, check=probe):
    pods = {}
    addresses = {}
    for name in NAMES:
        try:
            pod = request(name)
        except OSError as error:
            print(name, "cannot inspect pod", error, file=sys.stderr)
            continue
        meta = pod["metadata"]
        pods[name] = meta
        status = pod.get("status", {})
        if ("deletionTimestamp" not in meta and status.get("podIP")
                and any(c["type"] == "Ready" and c["status"] == "True"
                        for c in status.get("conditions", []))):
            addresses[name] = status["podIP"]
    desired = routes(addresses, check)
    for name, meta in pods.items():
        role = desired.get(name)
        if meta["labels"].get(ROLE) == role:
            continue
        # A restart or concurrent edit invalidates this sample. Retry from
        # fresh observations on the next pass instead of relabelling blindly.
        try:
            request(name, {"metadata": {"resourceVersion": meta["resourceVersion"],
                                        "labels": {ROLE: role}}})
            print(name, meta["uid"], role or "withdrawn", flush=True)
        except OSError as error:
            print(name, "cannot update route", error, file=sys.stderr)

    if not addresses:
        return "no ready Pods"
    if not desired:
        return "no unique primary barrier, check quorum, SQL credentials and TLS"
    if len(desired) == 1:
        return "primary available, no fresh replica"
    return "primary and replica probes healthy"


def report(previous, current):
    if current != previous:
        print("SQL routing probes:", current, file=sys.stderr)
    return current


if __name__ == "__main__":
    status = None
    while True:
        status = report(status, reconcile())
        time.sleep(5)
