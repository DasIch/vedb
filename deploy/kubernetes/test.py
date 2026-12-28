"""Deployment invariants and bootstrap guard checks. Run with PyYAML."""
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import os
from pathlib import Path
import subprocess
import tempfile
from unittest.mock import patch

import yaml

import routes

here = Path(__file__).parent.resolve()
services = {s["metadata"]["name"]: s["spec"] for s in yaml.safe_load_all((here / "services.yaml").read_text())}
state, budget = yaml.safe_load_all((here / "cluster.yaml").read_text())
spec = state["spec"]
assert spec["replicas"] == 3 and spec["podManagementPolicy"] == "Parallel"
assert spec["volumeClaimTemplates"][0]["spec"]["accessModes"] == ["ReadWriteOncePod"]
assert services[spec["serviceName"]]["clusterIP"] == "None"
assert services[spec["serviceName"]]["publishNotReadyAddresses"]
pod = spec["template"]["spec"]
assert pod["topologySpreadConstraints"][0]["minDomains"] == 3
assert not pod["automountServiceAccountToken"] and pod["enableServiceLinks"]
server = pod["containers"][0]
ports = {p["name"]: p["containerPort"] for p in server["ports"]}
for service, role, port in (("vedb", "primary", 5432), ("vedb-repl", "replica", 5433)):
    assert services[service]["selector"][routes.ROLE] == role
    assert ports[services[service]["ports"][0]["targetPort"]] == port
assert routes.routes({"a": 1, "b": 2}, lambda *_: 3) == {}  # ambiguous transfer sample
assert not routes.routes({}, lambda *_: 1)
with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    stub = root / "vedb"
    stub.write_text('#!/bin/sh\necho "$VEDB_NODE_ID $VEDB_BOOTSTRAP $VEDB_PEERS"\n')
    stub.chmod(0o700)
    env = {e["name"]: e["value"] for e in server["env"] if "value" in e}
    env["PATH"] = tmp + ":" + os.environ["PATH"]
    for i, name in enumerate(routes.NAMES):
        peer = services[f"vedb-slot-{i}"]
        assert peer["publishNotReadyAddresses"]
        assert peer["selector"] == {"statefulset.kubernetes.io/pod-name": name}
        env[f"VEDB_SLOT_{i}_SERVICE_HOST"] = f"10.0.0.{i+1}"

    def launch(id, bootstrap):
        marker = root / f"initialize-{env['VEDB_CLUSTER_ID']}-{id}"
        if not (root / "member").exists():
            marker.touch()
        observed = subprocess.check_output(["sh", here / "start.sh"], env=env, text=True, timeout=4)
        assert not marker.exists()
        assert observed.strip() == f"2 {bootstrap} 1@10.0.0.1:5600,{id}@10.0.0.2:5600,3@10.0.0.3:5600"

    env.update(POD_NAME="vedb-1", VEDB_DATA_DIR=tmp, VEDB_BOOTSTRAP="1")
    launch(2, 1)
    (root / "member").touch()
    launch(2, 0)
    (root / "member").unlink()
    env["ID_1"] = "5"
    launch(5, 0)

# A failed first probe has no label changes to log. Keep the error visible
# until recovery without logging libpq output or repeating it every round.
def pod(name, patch=None):
    return {"metadata": {"labels": {}, "uid": name, "resourceVersion": "1"},
            "status": {"podIP": name, "conditions": [{"type": "Ready", "status": "True"}]}}


errors = StringIO()
with redirect_stderr(errors), redirect_stdout(StringIO()):
    status = None
    failure = subprocess.CompletedProcess("psql", 1, "", "sensitive details")
    with patch.object(routes.subprocess, "run", return_value=failure):
        for _ in range(3):
            status = routes.report(status, routes.reconcile(pod))
    routes.report(status, routes.reconcile(
        pod, lambda name, port: 8 if (name == "vedb-0") == (port == 5432) else None))
assert errors.getvalue().count("no unique primary") == 1
assert "sensitive details" not in errors.getvalue()
assert "probes healthy" in errors.getvalue()
