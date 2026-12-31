"""Inject one fault into the original three voters in a disposable namespace."""
import json
import subprocess
import time


NAMES = ("vedb-0", "vedb-1", "vedb-2")


def experiment(namespace, leader, fault):
    def group(names):
        return {"mode": "all", "selector": {"pods": {namespace: names}}}

    spec = group([leader])
    if fault == "kill":
        kind = "PodChaos"
        spec.update(action="container-kill", containerNames=["vedb"])
    elif fault == "partition":
        kind = "NetworkChaos"
        spec.update(action="partition", duration="90s", direction="both",
                    target=group([n for n in NAMES if n != leader]))
    else:
        raise ValueError(fault)
    return dict(apiVersion="chaos-mesh.org/v1alpha1", kind=kind, spec=spec,
                metadata={"namespace": namespace, "generateName": "vedb-replay-"})


class Drill:
    def __init__(self, namespace):
        self.namespace = namespace

    def kubectl(self, *args, data=None):
        return subprocess.run(["kubectl", "--namespace", self.namespace, *args],
                              input=data, text=True, stdout=subprocess.PIPE,
                              timeout=125, check=True).stdout.strip()

    def routes(self):
        data = json.loads(self.kubectl("get", "pods", "-l", "app=vedb", "-o", "json"))
        return {p["metadata"]["name"]: p for p in data["items"]}

    def wait(self, ready):
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            pods = self.routes()
            leaders = [n for n, p in pods.items()
                       if p["metadata"]["labels"].get("vedb.org/route") == "primary"]
            if len(leaders) == 1 and ready(pods, leaders[0]):
                return pods, leaders[0]
            time.sleep(1)
        raise TimeoutError("fault or recovery could not be confirmed")

    @staticmethod
    def healthy(pods, leader):
        return (set(pods) == set(NAMES)
                and all(p["metadata"]["labels"].get("vedb.org/route") == "replica"
                        for n, p in pods.items() if n != leader))

    def __call__(self, fault):
        before, old = self.wait(self.healthy)
        target = None
        if fault == "transfer":
            target = NAMES[(NAMES.index(old) + 1) % 3]
            self.kubectl("exec", old, "--", "vedb", "transfer-leadership",
                         "/data/db", str(NAMES.index(target) + 1))
        elif fault == "restart":
            self.kubectl("delete", "pod", old, "--timeout=110s")
        else:
            body = experiment(self.namespace, old, fault)
            resource = self.kubectl("create", "-f", "-", "-o", "name", data=json.dumps(body))
            try:
                self.kubectl("wait", "--for=condition=AllInjected", resource, "--timeout=45s")
                if fault == "partition":
                    self.wait(lambda _, leader: leader != old)
                    self.kubectl("wait", "--for=condition=AllInjected", resource, "--timeout=2s")
                else:
                    def killed(pods, _):
                        def restarts(pod):
                            statuses = pod["status"].get("containerStatuses", [])
                            return next((s["restartCount"] for s in statuses if s["name"] == "vedb"), -1)
                        return old in pods and restarts(pods[old]) > restarts(before[old])
                    self.wait(killed)
            finally:
                self.kubectl("delete", resource, "--timeout=110s")

        def recovered(pods, leader):
            if not self.healthy(pods, leader):
                return False
            if fault == "restart":
                return pods[old]["metadata"]["uid"] != before[old]["metadata"]["uid"]
            return target is None or leader == target

        _, new = self.wait(recovered)
        return {"old": old, "new": new}
