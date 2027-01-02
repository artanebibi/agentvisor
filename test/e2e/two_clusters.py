import json
import subprocess
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).parents[2]
CLUSTERS = ("east", "west")
SYSTEM = "agentvisor"
IMAGE = "agentvisor/pipeline-agent:dev"
DEST = "http://127.0.0.1:18081"
BATCHES = 150
REFUSED = ("SSLError", "ConnectionResetError", "BrokenPipeError")

SERVER = """
import json, socket, ssl
ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH, cafile="/peer/ca.crt")
ctx.load_cert_chain("/peer/tls.crt", "/peer/tls.key")
ctx.verify_mode = ssl.CERT_REQUIRED
listener = socket.create_server(("0.0.0.0", 7443))
while True:
    raw, _ = listener.accept()
    raw.settimeout(5)
    try:
        with ctx.wrap_socket(raw, server_side=True) as conn:
            names = dict(pair[0] for pair in conn.getpeercert()["subject"])
            conn.sendall(names["commonName"].encode())
    except OSError:
        raw.close()
"""

CLIENT = """
import base64, json, socket, ssl, sys, time, urllib.error, urllib.request
me, peer = sys.argv[1:]

def context(folder, with_cert):
    ctx = ssl.create_default_context(cafile=folder + "/ca.crt")
    if with_cert:
        ctx.load_cert_chain(folder + "/tls.crt", folder + "/tls.key")
    return ctx

def greet(with_cert):
    try:
        with socket.create_connection((peer + "-worker", 30744), timeout=5) as raw:
            with context("/peer", with_cert).wrap_socket(raw, server_hostname=peer + "-worker") as conn:
                return conn.recv(100).decode()
    except OSError as error:
        return "error: " + type(error).__name__

def greet_when_ready():
    for attempt in range(40):
        answer = greet(True)
        if not answer.startswith("error: "):
            break
        time.sleep(0.5)
    return answer, attempt

def witness(path, body, with_cert=True):
    request = urllib.request.Request("https://agentvisor-witness:2379/v3/kv/" + path, json.dumps(body).encode())
    try:
        with urllib.request.urlopen(request, context=context("/witness", with_cert), timeout=5) as reply:
            return json.load(reply)
    except OSError as error:
        cause = error.reason if isinstance(error, urllib.error.URLError) else error
        return {"error": type(cause).__name__, "detail": str(cause)}

def b64(text):
    return base64.b64encode(text.encode()).decode()

key = b64("/agentvisor/check/" + me)
witness("put", {"key": key, "value": b64(me)})
stored = witness("range", {"key": key}).get("kvs", [{}])[0].get("value", "")
answer, retries = greet_when_ready()
print(json.dumps({
    "peer_sees_me_as": answer,
    "retries": retries,
    "peer_without_cert": greet(False),
    "witness_returns": base64.b64decode(stored).decode(),
    "witness_without_cert": witness("range", {"key": key}, False),
}))
"""


def kubectl(cluster, *args, stdin=None, check=True):
    result = subprocess.run(
        ["kubectl", "--kubeconfig", str(ROOT / ".kube" / cluster), *args],
        input=stdin, capture_output=True, text=True, timeout=120,
    )
    if check and result.returncode != 0:
        sys.exit(f"{cluster}: kubectl {' '.join(args)[:200]} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def wait_for(what, ready, seconds):
    deadline = time.monotonic() + seconds
    while True:
        if found := ready():
            return found
        if time.monotonic() > deadline:
            sys.exit(f"gave up waiting for {what}")
        time.sleep(0.5)


def dest(path, method="GET"):
    with urllib.request.urlopen(urllib.request.Request(DEST + path, method=method), timeout=10) as reply:
        return json.load(reply)


def start_probe(cluster):
    volumes = {"peer": "agentvisor-peer-tls", "witness": "agentvisor-witness-tls"}
    pod = {
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "link-probe", "namespace": SYSTEM, "labels": {"app": "link-probe"}},
        "spec": {
            "terminationGracePeriodSeconds": 0,
            "containers": [{
                "name": "probe", "image": IMAGE, "imagePullPolicy": "Never",
                "command": [".venv/bin/python", "-c", SERVER],
                "readinessProbe": {"tcpSocket": {"port": 7443}, "periodSeconds": 1},
                "volumeMounts": [{"name": n, "mountPath": f"/{n}", "readOnly": True} for n in volumes],
            }],
            "volumes": [{"name": n, "secret": {"secretName": s}} for n, s in volumes.items()],
        },
    }
    service = {
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": "link-probe", "namespace": SYSTEM},
        "spec": {
            "type": "NodePort", "selector": {"app": "link-probe"},
            "ports": [{"port": 7443, "nodePort": 30744}],
        },
    }
    stop_probe(cluster)
    for item in (pod, service):
        kubectl(cluster, "apply", "-f", "-", stdin=json.dumps(item))
    kubectl(cluster, "wait", "--for=condition=Ready", "pod/link-probe", "-n", SYSTEM, "--timeout=60s")


def stop_probe(cluster):
    kubectl(cluster, "delete", "pod/link-probe", "service/link-probe", "-n", SYSTEM, "--ignore-not-found")


def check_link(cluster):
    peer = CLUSTERS[1 - CLUSTERS.index(cluster)]
    found = json.loads(kubectl(
        cluster, "exec", "-n", SYSTEM, "link-probe", "--", ".venv/bin/python", "-c", CLIENT, cluster, peer,
    ))
    return {
        f"{cluster}: {peer} accepts its certificate": found["peer_sees_me_as"] == cluster,
        f"{cluster}: {peer} refuses a client without one": found["peer_without_cert"].removeprefix("error: ") in REFUSED,
        f"{cluster}: witness stores and returns a key": found["witness_returns"] == cluster,
        f"{cluster}: witness refuses a client without one": found["witness_without_cert"].get("error") in REFUSED,
    }


def run_agent(cluster):
    name = f"m0-{cluster}-{int(time.time())}"
    task = {
        "apiVersion": "agents.agentvisor.dev/v1alpha1", "kind": "AgentTask",
        "metadata": {"name": name, "namespace": "agentvisor"},
        "spec": {
            "image": IMAGE,
            "input": {
                "source": "http://agentvisor-source-api:8080/records",
                "dest": "http://agentvisor-dest-api:8080/write",
                "batches": BATCHES, "llm_latency_seconds": 0.05,
            },
            "databaseSecretRef": {"name": "postgres-app", "key": "uri"},
        },
    }
    kubectl(cluster, "apply", "-f", "-", stdin=json.dumps(task))

    def status():
        return json.loads(kubectl(cluster, "get", "agenttask", name, "-n", "agentvisor", "-o", "json")).get("status", {})

    def working():
        now = status()
        return now if now.get("phase") == "Running" and now.get("lastCheckpointStep", 0) > 30 else None

    before = wait_for(f"{name} to work", working, 90)
    kubectl(cluster, "delete", "pod", before["podName"], "-n", "agentvisor", "--force", "--grace-period=0")
    after = wait_for(
        f"{name} to finish",
        lambda: (s := status()).get("phase") in ("Succeeded", "Failed", "NeedsAttention") and s, 120,
    )
    kubectl(cluster, "delete", "agenttask", name, "-n", "agentvisor")
    return {
        f"{cluster}: agent finished": after["phase"] == "Succeeded",
        f"{cluster}: killed pod was replaced": after.get("moves") == 1,
    }


def main():
    checks = {}
    dest("/reset", "POST")
    with ThreadPoolExecutor() as pool:
        agents = [pool.submit(run_agent, cluster) for cluster in CLUSTERS]
        list(pool.map(start_probe, CLUSTERS))
        for found in pool.map(check_link, CLUSTERS):
            checks.update(found)
        list(pool.map(stop_probe, CLUSTERS))
        for agent in agents:
            checks.update(agent.result())
    stats = dest("/stats")
    checks[f"every batch written once ({stats['applied']} written, {stats['duplicates']} duplicates)"] = (
        stats["applied"] == BATCHES * len(CLUSTERS) and stats["duplicates"] == 0
    )
    for name, passed in checks.items():
        print("ok    " if passed else "FAILED", name)
    if not all(checks.values()):
        sys.exit(1)
    print("both clusters work and can reach each other")


if __name__ == "__main__":
    main()
