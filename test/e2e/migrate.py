import json
import os
import subprocess
import sys
import time

from two_clusters import IMAGE, ROOT, dest, kubectl, wait_for

NAMESPACE = "agentvisor"
MOVES = 10
ENDED = ("Succeeded", "Failed", "NeedsAttention")


def kube(cluster, *args, **options):
    return kubectl(cluster, "-n", NAMESPACE, *args, **options)


def start(cluster, name, batches, peer, **extra):
    kube(cluster, "apply", "-f", "-", stdin=json.dumps({
        "apiVersion": "agents.agentvisor.dev/v1alpha1", "kind": "AgentTask",
        "metadata": {"name": name, "namespace": NAMESPACE},
        "spec": {
            "image": IMAGE,
            "input": {
                "source": "http://agentvisor-source-api:8080/records",
                "dest": "http://agentvisor-dest-api:8080/write",
                "batches": batches, "llm_latency_seconds": 0.05, "workspace_files": True,
            },
            "databaseSecretRef": {"name": "postgres-app", "key": "uri"},
            "replication": {"peer": peer}, **extra,
        },
    }))


def status(cluster, kind, name):
    return json.loads(kube(cluster, "get", kind, name, "-o", "json")).get("status", {})


def working(cluster, name, step):
    return wait_for(
        f"{name} to work in {cluster}",
        lambda: (s := status(cluster, "agenttask", name)).get("phase") == "Running" and s.get("lastCheckpointStep", 0) > step and s, 90,
    )


def finished(cluster, name):
    return wait_for(f"{name} to finish", lambda: (s := status(cluster, "agenttask", name)).get("phase") in ENDED and s, 180)


def migrate(cluster, name, target):
    result = subprocess.run(
        ["kubectl", "agentvisor", "migrate", name, "--to", target, "-n", NAMESPACE],
        env={**os.environ, "KUBECONFIG": str(ROOT / ".kube" / cluster)}, capture_output=True, text=True, timeout=320,
    )
    return result.returncode, result.stdout + result.stderr


def request(cluster, name, task, target):
    kube(cluster, "apply", "-f", "-", stdin=json.dumps({
        "apiVersion": "agents.agentvisor.dev/v1alpha1", "kind": "AgentMigration",
        "metadata": {"name": name, "namespace": NAMESPACE}, "spec": {"taskRef": task, "targetPeer": target},
    }))


def ten_moves(stamp):
    name, batches = f"move-{stamp}", 700
    dest("/reset", "POST")
    start("east", name, batches, "west")
    here, there, step, downtimes = "east", "west", 30, []
    for number in range(1, MOVES + 1):
        now = working(here, name, step)
        code, output = migrate(here, name, there)
        if code != 0:
            sys.exit(f"move {number} failed: {output}")
        print(f"move {number}: {output.strip().splitlines()[-1]}")
        downtimes.append(float(output.rsplit("working again after ", 1)[1].split()[0]))
        here, there, step = there, here, now["lastCheckpointStep"] + 30
    ended = finished(here, name)
    stats = dest("/stats")
    left = status(there, "agenttask", name)
    times = [write["at"] for write in dest("/history")["writes"]]
    gaps = sorted((b - a for a, b in zip(times, times[1:])), reverse=True)[:MOVES]
    print(f"agent stopped for {min(downtimes)} to {max(downtimes)} s per move, {sum(downtimes) / len(downtimes):.1f} s on average")
    print(f"longest gaps between two writes at the destination: {gaps[-1]:.1f} to {gaps[0]:.1f} s, {sum(gaps) / MOVES:.1f} s on average")
    return {
        "the reported time matches what the destination saw": abs(sum(gaps) - sum(downtimes)) / MOVES < 1.5,
        f"the agent finished after {MOVES} moves": ended["phase"] == "Succeeded",
        f"every batch written once ({stats['applied']} written, {stats['duplicates']} duplicates)":
            stats["applied"] == batches and stats["duplicates"] == 0,
        f"no finished write was sent again ({stats['received']} requests)": stats["received"] == batches,
        "the other cluster shows that the task moved away": left["phase"] == "MovedAway" and left["ownerCluster"] == here,
    }


def cancelled_move(stamp):
    name, batches = f"stay-{stamp}", 250
    dest("/reset", "POST")
    start("east", name, batches, "west")
    working("east", name, 60)
    dest("/hold?seconds=6", "POST")
    wait_for("a slow step", lambda: dest("/history")["holding"], 30)
    request("east", name, name, "west")
    wait_for("the agent to be asked to pause", lambda: status("east", "agentmigration", name).get("phase") == "Pausing", 30)
    kube("east", "delete", "agentmigration", name, "--timeout=30s")
    ended = finished("east", name)
    stats = dest("/stats")
    return {
        "a cancelled move leaves the task in east": ended["phase"] == "Succeeded" and ended["ownerCluster"] == "east",
        "nothing was written twice after the cancelled move": stats["applied"] == batches and stats["duplicates"] == 0,
    }


def refused_move(stamp):
    name = f"secret-{stamp}"
    kube("east", "create", "secret", "generic", name, "--from-literal=A=b")
    try:
        start("east", name, 200, "west", envFrom=[{"secretRef": {"name": name}}])
        working("east", name, 30)
        code, output = migrate("east", name, "west")
        now = status("east", "agenttask", name)
        print(output.strip().splitlines()[-1])
        return {
            "a move is refused when a secret is missing in west": code != 0 and f"Secret {name} does not exist" in output,
            "the refused task was not disturbed": now["epoch"] == 1 and finished("east", name)["phase"] == "Succeeded",
        }
    finally:
        kube("east", "delete", "secret", name)


def main():
    stamp = int(time.time())
    checks = {**ten_moves(stamp), **cancelled_move(stamp), **refused_move(stamp)}
    for name, passed in checks.items():
        print("ok    " if passed else "FAILED", name)
    if not all(checks.values()):
        sys.exit(1)
    print("agents move between the clusters without repeating work")


if __name__ == "__main__":
    main()
