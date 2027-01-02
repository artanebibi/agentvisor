import json
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

from two_clusters import CLUSTERS, IMAGE, dest, kubectl, wait_for

NAMESPACE = "agentvisor"
BATCHES = {"east": 500, "west": 500, "plain": 900}
TTL, MARGIN = 15, 3


def docker(*args):
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True, timeout=60).stdout.strip()


def kube(cluster, *args, **options):
    return kubectl(cluster, "-n", NAMESPACE, *args, **options)


def sql(cluster, query):
    return kube(cluster, "exec", "postgres-1", "-c", "postgres", "--", "psql", "-U", "postgres", "-d", "agentvisor", "-tAc", query)


def start(cluster, name, batches, peer):
    spec = {
        "image": IMAGE,
        "input": {
            "source": "http://agentvisor-source-api:8080/records",
            "dest": "http://agentvisor-dest-api:8080/write",
            "batches": batches, "llm_latency_seconds": 0.05,
        },
        "databaseSecretRef": {"name": "postgres-app", "key": "uri"},
    }
    if peer:
        spec["replication"] = {"peer": peer}
    kube(cluster, "apply", "-f", "-", stdin=json.dumps({
        "apiVersion": "agents.agentvisor.dev/v1alpha1", "kind": "AgentTask",
        "metadata": {"name": name, "namespace": NAMESPACE}, "spec": spec,
    }))


def status(cluster, name):
    return json.loads(kube(cluster, "get", "agenttask", name, "-o", "json")).get("status", {})


def seconds(cluster, task_id):
    row = sql(cluster, f"""
        SELECT extract(epoch FROM clock_timestamp()),
            (SELECT extract(epoch FROM max(updated_at)) FROM tool_journal WHERE task_id = '{task_id}'),
            (SELECT extract(epoch FROM valid_until) FROM cluster_lease)""")
    now, wrote, valid = map(float, row.split("|"))
    return {"now": now, "wrote": wrote, "valid": valid}


def lease_in_witness(cluster):
    return docker(
        "exec", "agentvisor-witness", "etcdctl", "--cacert=/pki/ca.crt", "--cert=/pki/tls.crt", "--key=/pki/tls.key",
        "get", "--keys-only", f"/agentvisor/clusters/{cluster}/lease",
    ) != ""


def owner(task_id):
    return json.loads(docker(
        "exec", "agentvisor-witness", "etcdctl", "--cacert=/pki/ca.crt", "--cert=/pki/tls.crt", "--key=/pki/tls.key",
        "get", "--print-value-only", f"/agentvisor/tasks/{task_id}/owner",
    ))


def sync(cluster, replicas):
    kube(cluster, "scale", "deployment/agentvisor-sync", f"--replicas={replicas}")


def restart(task):
    kube("east", "delete", "pod", "-l", "app=agentvisor-sync", "--wait=false")
    left, end = [], time.monotonic() + 12
    while time.monotonic() < end:
        found = seconds("east", task)
        left.append(found["valid"] - found["now"])
    return min(left)


def main():
    stamp = int(time.time())
    names = {"east": ("east", f"lease-east-{stamp}", "west"), "west": ("west", f"lease-west-{stamp}", "east"),
             "plain": ("east", f"lease-plain-{stamp}", None)}
    dest("/reset", "POST")
    for kind, (cluster, name, peer) in names.items():
        start(cluster, name, BATCHES[kind], peer)
    ids = {
        kind: wait_for(f"{name} to work", lambda c=cluster, n=name: (s := status(c, n)).get("lastCheckpointStep", 0) > 30 and s["taskId"], 90)
        for kind, (cluster, name, _) in names.items()
    }
    checks = {"the witness names the right owners": all(owner(ids[c]) == {"cluster": c, "epoch": 1} for c in CLUSTERS)}

    def writing(kind):
        cluster = names[kind][0]
        found = seconds(cluster, ids[kind])
        return found["now"] - found["wrote"] < 2

    spare = restart(ids["east"])
    print(f"restart of agentvisor-sync: the lease never had less than {spare:.1f} s left")
    checks["a restart of agentvisor-sync does not stop the agent"] = spare > 0 and writing("east")

    sync("east", 0)
    wait_for("the witness to drop east's lease", lambda: not lease_in_witness("east"), 60)
    dropped = seconds("east", ids["east"])
    renewed = dropped["valid"] - (TTL - MARGIN)
    print(f"agentvisor-sync stopped in east: last write {dropped['wrote'] - renewed:.1f} s after the last renewal,"
          f" the witness dropped the lease after {dropped['now'] - renewed:.1f} s")
    checks["east stopped writing before its lease ended in the witness"] = dropped["wrote"] < renewed + TTL and dropped["wrote"] < dropped["now"] - 1
    checks["west and the task without replication went on"] = writing("west") and writing("plain")
    time.sleep(3)
    checks["east stays stopped"] = seconds("east", ids["east"])["wrote"] == dropped["wrote"]

    sync("east", 1)
    wait_for("east to continue", lambda: writing("east"), 60)
    docker("stop", "-t", "2", "agentvisor-witness")
    try:
        time.sleep(TTL + 3)
        checks["without the witness both clusters stop"] = not writing("east") and not writing("west")
        checks["the task without replication needs no witness"] = writing("plain")
    finally:
        docker("start", "agentvisor-witness")

    def finished(kind):
        cluster, name, _ = names[kind]
        return wait_for(f"{name} to finish", lambda: (s := status(cluster, name)).get("phase") in ("Succeeded", "Failed", "NeedsAttention") and s, 180)

    with ThreadPoolExecutor() as pool:
        ended = list(pool.map(finished, names))
    stats = dest("/stats")
    checks["all agents finished in their first pod"] = all(s["phase"] == "Succeeded" and s["epoch"] == 1 for s in ended)
    checks[f"every batch written once ({stats['applied']} written, {stats['duplicates']} duplicates)"] = (
        stats["applied"] == sum(BATCHES.values()) and stats["duplicates"] == 0
    )
    for name, passed in checks.items():
        print("ok    " if passed else "FAILED", name)
    if not all(checks.values()):
        sys.exit(1)
    print("a cluster without a lease stops its replicated agents")


if __name__ == "__main__":
    main()
