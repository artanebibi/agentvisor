import json
import sys
import time

from two_clusters import IMAGE, dest, kubectl, wait_for

NAMESPACE = "agentvisor"
BATCHES = 300


def east(*args, **options):
    return kubectl("east", "-n", NAMESPACE, *args, **options)


def west(*args, **options):
    return kubectl("west", "-n", NAMESPACE, *args, **options)


def sql(cluster, query):
    return cluster("exec", "postgres-1", "-c", "postgres", "--", "psql", "-U", "postgres", "-d", "agentvisor", "-tAc", query)


def start(name):
    east("apply", "-f", "-", stdin=json.dumps({
        "apiVersion": "agents.agentvisor.dev/v1alpha1", "kind": "AgentTask",
        "metadata": {"name": name, "namespace": NAMESPACE},
        "spec": {
            "image": IMAGE,
            "input": {
                "source": "http://agentvisor-source-api:8080/records",
                "dest": "http://agentvisor-dest-api:8080/write",
                "batches": BATCHES, "llm_latency_seconds": 0.03, "workspace_files": True,
            },
            "databaseSecretRef": {"name": "postgres-app", "key": "uri"},
            "replication": {"peer": "west"},
        },
    }))


def status(name):
    return json.loads(east("get", "agenttask", name, "-o", "json")).get("status", {})


def positions(task_id):
    last = int(sql(east, f"SELECT last_seq FROM replicated_task WHERE task_id = '{task_id}'") or 0)
    applied = int(sql(west, f"SELECT applied_seq FROM replica WHERE task_id = '{task_id}'") or 0)
    return last, applied


def caught_up(task_id):
    last, applied = positions(task_id)
    return last > 0 and last == applied


def copy_while_running(name):
    start(name)
    task_id = wait_for("a task ID", lambda: status(name).get("taskId"), 30)
    behind, restarted = [], False
    while (now := status(name)).get("phase") not in ("Succeeded", "Failed", "NeedsAttention"):
        last, applied = positions(task_id)
        behind.append(max(last - applied, 0))
        if not restarted and now.get("lastCheckpointStep", 0) > BATCHES:
            west("delete", "pod", "-l", "app=agentvisor-sync", "--wait=false")
            restarted = True
    wait_for("west to catch up", lambda: caught_up(task_id), 60)
    wait_for("the status to show it", lambda: status(name).get("replicatedSeq") == positions(task_id)[0], 30)
    report = east("exec", "deploy/agentvisor-sync", "--", "/sync", "diff", name, check=False)
    print(report)
    print("rows behind, seen while it ran:", behind)
    return {
        "first task finished in east": now["phase"] == "Succeeded",
        "west's copy is identical": "DIFFERENT" not in report and report.count("same") == 7,
        "the copy service in west was restarted on the way": restarted,
    }


def finish_in_west(name):
    dest("/reset", "POST")
    start(name)
    now = wait_for("half of the work", lambda: (s := status(name)).get("lastCheckpointStep", 0) > BATCHES * 1.5 and s, 90)
    task_id = now["taskId"]
    east("delete", "agenttask", name)
    wait_for("the agent in east to stop", lambda: not east("get", "pods", "-l", f"agents.agentvisor.dev/task={name}", "-o", "name"), 90)
    wait_for("west to catch up", lambda: caught_up(task_id), 30)
    written = dest("/stats")["applied"]
    definition = json.loads(sql(west, f"SELECT definition FROM task_definition WHERE task_id = '{task_id}'"))
    pod = f"{name}-e{now['epoch'] + 1}"
    west("apply", "-f", "-", stdin=json.dumps({
        "apiVersion": "v1", "kind": "Pod", "metadata": {"name": pod, "namespace": NAMESPACE},
        "spec": {
            "restartPolicy": "Never",
            "containers": [{
                "name": "agent", "image": definition["spec"]["image"], "imagePullPolicy": "Never",
                "env": [
                    {"name": "AGENTVISOR_TASK_ID", "value": task_id},
                    {"name": "AGENTVISOR_EPOCH", "value": str(now["epoch"] + 1)},
                    {"name": "AGENTVISOR_INPUT", "value": json.dumps(definition["spec"]["input"])},
                    {"name": "DATABASE_URL", "valueFrom": {"secretKeyRef": definition["spec"]["databaseSecretRef"]}},
                ],
            }],
        },
    }))
    ended = wait_for(
        "the agent in west", lambda: (p := west("get", "pod", pod, "-o", "jsonpath={.status.phase}")) in ("Succeeded", "Failed") and p, 120,
    )
    resumed = '"event": "resumed"' in west("logs", pod)
    west("delete", "pod", pod)
    stats = dest("/stats")
    print(f"written in east: {written}, in west: {stats['applied'] - written}, duplicates: {stats['duplicates']}")
    return {
        "second task continued in west": ended == "Succeeded" and resumed and 0 < written < BATCHES,
        "every batch written exactly once": stats["applied"] == BATCHES and stats["duplicates"] == 0,
    }


def main():
    stamp = int(time.time())
    checks = copy_while_running(f"copy-{stamp}")
    checks.update(finish_in_west(f"hand-{stamp}"))
    peer = json.loads(east("get", "clusterpeer", "west", "-o", "json"))["status"]
    checks["east can reach west"] = peer["reachable"]
    for name, passed in checks.items():
        print("ok    " if passed else "FAILED", name)
    if not all(checks.values()):
        sys.exit(1)
    print("west holds a complete copy that an agent can continue from")


if __name__ == "__main__":
    main()
