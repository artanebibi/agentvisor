import collections
import csv
import json
import subprocess
import sys
import time
from pathlib import Path

from pod_kill import NAMESPACE, ROOT, dest_stats, kubectl, reset_dest

RESULTS = Path(__file__).parent / "results" / "drain.csv"
BATCHES = 400
DRAIN_AT_STEP = 200


def status(task):
    return json.loads(kubectl("get", "agenttask", task, "-o", "json")).get("status", {})


def create_task(task, batches, pause_deadline=60, **settings):
    manifest = kubectl("create", "--dry-run=client", "-o", "json", "-f", str(ROOT / "operator/config/samples/pipeline.yaml"))
    body = json.loads(manifest)
    body["metadata"]["name"] = task
    body["spec"]["pauseDeadlineSeconds"] = pause_deadline
    body["spec"]["input"].update(batches=batches, **settings)
    kubectl("create", "-f", "-", stdin=json.dumps(body))


def wait_for(task, what, ready, seconds=90, failed=("Lost", "Failed", "NeedsAttention")):
    deadline = time.monotonic() + seconds
    while not ready(current := status(task)):
        if time.monotonic() > deadline or current.get("phase") in failed:
            sys.exit(f"{task} did not reach: {what}. Status: {json.dumps(current)}")
        time.sleep(0.3)
    return current


def follow_logs(pod):
    return subprocess.Popen(
        ["kubectl", "-n", NAMESPACE, "logs", "-f", pod, "--pod-running-timeout=60s"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )


def events(logs):
    output, _ = logs.communicate(timeout=120)
    return [json.loads(line) for line in output.splitlines() if line.startswith("{")]


def run(task):
    reset_dest()
    create_task(task, BATCHES)
    before = wait_for(task, "running", lambda s: s.get("phase") == "Running")
    logs = [follow_logs(before["podName"])]
    before = wait_for(task, f"step {DRAIN_AT_STEP}", lambda s: s.get("lastCheckpointStep", 0) >= DRAIN_AT_STEP)

    node = before["nodeName"]
    print(f"draining {node} at step {before['lastCheckpointStep']}", flush=True)
    try:
        start = time.monotonic()
        drain = subprocess.run(
            ["kubectl", "drain", node, "--ignore-daemonsets", "--timeout=90s",
             f"--pod-selector=agents.agentvisor.dev/task={task}"],
            capture_output=True, text=True,
        )
        drain_seconds = time.monotonic() - start
        print(drain.stdout + drain.stderr, flush=True)
        moved = wait_for(task, "epoch 2", lambda s: s.get("epoch") == 2 and s.get("phase") in ("Running", "Succeeded"))
        logs.append(follow_logs(moved["podName"]))
        after = wait_for(task, "succeeded", lambda s: s.get("phase") == "Succeeded")
    finally:
        kubectl("uncordon", node)

    steps = collections.Counter(
        (e["node"], e["batch"]) for log in logs for e in events(log) if e["event"] == "step"
    )
    stats = dest_stats()
    return {
        "drain_ok": drain.returncode == 0,
        "changed_node": after["nodeName"] != node,
        "moves": after["moves"],
        "steps_done": len(steps),
        "steps_rerun": sum(steps.values()) - len(steps),
        "writes_received": stats["received"],
        "duplicate_writes": stats["duplicates"],
        "drain_seconds": round(drain_seconds, 1),
    }


def main():
    task = f"drain-{int(time.time())}"
    try:
        row = run(task)
    finally:
        kubectl("delete", "agenttask", task, "--ignore-not-found")

    RESULTS.parent.mkdir(exist_ok=True)
    with RESULTS.open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=row, lineterminator="\n")
        writer.writeheader()
        writer.writerow(row)
    for name, value in row.items():
        print(f"{name:<18}{value!s:>8}")

    passed = (
        row["drain_ok"] and row["changed_node"] and row["moves"] == 1
        and row["steps_done"] == BATCHES * 3 and row["steps_rerun"] == 0
        and row["writes_received"] == BATCHES and row["duplicate_writes"] == 0
    )
    print("the drain moved the agent without repeating anything" if passed else "UNEXPECTED RESULT")
    sys.exit(0 if passed else 1)


if __name__ == "__main__":
    main()
