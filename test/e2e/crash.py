import collections
import csv
import json
import random
import subprocess
import sys
import time
from pathlib import Path

from drain import create_task, events, follow_logs, wait_for
from pod_kill import dest_stats, kubectl, reset_dest

RESULTS = Path(__file__).parent / "results" / "crash.csv"
BATCHES = 800
KILLS = 5
ENDED = ("Failed", "NeedsAttention")


def on_node(node, *command):
    result = subprocess.run(["docker", "exec", node, *command], capture_output=True, text=True, timeout=30)
    if result.returncode != 0:
        sys.exit(f"{' '.join(command)} on {node} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def sigkill(pod):
    found = json.loads(kubectl("get", "pod", pod, "-o", "json"))
    container = found["status"]["containerStatuses"][0]["containerID"].split("//")[1]
    node = found["spec"]["nodeName"]
    pid = on_node(node, "crictl", "inspect", "-o", "go-template", "--template", "{{.info.pid}}", container)
    on_node(node, "kill", "-9", pid)


def run(task):
    reset_dest()
    create_task(task, BATCHES)
    logs = []
    for epoch in range(1, KILLS + 2):
        now = wait_for(
            task, f"epoch {epoch} running",
            lambda s: s.get("epoch") == epoch and s.get("phase") in ("Running", "Succeeded"), failed=ENDED,
        )
        logs.append(follow_logs(now["podName"]))
        if epoch <= KILLS:
            time.sleep(random.uniform(1, 2.5))
            print(f"SIGKILL {now['podName']}", flush=True)
            sigkill(now["podName"])
    end = wait_for(task, "succeeded", lambda s: s.get("phase") == "Succeeded", failed=ENDED)

    steps = collections.Counter(
        (e["node"], e["batch"]) for log in logs for e in events(log) if e["event"] == "step"
    )
    stats = dest_stats()
    return {
        "kills": KILLS,
        "moves": end["moves"],
        "steps_done": len(steps),
        "steps_rerun": sum(steps.values()) - len(steps),
        "writes_applied": stats["applied"],
        "writes_replayed": stats["replayed"],
        "duplicate_writes": stats["duplicates"],
    }


def main():
    task = f"crash-{int(time.time())}"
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

    passed = row["moves"] == KILLS and row["writes_applied"] == BATCHES and row["duplicate_writes"] == 0
    print("every write arrived exactly once" if passed else "UNEXPECTED RESULT")
    sys.exit(0 if passed else 1)


if __name__ == "__main__":
    main()
