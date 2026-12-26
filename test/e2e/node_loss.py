import csv
import json
import subprocess
import sys
import time
from pathlib import Path

from crash import ENDED, on_node
from drain import create_task, wait_for
from pod_kill import dest_stats, kubectl, reset_dest

RESULTS = Path(__file__).parent / "results" / "node_loss.csv"
BATCHES = 350
LLM_LATENCY = 0.2


def docker(*args):
    subprocess.run(["docker", *args], check=True, capture_output=True, timeout=60)


def container_of(pod):
    found = json.loads(kubectl("get", "pod", pod, "-o", "json"))
    return found["status"]["containerStatuses"][0]["containerID"].split("//")[1]


def old_agent_events(node, container):
    result = subprocess.run(["docker", "exec", node, "crictl", "logs", container], capture_output=True, text=True, timeout=30)
    return [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]


def wait_for_rejection(node, container):
    for _ in range(60):
        seen = [event["event"] for event in old_agent_events(node, container)]
        if "stopped_stale" in seen:
            return seen
        time.sleep(0.5)
    sys.exit("the old agent was not stopped by the database")


def run(task, scenario):
    reset_dest()
    create_task(task, BATCHES, llm_latency_seconds=LLM_LATENCY)
    before = wait_for(task, "some steps", lambda s: s.get("lastCheckpointStep", 0) >= 20)
    node, container = before["nodeName"], container_of(before["podName"])
    stop, bring_back = {
        "node_stopped": (lambda: docker("stop", "-t", "1", node), lambda: docker("start", node)),
        "split_brain": (
            lambda: on_node(node, "systemctl", "stop", "kubelet"),
            lambda: on_node(node, "systemctl", "start", "kubelet"),
        ),
    }[scenario]

    print(f"{scenario}: {node} at step {before['lastCheckpointStep']}", flush=True)
    start = time.monotonic()
    rejected = 0
    old_steps = 0
    try:
        stop()
        wait_for(task, "a new agent", lambda s: s.get("epoch") == 2 and s.get("phase") == "Running", failed=ENDED)
        replaced_after = time.monotonic() - start
        if scenario == "split_brain":
            seen = wait_for_rejection(node, container)
            rejected = seen.count("stale_write_rejected")
            old_steps = seen.count("step")
    finally:
        bring_back()
    kubectl("wait", "--for=condition=Ready", f"node/{node}", "--timeout=90s")
    end = wait_for(task, "succeeded", lambda s: s.get("phase") == "Succeeded", seconds=150, failed=ENDED)
    kubectl("wait", "--for=delete", f"pod/{before['podName']}", "--timeout=90s")

    stats = dest_stats()
    return {
        "scenario": scenario,
        "replaced_after_seconds": round(replaced_after, 1),
        "moves": end["moves"],
        "changed_node": end["nodeName"] != node,
        "steps_by_old_agent": old_steps,
        "stale_writes_rejected": rejected,
        "writes_applied": stats["applied"],
        "writes_replayed": stats["replayed"],
        "duplicate_writes": stats["duplicates"],
    }


def main():
    rows = []
    for scenario in ("node_stopped", "split_brain"):
        task = f"{scenario.replace('_', '-')}-{int(time.time())}"
        try:
            rows.append(run(task, scenario))
        finally:
            kubectl("delete", "agenttask", task, "--ignore-not-found")

    RESULTS.parent.mkdir(exist_ok=True)
    with RESULTS.open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    for name in rows[0]:
        print(f"{name:<24}" + "".join(f"{row[name]!s:>14}" for row in rows))

    passed = all(
        row["moves"] == 1 and row["changed_node"] and row["writes_applied"] == BATCHES and row["duplicate_writes"] == 0
        for row in rows
    ) and rows[1]["stale_writes_rejected"] >= 1
    print("the task survived and the old agent could not write" if passed else "UNEXPECTED RESULT")
    sys.exit(0 if passed else 1)


if __name__ == "__main__":
    main()
