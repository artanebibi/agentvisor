import collections
import csv
import subprocess
import sys
import time
from pathlib import Path

from drain import create_task, events, follow_logs, wait_for
from pod_kill import dest_stats, kubectl, reset_dest

RESULTS = Path(__file__).parent / "results" / "spot.csv"
TAINT = "agentvisor.dev/spot-reclaim"
SCENARIOS = {
    "enough_time": {"warning": 120, "pause_deadline": 60, "batches": 15, "llm_latency": 2, "hold_seconds": 0},
    "too_short": {"warning": 15, "pause_deadline": 3, "batches": 4, "llm_latency": 10, "hold_seconds": 0},
    "during_write": {"warning": 15, "pause_deadline": 3, "batches": 40, "llm_latency": 0, "hold_seconds": 20},
}
HOLD_WRITE = 15


def reach_the_moment(task, held):
    if not held:
        return wait_for(task, "a long step", lambda s: s.get("lastCheckpointStep", 0) >= 4)
    deadline = time.monotonic() + 60
    while dest_stats()["received"] < HOLD_WRITE:
        if time.monotonic() > deadline:
            sys.exit(f"{task} never reached write {HOLD_WRITE}")
        time.sleep(0.2)
    return wait_for(task, "running", lambda s: s.get("phase") == "Running")


def run(task, scenario):
    setup = SCENARIOS[scenario]
    held = setup["hold_seconds"] > 0
    reset_dest(HOLD_WRITE, setup["hold_seconds"]) if held else reset_dest()
    create_task(task, setup["batches"], setup["pause_deadline"], llm_latency_seconds=setup["llm_latency"])
    first = wait_for(task, "running", lambda s: s.get("phase") == "Running")
    logs = [follow_logs(first["podName"])]
    before = reach_the_moment(task, held)

    node = before["nodeName"]
    print(f"{scenario}: {node} is reclaimed in {setup['warning']}s", flush=True)
    try:
        start = time.monotonic()
        kubectl("taint", "node", node, f"{TAINT}=true:NoSchedule", "--overwrite")
        drain = subprocess.run(
            ["kubectl", "drain", node, "--ignore-daemonsets", f"--timeout={setup['warning']}s",
             f"--pod-selector=agents.agentvisor.dev/task={task}"],
            capture_output=True, text=True,
        )
        node_free_after = time.monotonic() - start
        if drain.returncode != 0:
            sys.exit(f"the node was not free in time: {drain.stderr}")
        moved = wait_for(task, "epoch 2", lambda s: s.get("epoch") == 2 and s.get("phase") in ("Running", "Succeeded"))
        logs.append(follow_logs(moved["podName"]))
        after = wait_for(task, "succeeded", lambda s: s.get("phase") == "Succeeded")
    finally:
        kubectl("taint", "node", node, f"{TAINT}-")
        kubectl("uncordon", node)

    seen = [event for log in logs for event in events(log)]
    steps = collections.Counter((e["node"], e["batch"]) for e in seen if e["event"] == "step")
    stats = dest_stats()
    return {
        "scenario": scenario,
        "warning_seconds": setup["warning"],
        "node_free_after": round(node_free_after, 1),
        "changed_node": after["nodeName"] != node,
        "moves": after["moves"],
        "step_abandoned": any(e["event"] == "paused" and e["step_abandoned"] for e in seen),
        "steps_done": len(steps),
        "steps_rerun": sum(steps.values()) - len(steps),
        "writes_applied": stats["applied"],
        "writes_replayed": stats["replayed"],
        "duplicate_writes": stats["duplicates"],
    }


def as_expected(row):
    batches = SCENARIOS[row["scenario"]]["batches"]
    abandoned = row["scenario"] != "enough_time"
    return (
        row["changed_node"]
        and row["moves"] == 1
        and row["node_free_after"] < row["warning_seconds"]
        and row["step_abandoned"] == abandoned
        and row["steps_done"] == batches * 3
        and row["steps_rerun"] == int(abandoned)
        and row["writes_applied"] == batches
        and row["writes_replayed"] == int(row["scenario"] == "during_write")
        and row["duplicate_writes"] == 0
    )


def main():
    rows = []
    for scenario in SCENARIOS:
        task = f"spot-{scenario.replace('_', '-')}-{int(time.time())}"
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
        print(f"{name:<18}" + "".join(f"{row[name]!s:>14}" for row in rows))

    passed = all(map(as_expected, rows))
    print("every agent left in time and nothing was written twice" if passed else "UNEXPECTED RESULT")
    sys.exit(0 if passed else 1)


if __name__ == "__main__":
    main()
