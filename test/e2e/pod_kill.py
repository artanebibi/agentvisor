import collections
import csv
import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RESULTS = Path(__file__).parent / "results" / "pod_kill.csv"
NAMESPACE = "agentvisor"
DEST = f"/api/v1/namespaces/{NAMESPACE}/services/dest-api:80/proxy"
BATCHES = 40
KILL_AT_WRITE = 15
HOLD_SECONDS = 20


def kubectl(*args, stdin=None):
    result = subprocess.run(
        ["kubectl", "-n", NAMESPACE, *args], input=stdin, capture_output=True, text=True, timeout=120
    )
    if result.returncode != 0:
        sys.exit(f"kubectl {' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout


def dest_stats():
    return json.loads(kubectl("get", "--raw", f"{DEST}/stats"))


def reset_dest(hold_write=0, hold_seconds=0):
    query = f"hold_write={hold_write}&hold_seconds={hold_seconds}"
    kubectl("create", "--raw", f"{DEST}/reset?{query}", "-f", "-", stdin="{}")


class AgentPod:
    def __init__(self, mode, task_id, epoch):
        self.name = f"{task_id}-e{epoch}"
        manifest = kubectl("create", "--dry-run=client", "-o", "json", "-f", str(ROOT / "deploy/agent/pipeline-pod.yaml"))
        pod = json.loads(manifest)
        pod["metadata"]["name"] = self.name
        settings = {
            "AGENTVISOR_TASK_ID": task_id,
            "AGENTVISOR_EPOCH": str(epoch),
            "AGENT_MODE": mode,
            "BATCHES": str(BATCHES),
        }
        for env in pod["spec"]["containers"][0]["env"]:
            if env["name"] in settings:
                env["value"] = settings[env["name"]]
        kubectl("create", "-f", "-", stdin=json.dumps(pod))
        self.logs = subprocess.Popen(
            ["kubectl", "-n", NAMESPACE, "logs", "-f", self.name, "--pod-running-timeout=60s"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )

    def force_delete(self):
        kubectl("delete", "pod", self.name, "--grace-period=0", "--force")

    def wait_until_stopped(self):
        output, errors = self.logs.communicate(timeout=120)
        if self.logs.returncode != 0:
            sys.exit(f"reading logs of {self.name} failed: {errors.strip()}")
        return [json.loads(line) for line in output.splitlines() if line.startswith("{")]


def run(mode, scenario, run_id):
    task_id = f"{mode}-{run_id}-{scenario}"
    reset_dest(KILL_AT_WRITE, HOLD_SECONDS) if scenario == "killed" else reset_dest()
    start = time.monotonic()
    pod = AgentPod(mode, task_id, epoch=1)
    events = []
    if scenario == "killed":
        deadline = time.monotonic() + 90
        while dest_stats()["received"] < KILL_AT_WRITE:
            if time.monotonic() > deadline:
                sys.exit(f"{pod.name} never reached write {KILL_AT_WRITE}")
            time.sleep(0.2)
        pod.force_delete()
        events += pod.wait_until_stopped()
        pod = AgentPod(mode, task_id, epoch=2)
    events += pod.wait_until_stopped()
    seconds = time.monotonic() - start

    steps = collections.Counter((e["node"], e["batch"]) for e in events if e["event"] == "step")
    stats = dest_stats()
    kubectl("delete", "pod", pod.name)
    return {
        "mode": mode,
        "scenario": scenario,
        "finished": any(e["event"] == "finished" for e in events),
        "steps_done": len(steps),
        "steps_rerun": sum(steps.values()) - len(steps),
        "writes_received": stats["received"],
        "writes_replayed": stats["replayed"],
        "duplicate_writes": stats["duplicates"],
        "restarts": int(scenario == "killed"),
        "seconds": round(seconds, 1),
    }


def main():
    for name in ("source-api", "dest-api"):
        if kubectl("get", "deployment", name, "--ignore-not-found", "-o", "jsonpath={.status.readyReplicas}") != "1":
            sys.exit(f"{name} is not running: run `make images mocks` first")

    run_id = int(time.time())
    rows = []
    for mode in ("baseline", "agentvisor"):
        for scenario in ("clean", "killed"):
            print(f"running: {mode}, {scenario}", flush=True)
            rows.append(run(mode, scenario, run_id))

    RESULTS.parent.mkdir(exist_ok=True)
    with RESULTS.open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)

    print()
    for column in rows[0]:
        print(f"{column:<18}" + "".join(f"{str(row[column]):>12}" for row in rows))
    print(f"\nsaved to {RESULTS.relative_to(ROOT).as_posix()}")

    duplicates = {(row["mode"], row["scenario"]): row["duplicate_writes"] for row in rows}
    shown = (
        all(row["finished"] and row["steps_done"] == BATCHES * 3 for row in rows)
        and duplicates["baseline", "clean"] == 0
        and duplicates["baseline", "killed"] >= 1
        and duplicates["agentvisor", "clean"] == duplicates["agentvisor", "killed"] == 0
    )
    print("agentvisor prevents the duplicate" if shown else "UNEXPECTED RESULT")
    sys.exit(0 if shown else 1)


if __name__ == "__main__":
    main()
