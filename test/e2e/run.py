import argparse
import collections
import csv
import itertools
import json
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, replace
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RESULTS = Path(__file__).parent / "results" / "e2e.csv"
GEMINI_RESULTS = Path(__file__).parent / "results" / "e2e_gemini.csv"
LOGS = Path(__file__).parent / "logs"
NAMESPACE = "agentvisor"
DEST = f"/api/v1/namespaces/{NAMESPACE}/services/dest-api:80/proxy"
MODES = ("baseline", "agentvisor")
LONGEST_NORMAL_GAP = 1.0
GEMINI_BATCHES = 20
PROBE = """
import socket, time
while True:
    try:
        for host, port in (("postgres-rw", 5432), ("source-api", 80), ("dest-api", 80)):
            socket.create_connection((host, port), timeout=2).close()
        break
    except OSError:
        time.sleep(0.5)
"""


def command(*args, stdin=None, check=True, timeout=150):
    result = subprocess.run(args, input=stdin, capture_output=True, text=True, timeout=timeout)
    if check and result.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} failed: {result.stderr.strip()}")
    return result


def kubectl(*args, **options):
    return command("kubectl", "-n", NAMESPACE, *args, **options).stdout


def dest_post(path):
    kubectl("create", "--raw", f"{DEST}/{path}", "-f", "-", stdin="{}")


def dest_history():
    return json.loads(kubectl("get", "--raw", f"{DEST}/history"))


def wait_until(what, ready, seconds):
    deadline = time.monotonic() + seconds
    while not (result := ready()):
        if time.monotonic() > deadline:
            raise TimeoutError(what)
        time.sleep(0.3)
    return result


@dataclass
class Scenario:
    disrupt: callable
    batches: int = 150
    llm_latency: float = 0.1
    pause_deadline: int = 60
    timeout: int = 180


class Run:
    def __init__(self, scenario, mode, llm="mock", requests_per_minute=None):
        self.scenario = scenario
        self.setup = SCENARIOS[scenario]
        self.llm = llm
        self.requests_per_minute = requests_per_minute
        if llm != "mock":
            self.setup = replace(self.setup, batches=GEMINI_BATCHES, timeout=900)
        self.mode = mode
        self.name = f"{scenario.replace('_', '-')}-{mode[0]}-{int(time.time())}"
        label = "agents.agentvisor.dev/task" if mode == "agentvisor" else "batch.kubernetes.io/job-name"
        self.selector = f"{label}={self.name}"
        self.logs = {}
        self.replaced_logs = {}
        self.cleanups = []
        self.watching = True

    def manifest(self):
        settings = {
            "source": "http://source-api/records",
            "dest": "http://dest-api/write",
            "batches": self.setup.batches,
            "llm_latency_seconds": self.setup.llm_latency,
            "llm": self.llm,
            "llm_requests_per_minute": self.requests_per_minute,
        }
        if self.mode == "agentvisor":
            path = ROOT / "operator/config/samples/pipeline.yaml"
            task = json.loads(kubectl("create", "--dry-run=client", "-o", "json", "-f", str(path)))
            task["metadata"]["name"] = self.name
            task["spec"].update(input=settings, pauseDeadlineSeconds=self.setup.pause_deadline)
            if self.llm != "mock":
                task["spec"]["envFrom"] = [{"secretRef": {"name": "gemini"}}]
            return task
        path = ROOT / "deploy/agent/pipeline-pod.yaml"
        pod = json.loads(kubectl("create", "--dry-run=client", "-o", "json", "-f", str(path)))
        values = {
            "AGENTVISOR_TASK_ID": self.name,
            "AGENT_MODE": "baseline",
            "AGENTVISOR_INPUT": json.dumps(settings),
        }
        if self.llm != "mock":
            pod["spec"]["containers"][0]["envFrom"] = [{"secretRef": {"name": "gemini"}}]
        for env in pod["spec"]["containers"][0]["env"]:
            env["value"] = values.get(env["name"], env.get("value"))
            if env["value"] is None:
                del env["value"]
        return {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": self.name},
            "spec": {"template": {"spec": pod["spec"]}},
        }

    @property
    def resource(self):
        return f"{'agenttask' if self.mode == 'agentvisor' else 'job'}/{self.name}"

    def pods(self):
        items = json.loads(kubectl("get", "pods", "-l", self.selector, "-o", "json"))["items"]
        return sorted(items, key=lambda pod: (pod["metadata"]["creationTimestamp"], pod["metadata"]["name"]))

    def follow_new_pods(self):
        while self.watching:
            try:
                for pod in self.pods():
                    name = pod["metadata"]["name"]
                    if name not in self.logs and pod["status"]["phase"] in ("Running", "Succeeded", "Failed"):
                        self.logs[name] = subprocess.Popen(
                            ["kubectl", "-n", NAMESPACE, "logs", "-f", name],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
                        )
                        threading.Thread(target=self.read_log, args=(name,), daemon=True).start()
            except (RuntimeError, subprocess.TimeoutExpired):
                pass
            time.sleep(0.5)

    def read_log(self, name):
        lines = self.replaced_logs.setdefault(name, [])
        for line in self.logs[name].stdout:
            lines.append(line)

    def finished(self):
        found = json.loads(kubectl("get", self.resource, "-o", "json")).get("status", {})
        if self.mode == "agentvisor":
            return found.get("phase") if found.get("phase") in ("Succeeded", "Failed", "NeedsAttention") else None
        done = {c["type"] for c in found.get("conditions", []) if c["status"] == "True"}
        if done & {"Complete", "SuccessCriteriaMet"}:
            return "Succeeded"
        return "Failed" if done & {"Failed", "FailureTarget"} else None

    def written(self):
        return len({write["write_id"] for write in dest_history()["writes"]})

    def wait_for_writes(self, share):
        wanted = int(self.setup.batches * share)
        wait_until(f"{wanted} writes", lambda: self.written() >= wanted, self.setup.timeout)

    def interrupt_a_write(self, seconds=3):
        dest_post(f"hold?seconds={seconds}")
        wait_until("a write in progress", lambda: dest_history()["holding"], 30 if self.llm == "mock" else 300)

    def current_pod(self):
        def running():
            pods = [p for p in self.pods() if p["status"]["phase"] == "Running" and "deletionTimestamp" not in p["metadata"]]
            return pods[-1] if pods else None

        pod = wait_until("a running pod", running, 180)
        return pod["metadata"]["name"], pod["spec"]["nodeName"]

    def drain(self, node, timeout=120):
        self.cleanups.append(lambda: kubectl("uncordon", node))
        return command(
            "kubectl", "drain", node, "--ignore-daemonsets", f"--timeout={timeout}s", f"--pod-selector={self.selector}",
            check=False, timeout=timeout + 30,
        )

    def stop_node(self, node):
        def bring_back():
            command("docker", "start", node)
            wait_until_usable(node)

        self.cleanups.append(bring_back)
        command("docker", "stop", "-t", "1", node)

    def measure(self):
        started = time.monotonic()
        outcome = "TimedOut"
        problem = ""
        dest_post("reset")
        kubectl("create", "-f", "-", stdin=json.dumps(self.manifest()))
        watcher = threading.Thread(target=self.follow_new_pods, daemon=True)
        watcher.start()
        try:
            self.setup.disrupt(self)
            left = self.setup.timeout - (time.monotonic() - started)
            outcome = wait_until("the end", self.finished, max(left, 1))
        except (TimeoutError, RuntimeError) as error:
            problem = str(error)
        seconds = time.monotonic() - started
        time.sleep(1.5)
        self.watching = False
        watcher.join()
        LOGS.mkdir(exist_ok=True)
        for pod, lines in self.replaced_logs.items():
            (LOGS / f"{pod}.log").write_text("".join(lines), encoding="utf-8")
        try:
            row = self.row(outcome, seconds)
        finally:
            for undo in reversed(self.cleanups):
                undo()
            for log in self.logs.values():
                log.kill()
            kubectl("delete", self.resource)
            kubectl("wait", "--for=delete", "pod", "-l", self.selector, "--timeout=120s", check=False)
        if problem:
            print(f"  problem: {problem}", flush=True)
        return row

    def row(self, outcome, seconds):
        events = [json.loads(line) for lines in self.replaced_logs.values() for line in lines if line.startswith("{") and line.endswith("}\n")]
        steps = collections.Counter((e["node"], e["batch"]) for e in events if e["event"] == "step")
        writes = dest_history()["writes"]
        first = {}
        for write in writes:
            first.setdefault(write["write_id"], write["at"])
        gaps = [b - a for a, b in itertools.pairwise(first.values())]
        applied = [write["write_id"] for write in writes if not write["replayed"]]
        return {
            "time": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "scenario": self.scenario,
            "mode": self.mode,
            "completed": outcome == "Succeeded" and len(first) == self.setup.batches,
            "steps_lost": self.setup.batches * 3 - len(steps),
            "steps_rerun": sum(steps.values()) - len(steps),
            "duplicate_writes": len(applied) - len(set(applied)),
            "stale_writes_rejected": sum(e["event"] == "stale_write_rejected" for e in events),
            "downtime_seconds": round(sum(gap for gap in gaps if gap > LONGEST_NORMAL_GAP), 1) if self.llm == "mock" else "",
            "moves": len(self.logs) - 1,
            "seconds": round(seconds, 1),
        }


def node_ready(node):
    conditions = json.loads(kubectl("get", "node", node, "-o", "json"))["status"]["conditions"]
    return any(c["type"] == "Ready" and c["status"] == "True" for c in conditions)


def wait_until_usable(node):
    wait_until(f"{node} ready", lambda: node_ready(node), 120)
    probe = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": "network-probe"},
        "spec": {
            "nodeName": node,
            "restartPolicy": "OnFailure",
            "containers": [
                {
                    "name": "probe",
                    "image": "agentvisor/pipeline-agent:dev",
                    "imagePullPolicy": "Never",
                    "command": [".venv/bin/python", "-c", PROBE],
                }
            ],
        },
    }
    kubectl("create", "-f", "-", stdin=json.dumps(probe))
    try:
        kubectl("wait", "--for=jsonpath={.status.phase}=Succeeded", "pod/network-probe", "--timeout=90s")
    finally:
        kubectl("delete", "pod", "network-probe", "--grace-period=1")


def taint(run, node):
    key = "agentvisor.dev/reclaimed"
    run.cleanups.append(lambda: kubectl("taint", "node", node, f"{key}-"))
    kubectl("taint", "node", node, f"{key}=true:NoSchedule")


def normal(run):
    pass


def drain(run):
    run.wait_for_writes(0.3)
    _, node = run.current_pod()
    run.interrupt_a_write()
    run.drain(node)


def scale_down(run):
    run.wait_for_writes(0.3)
    pod, node = run.current_pod()
    run.interrupt_a_write()
    taint(run, node)
    eviction = json.dumps({"apiVersion": "policy/v1", "kind": "Eviction", "metadata": {"name": pod, "namespace": NAMESPACE}})
    path = f"/api/v1/namespaces/{NAMESPACE}/pods/{pod}/eviction"
    for _ in range(20):
        result = command("kubectl", "create", "--raw", path, "-f", "-", stdin=eviction, check=False)
        if result.returncode == 0 or "NotFound" in result.stderr:
            break
        time.sleep(5)
    wait_until("the pod to leave", lambda: pod not in {p["metadata"]["name"] for p in run.pods()}, 60)
    run.stop_node(node)


def spot(warning, hold):
    def disrupt(run):
        run.wait_for_writes(0.3)
        _, node = run.current_pod()
        run.interrupt_a_write(hold)
        taint(run, node)
        run.drain(node, warning)
        run.stop_node(node)

    return disrupt


def pod_killed(run):
    run.wait_for_writes(0.3)
    pod, _ = run.current_pod()
    run.interrupt_a_write()
    kubectl("delete", "pod", pod, "--grace-period=0", "--force")


def node_stopped(run):
    run.wait_for_writes(0.3)
    _, node = run.current_pod()
    run.interrupt_a_write()
    run.stop_node(node)


def split_brain(run):
    run.wait_for_writes(0.02)
    pod, node = run.current_pod()
    found = json.loads(kubectl("get", "pod", pod, "-o", "json"))
    container = found["status"]["containerStatuses"][0]["containerID"].split("//")[1]
    run.cleanups.append(lambda: wait_until_usable(node))
    run.cleanups.append(lambda: command("docker", "exec", node, "systemctl", "start", "kubelet"))
    command("docker", "exec", node, "systemctl", "stop", "kubelet")
    wait_until("the end", run.finished, run.setup.timeout)
    logs = command("docker", "exec", node, "crictl", "logs", container).stdout
    run.replaced_logs[pod] = logs.splitlines(keepends=True)


def several_moves(run):
    for share in (0.2, 0.45, 0.7):
        run.wait_for_writes(share)
        pod, node = run.current_pod()
        run.interrupt_a_write()
        run.drain(node)
        wait_until("the next pod", lambda pod=pod: run.current_pod()[0] != pod, 180)
        kubectl("uncordon", node)


SCENARIOS = {
    "normal": Scenario(normal, batches=400, llm_latency=0),
    "drain": Scenario(drain),
    "scale_down": Scenario(scale_down),
    "spot_120s": Scenario(spot(120, 3)),
    "spot_short": Scenario(spot(15, 20), pause_deadline=3),
    "pod_killed": Scenario(pod_killed),
    "several_moves": Scenario(several_moves, timeout=420),
    "node_stopped": Scenario(node_stopped, timeout=600),
    "split_brain": Scenario(split_brain, batches=1900, llm_latency=0.2, timeout=900),
}


def save(row, path):
    path.parent.mkdir(exist_ok=True)
    new = not path.exists()
    with path.open("a", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=row, lineterminator="\n")
        if new:
            writer.writeheader()
        writer.writerow(row)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", choices=["all", *SCENARIOS], default="all")
    parser.add_argument("--mode", choices=["both", *MODES], default="both")
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--llm", default="mock")
    parser.add_argument("--requests-per-minute", type=float)
    options = parser.parse_args()
    if options.llm != "mock" and command("kubectl", "-n", NAMESPACE, "get", "secret", "gemini", check=False).returncode != 0:
        sys.exit("there is no Gemini key in the cluster: run `make gemini-key` first")

    scenarios = SCENARIOS if options.scenario == "all" else [options.scenario]
    modes = MODES if options.mode == "both" else [options.mode]
    broken = 0
    for _, scenario, mode in itertools.product(range(options.runs), scenarios, modes):
        row = Run(scenario, mode, options.llm, options.requests_per_minute).measure()
        if options.llm != "mock":
            row["llm"] = options.llm
        save(row, RESULTS if options.llm == "mock" else GEMINI_RESULTS)
        print("  ".join(f"{key}={value}" for key, value in row.items() if key != "time"), flush=True)
        if mode == "agentvisor":
            broken += not row["completed"] or row["steps_lost"] != 0 or row["duplicate_writes"] != 0
    print("agentvisor kept its promises" if not broken else f"UNEXPECTED RESULT in {broken} agentvisor runs")
    sys.exit(1 if broken else 0)


if __name__ == "__main__":
    main()
