import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from langgraph.runtime import RunControl

from agentvisor_sdk.log import log


class Control:
    def __init__(self, task_id: str, epoch: int):
        self.run_control = RunControl()
        self.stop = threading.Event()
        self._lock = threading.Lock()
        self._status = {
            "task_id": task_id,
            "epoch": epoch,
            "state": "starting",
            "step": None,
            "step_abandoned": False,
        }
        self._counts = {"steps": 0, "tools_replayed": 0, "stale_writes_rejected": 0}

    def status(self) -> dict:
        with self._lock:
            return {**self._status, "counts": dict(self._counts)}

    def count(self, name: str) -> None:
        with self._lock:
            self._counts[name] += 1

    def checkpoint_saved(self, step: int) -> None:
        with self._lock:
            self._status["step"] = step
            if step > 0:
                self._counts["steps"] += 1

    def set(self, **changes) -> None:
        with self._lock:
            self._status.update(changes)

    def started(self) -> None:
        with self._lock:
            if self._status["state"] == "starting":
                self._status["state"] = "running"

    def request_pause(self, deadline_seconds: float) -> None:
        with self._lock:
            if self._status["state"] not in ("starting", "running"):
                return
            self._status["state"] = "pausing"
        log("pausing", deadline_seconds=deadline_seconds)
        self.run_control.request_drain("pause")
        timer = threading.Timer(deadline_seconds, self._deadline_missed)
        timer.daemon = True
        timer.start()

    def _deadline_missed(self) -> None:
        with self._lock:
            if self._status["state"] != "pausing":
                return
            self._status.update(state="paused", step_abandoned=True)
            step = self._status["step"]
        log("paused", step=step, step_abandoned=True)


def serve(control: Control, port: int) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def reply(self, code: int, body: dict) -> None:
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == "/status":
                self.reply(200, control.status())
            elif self.path == "/healthz":
                self.reply(200, {"status": "ok"})
            else:
                self.reply(404, {"error": "not found"})

        def do_POST(self):
            if self.path != "/pause":
                return self.reply(404, {"error": "not found"})
            try:
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
                deadline = float(body.get("deadline_seconds", 60))
                if not 0 <= deadline <= 86400:
                    raise ValueError
            except (ValueError, TypeError, AttributeError):
                return self.reply(400, {"error": "deadline_seconds must be a number from 0 to 86400"})
            control.request_pause(deadline)
            self.reply(202, control.status())

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server
