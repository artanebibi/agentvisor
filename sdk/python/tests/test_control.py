import json
import socket
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import pytest
from conftest import graph_of

from agentvisor_sdk import runner
from agentvisor_sdk.runner import EXIT_FINISHED, EXIT_PAUSED, EXIT_STALE


def request(port, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", data=data, timeout=5) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


def wait_for_state(port, state):
    deadline = time.monotonic() + 10
    while (status := request(port, "/status")[1])["state"] != state:
        assert time.monotonic() < deadline, status
        time.sleep(0.02)
    return status


@pytest.fixture
def agent(run, monkeypatch):
    controls = []
    original = runner.Control
    monkeypatch.setattr(runner, "Control", lambda *args: controls.append(original(*args)) or controls[-1])
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]

    entered, release, ran = threading.Event(), threading.Event(), []

    def first(state):
        ran.append("first")
        entered.set()
        if len(ran) == 1:
            assert release.wait(20)
        return {"value": "first"}

    def second(state):
        ran.append("second")
        return {"value": "second"}

    build = graph_of(first, second)
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(run, build, 1, port)
        assert entered.wait(20), future.exception(timeout=1)
        yield port, release, ran, controls, future, lambda: run(build, epoch=2)
        release.set()
        controls[0].stop.set()


def test_pause_stops_after_the_current_step_and_resume_continues(agent):
    port, release, ran, controls, future, resume = agent
    assert request(port, "/healthz") == (200, {"status": "ok"})
    assert request(port, "/status")[1]["state"] == "running"
    code, status = request(port, "/pause", {"deadline_seconds": 30})
    assert (code, status["state"]) == (202, "pausing")
    release.set()
    status = wait_for_state(port, "paused")
    assert (status["step"], status["step_abandoned"]) == (1, False)
    assert ran == ["first"]
    assert not future.done()
    controls[0].stop.set()
    assert future.result(timeout=10) == EXIT_PAUSED
    assert resume() == EXIT_FINISHED
    assert ran == ["first", "second"]


def test_missed_deadline_abandons_the_step_and_it_is_rerun(agent):
    port, release, ran, controls, future, resume = agent
    request(port, "/pause", {"deadline_seconds": 0.2})
    status = wait_for_state(port, "paused")
    assert (status["step"], status["step_abandoned"]) == (0, True)
    assert resume() == EXIT_FINISHED
    assert ran == ["first", "first", "second"]
    release.set()
    assert future.result(timeout=10) == EXIT_STALE
    assert ran == ["first", "first", "second"]


@pytest.mark.parametrize("body", [{"deadline_seconds": "soon"}, {"deadline_seconds": -1}, [1]])
def test_bad_pause_request_is_refused_and_ignored(agent, body):
    port = agent[0]
    assert request(port, "/pause", body)[0] == 400
    assert request(port, "/status")[1]["state"] == "running"
    assert request(port, "/nothing")[0] == 404
