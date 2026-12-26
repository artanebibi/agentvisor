import json

import pytest
from conftest import Killed, graph_of

from agentvisor_sdk import agentvisor_tool
from agentvisor_sdk.session import FencedSaver


@pytest.mark.parametrize("killed_at", range(1, 6))
def test_agent_killed_before_a_checkpoint_still_runs_every_step(run, monkeypatch, killed_at):
    save = FencedSaver.put
    saves = 0
    done = []

    def dying_save(self, *args):
        nonlocal saves
        saves += 1
        if saves == killed_at:
            raise Killed
        return save(self, *args)

    def step(name):
        def node(state):
            done.append(name)
            return {"trail": [*state.get("trail", []), name]}

        node.__name__ = name
        return node

    build = graph_of(step("a"), step("b"), step("c"))
    monkeypatch.setattr(FencedSaver, "put", dying_save)
    with pytest.raises(Killed):
        run(build, epoch=1)
    assert run(build, epoch=2) == 0
    assert done == ["a", "b", "c"]


def test_report_counts_the_work_of_this_pod_only(run, monkeypatch, tmp_path):
    report = tmp_path / "termination-log"
    report.touch()
    monkeypatch.setenv("AGENTVISOR_TERMINATION_LOG", str(report))
    sent = []
    kills = [Killed]

    @agentvisor_tool()
    def send(text):
        sent.append(text)

    def first(state):
        return {"value": "one"}

    def second(state):
        send("hello")
        if kills:
            raise kills.pop()
        return {"value": "two"}

    build = graph_of(first, second)
    with pytest.raises(Killed):
        run(build, epoch=1)
    assert json.loads(report.read_text())["counts"] == {"steps": 1, "tools_replayed": 0, "stale_writes_rejected": 0}
    assert run(build, epoch=2) == 0
    assert json.loads(report.read_text())["counts"] == {"steps": 1, "tools_replayed": 1, "stale_writes_rejected": 0}
    assert sent == ["hello"]
