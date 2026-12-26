import pytest
from conftest import Killed, graph_of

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
