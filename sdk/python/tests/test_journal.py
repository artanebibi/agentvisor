import json

import pytest
from conftest import Killed, graph_of
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langgraph.types import RetryPolicy

from agentvisor_sdk import JournaledChatModel, MockChatModel, agentvisor_tool
from agentvisor_sdk.runner import EXIT_FINISHED, EXIT_NEEDS_ATTENTION


class CountingModel(BaseChatModel):
    calls: list = []

    @property
    def _llm_type(self):
        return "counting"

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        self.calls.append(messages)
        reply = AIMessage(
            content=f"answer {len(self.calls)}",
            tool_calls=[{"name": "send", "args": {"n": len(self.calls)}, "id": "1"}],
        )
        return ChatResult(generations=[ChatGeneration(message=reply)])


def killed_once_after(*tool_calls):
    state = {"runs": 0, "results": []}

    def node(_):
        state["runs"] += 1
        state["results"].append([call() for call in tool_calls])
        if state["runs"] == 1:
            raise Killed
        return {"value": "done"}

    return node, state


def test_completed_call_is_not_repeated(run):
    sent = []

    @agentvisor_tool()
    def send(item):
        sent.append(item)
        return {"items": (item, len(sent))}

    node, state = killed_once_after(lambda: send("a"), lambda: send("b"))
    with pytest.raises(Killed):
        run(graph_of(node))
    assert run(graph_of(node), epoch=2) == EXIT_FINISHED
    assert sent == ["a", "b"]
    assert state["results"][0] == state["results"][1] == [{"items": ["a", 1]}, {"items": ["b", 2]}]


def test_identical_calls_in_one_step_are_separate(run):
    sent = []

    @agentvisor_tool()
    def send(item):
        sent.append(item)
        return len(sent)

    node, state = killed_once_after(lambda: send("a"), lambda: send("a"))
    with pytest.raises(Killed):
        run(graph_of(node))
    run(graph_of(node), epoch=2)
    assert len(sent) == 2
    assert state["results"] == [[1, 2], [1, 2]]


def test_same_call_in_a_later_step_is_not_mistaken_for_a_rerun(run):
    sent = []

    @agentvisor_tool()
    def send(item):
        sent.append(item)

    def one(state):
        send("a")
        return {"value": "1"}

    def two(state):
        send("a")
        return {"value": "2"}

    assert run(graph_of(one, two)) == EXIT_FINISHED
    assert sent == ["a", "a"]


def killed_tool(**options):
    seen = []

    @agentvisor_tool(**options)
    def send(item, idempotency_key=None):
        seen.append(idempotency_key)
        if len(seen) == 1:
            raise Killed
        return "sent"

    def node(state):
        return {"value": send("a")}

    return node, seen


def test_uncertain_call_stops_the_run_and_reports_it(run, capsys, query, task_id, tmp_path, monkeypatch):
    report = tmp_path / "termination-log"
    report.touch()
    monkeypatch.setenv("AGENTVISOR_TERMINATION_LOG", str(report))
    node, seen = killed_tool()
    with pytest.raises(Killed):
        run(graph_of(node))
    capsys.readouterr()
    assert run(graph_of(node), epoch=2) == EXIT_NEEDS_ATTENTION
    assert len(seen) == 1
    assert "send at step 1" in json.loads(capsys.readouterr().out.splitlines()[-1])["detail"]
    assert query("SELECT status FROM tool_journal WHERE task_id = %s", task_id) == [("intended",)]
    status = json.loads(report.read_text())
    assert (status["state"], status["epoch"], status["step"]) == ("needs_attention", 2, 0)
    assert "send at step 1" in status["detail"]


def test_uncertain_call_is_not_hidden_by_a_broad_except(run):
    node, seen = killed_tool()

    def careless(state):
        try:
            return node(state)
        except Exception:
            return {"value": "ignored"}

    with pytest.raises(Killed):
        run(graph_of(careless))
    assert run(graph_of(careless), epoch=2) == EXIT_NEEDS_ATTENTION


def test_uncertain_idempotent_call_is_retried(run):
    node, seen = killed_tool(idempotent=True)
    with pytest.raises(Killed):
        run(graph_of(node))
    assert run(graph_of(node), epoch=2) == EXIT_FINISHED
    assert len(seen) == 2


def test_uncertain_call_with_a_key_is_retried_with_the_same_key(run):
    node, seen = killed_tool(uses_idempotency_key=True)
    with pytest.raises(Killed):
        run(graph_of(node))
    assert run(graph_of(node), epoch=2) == EXIT_FINISHED
    assert len(seen) == 2
    assert seen[0] is not None and seen[0] == seen[1]


def test_node_retry_reuses_finished_calls_and_the_key(run):
    first_calls, keys = [], []

    @agentvisor_tool()
    def first():
        first_calls.append(1)

    @agentvisor_tool(uses_idempotency_key=True)
    def flaky(idempotency_key):
        keys.append(idempotency_key)
        if len(keys) == 1:
            raise ConnectionError("no reply")

    def node(state):
        first()
        flaky()
        return {"value": "done"}

    policy = RetryPolicy(initial_interval=0.01, jitter=False, retry_on=ConnectionError)
    assert run(graph_of(node, retry_policy=policy)) == EXIT_FINISHED
    assert first_calls == [1]
    assert len(keys) == 2 and keys[0] == keys[1]


def test_failed_call_without_a_key_is_uncertain_on_retry(run):
    calls = []

    @agentvisor_tool()
    def send():
        calls.append(1)
        raise ConnectionError("no reply")

    def node(state):
        send()

    policy = RetryPolicy(initial_interval=0.01, jitter=False, retry_on=ConnectionError)
    assert run(graph_of(node, retry_policy=policy)) == EXIT_NEEDS_ATTENTION
    assert calls == [1]


def test_rerun_step_gets_the_recorded_llm_reply(run):
    model = CountingModel(calls=[])
    llm = JournaledChatModel(inner=model)
    node, state = killed_once_after(lambda: llm.invoke("q"), lambda: llm.invoke("q"))
    with pytest.raises(Killed):
        run(graph_of(node))
    assert run(graph_of(node), epoch=2) == EXIT_FINISHED
    assert len(model.calls) == 2
    before, after = state["results"]
    assert [m.content for m in after] == [m.content for m in before] == ["answer 1", "answer 2"]
    assert after[1].tool_calls == before[1].tool_calls != []


def test_journal_needs_a_running_agent():
    @agentvisor_tool()
    def send():
        return 1

    with pytest.raises(RuntimeError, match="run_or_resume"):
        send()
    with pytest.raises(RuntimeError, match="run_or_resume"):
        JournaledChatModel(inner=MockChatModel()).invoke("q")


def test_wrong_tool_declarations_are_refused():
    async def later(): ...

    with pytest.raises(TypeError, match="async"):
        agentvisor_tool()(later)
    with pytest.raises(TypeError, match="idempotency_key"):
        agentvisor_tool(uses_idempotency_key=True)(lambda item: item)
