import pytest
from conftest import Killed
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import tool
from langgraph.graph import START, MessagesState, StateGraph
from langgraph.prebuilt import ToolNode, tools_condition

from agentvisor_sdk import JournaledChatModel, agentvisor_tool, runner
from agentvisor_sdk.runner import EXIT_FINISHED, EXIT_NEEDS_ATTENTION


class ToolChoosingModel(BaseChatModel):
    amounts: list[int]
    calls: list = []

    @property
    def _llm_type(self):
        return "tool-choosing"

    def bind_tools(self, tools, **kwargs):
        return self.bind(tools=[t.name for t in tools], **kwargs)

    def _generate(self, messages, stop=None, run_manager=None, tools=(), **kwargs):
        assert list(tools) == ["charge"]
        self.calls.append(messages)
        if isinstance(messages[-1], ToolMessage):
            reply = AIMessage(content=f"done: {messages[-1].content}")
        else:
            amount = self.amounts.pop(0)
            requests = [{"name": "charge", "args": {"customer": c, "amount": amount}, "id": c} for c in ("ann", "bob")]
            reply = AIMessage(content="", tool_calls=requests)
        return ChatResult(generations=[ChatGeneration(message=reply)])


class Agent:
    def __init__(self, uses_key=True, kill_tool=False, kill_after_llm=False):
        self.model = ToolChoosingModel(amounts=[10, 99], calls=[])
        self.charges = []
        self.kills = 1
        self.replies = []

        def charge(customer: str, amount: int, idempotency_key: str | None = None) -> str:
            """Charge a customer."""
            self.charges.append((customer, amount, idempotency_key))
            if kill_tool and customer == "bob" and self.kill_once():
                raise Killed
            return f"charged {customer} {amount}"

        self.tool = tool(agentvisor_tool(uses_idempotency_key=uses_key)(charge))
        llm = JournaledChatModel(inner=self.model).bind_tools([self.tool])

        def think(state: MessagesState):
            reply = llm.invoke(state["messages"])
            if kill_after_llm and self.kill_once():
                raise Killed
            self.replies.append(reply)
            return {"messages": [reply]}

        def build(checkpointer):
            graph = StateGraph(MessagesState)
            graph.add_node("think", think)
            graph.add_node("tools", ToolNode([self.tool]))
            graph.add_edge(START, "think")
            graph.add_conditional_edges("think", tools_condition)
            graph.add_edge("tools", "think")
            return graph.compile(checkpointer=checkpointer)

        self.build = build

    def kill_once(self):
        self.kills -= 1
        return self.kills == 0


@pytest.fixture
def start(monkeypatch, database_url, task_id):
    def _start(agent, epoch=1):
        monkeypatch.setenv("DATABASE_URL", database_url)
        monkeypatch.setenv("AGENTVISOR_TASK_ID", task_id)
        monkeypatch.setenv("AGENTVISOR_EPOCH", str(epoch))
        monkeypatch.setenv("AGENTVISOR_CONTROL_PORT", "0")
        return runner.run_or_resume(agent.build, {"messages": [("user", "charge everyone")]})

    return _start


def test_llm_does_not_see_the_idempotency_key():
    assert set(Agent().tool.args) == {"customer", "amount"}


def test_llm_chosen_tools_run_once(start):
    agent = Agent()
    assert start(agent) == EXIT_FINISHED
    assert sorted(c[:2] for c in agent.charges) == [("ann", 10), ("bob", 10)]
    assert len({key for *_, key in agent.charges}) == 2
    assert agent.replies[-1].content == "done: charged bob 10"


def test_rerun_llm_step_keeps_the_original_choice(start):
    agent = Agent(kill_after_llm=True)
    with pytest.raises(Killed):
        start(agent)
    assert start(agent, epoch=2) == EXIT_FINISHED
    assert sorted(c[:2] for c in agent.charges) == [("ann", 10), ("bob", 10)]
    assert agent.model.amounts == [99]


def test_killed_tool_is_retried_with_the_same_key(start):
    agent = Agent(kill_tool=True)
    with pytest.raises(Killed):
        start(agent)
    assert start(agent, epoch=2) == EXIT_FINISHED
    ann = [c for c in agent.charges if c[0] == "ann"]
    bob = [c for c in agent.charges if c[0] == "bob"]
    assert len(ann) == 1
    assert len(bob) == 2 and bob[0] == bob[1]
    assert agent.model.amounts == [99]


def test_killed_tool_without_a_key_stops_for_attention(start):
    agent = Agent(uses_key=False, kill_tool=True)
    with pytest.raises(Killed):
        start(agent)
    assert start(agent, epoch=2) == EXIT_NEEDS_ATTENTION
    assert len([c for c in agent.charges if c[0] == "bob"]) == 1
