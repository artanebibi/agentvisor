import itertools
from typing import TypedDict

import psycopg
import pytest
from langgraph.graph import END, START, StateGraph
from psycopg.rows import dict_row

from agentvisor_sdk import run_or_resume
from agentvisor_sdk.schema import create_tables
from agentvisor_sdk.testing import postgres


class Killed(BaseException):
    pass


class State(TypedDict, total=False):
    value: str
    trail: list[str]


def graph_of(*nodes, retry_policy=None):
    def build(checkpointer):
        graph = StateGraph(State)
        names = [node.__name__ for node in nodes]
        for node in nodes:
            graph.add_node(node.__name__, node, retry_policy=retry_policy)
        for a, b in itertools.pairwise([START, *names, END]):
            graph.add_edge(a, b)
        return graph.compile(checkpointer=checkpointer)

    return build


@pytest.fixture(scope="session")
def database_url():
    with postgres() as url:
        yield url


@pytest.fixture
def query(database_url):
    with psycopg.connect(database_url, autocommit=True) as conn:
        yield lambda sql, *params: conn.execute(sql, params).fetchall()


@pytest.fixture
def lease(database_url):
    with psycopg.connect(database_url, autocommit=True, row_factory=dict_row) as conn:
        create_tables(conn)

        def until(moment):
            conn.execute(
                "INSERT INTO cluster_lease (cluster, valid_until) VALUES ('here', %s::timestamptz)"
                " ON CONFLICT (only_row) DO UPDATE SET valid_until = EXCLUDED.valid_until",
                (moment,),
            )

        until("infinity")
        yield until
        until("infinity")


@pytest.fixture
def task_id(request):
    return request.node.name


@pytest.fixture
def run(monkeypatch, database_url, task_id, lease):
    def _run(build, epoch=1, port=0, replicated=False):
        monkeypatch.setenv("AGENTVISOR_REPLICATED", str(replicated).lower())
        monkeypatch.setenv("DATABASE_URL", database_url)
        monkeypatch.setenv("AGENTVISOR_TASK_ID", task_id)
        monkeypatch.setenv("AGENTVISOR_EPOCH", str(epoch))
        monkeypatch.setenv("AGENTVISOR_CONTROL_PORT", str(port))
        return run_or_resume(build, {"value": "start"})

    return _run
