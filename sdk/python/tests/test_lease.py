import threading
import time

import psycopg
import pytest
from conftest import graph_of

from agentvisor_sdk import agentvisor_tool
from agentvisor_sdk.runner import EXIT_STALE
from agentvisor_sdk.schema import LEASE_EXPIRED

COUNT = "SELECT count(*) FROM outbox WHERE task_id = %s"


def agent(lease, calls):
    @agentvisor_tool()
    def send(text):
        calls.append(time.monotonic())
        return text

    def cut_off(state):
        lease("-infinity")
        return {"value": "cut off"}

    def act(state):
        return {"value": send(state["value"])}

    return graph_of(cut_off, act)


def start(run, build, replicated=True):
    result = []
    thread = threading.Thread(target=lambda: result.append(run(build, replicated=replicated)))
    thread.start()
    return thread, result


def test_agent_waits_without_a_lease_and_then_continues(run, lease, query, task_id):
    calls = []
    thread, result = start(run, agent(lease, calls))
    time.sleep(2)
    before = query(COUNT, task_id)
    time.sleep(1)
    assert thread.is_alive() and calls == [] and query(COUNT, task_id) == before
    back = time.monotonic()
    lease("infinity")
    thread.join(10)
    assert result == [0]
    assert len(calls) == 1 and calls[0] > back


def test_agent_stops_when_another_cluster_took_the_task(run, lease, query, task_id):
    calls = []
    thread, result = start(run, agent(lease, calls))
    time.sleep(2)
    query("UPDATE task_owner SET epoch = 2, owner_pod = 'cluster west' WHERE task_id = %s RETURNING 1", task_id)
    lease("infinity")
    thread.join(10)
    assert result == [EXIT_STALE] and calls == []


def test_task_without_replication_needs_no_lease(run, lease):
    calls = []
    assert run(agent(lease, calls)) == 0
    assert len(calls) == 1


def test_lease_is_checked_at_the_time_of_the_write(database_url, lease, task_id):
    with psycopg.connect(database_url) as conn:
        conn.execute("INSERT INTO replicated_task (task_id) VALUES (%s)", (task_id,))
        conn.execute("SELECT set_config('agentvisor.epoch', '1', true)")
        lease(str(conn.execute("SELECT clock_timestamp() + interval '0.5 s'").fetchone()[0]))
        write = "INSERT INTO llm_journal VALUES (%s, '', %s, 0, 1, '1')"
        conn.execute(write, (task_id, 1))
        time.sleep(0.8)
        with pytest.raises(psycopg.Error) as refused:
            conn.execute(write, (task_id, 2))
        assert refused.value.sqlstate == LEASE_EXPIRED
