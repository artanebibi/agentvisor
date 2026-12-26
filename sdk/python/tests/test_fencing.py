import threading
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest
from conftest import graph_of
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres import PostgresSaver
from psycopg.rows import dict_row

from agentvisor_sdk.errors import StaleOwner
from agentvisor_sdk.runner import EXIT_FINISHED, EXIT_STALE
from agentvisor_sdk.schema import create_tables
from agentvisor_sdk.session import CLAIM, FencedSaver, Session, open_pool

TABLES = ["checkpoints", "checkpoint_blobs", "checkpoint_writes"]


@pytest.fixture
def session(database_url, task_id):
    pools = []

    def _session(epoch):
        pool = open_pool(database_url, epoch)
        pools.append(pool)
        with pool.connection() as conn:
            create_tables(conn)
        return Session(task_id, epoch, f"pod-{epoch}", pool)

    yield _session
    for pool in pools:
        pool.close()


def save(session, value="x"):
    config = {"configurable": {"thread_id": session.task_id, "checkpoint_ns": ""}}
    checkpoint = empty_checkpoint()
    checkpoint["channel_values"] = {"records": [value]}
    checkpoint["channel_versions"] = {"records": "1"}
    saver = FencedSaver(session)
    saved = saver.put(config, checkpoint, {"source": "loop", "step": 1}, {"records": "1"})
    saver.put_writes(saved, [("records", [value])], "task")
    return saved


def rows(query, task_id):
    return {table: query(f"SELECT * FROM {table} WHERE thread_id = %s ORDER BY 1, 2, 3, 4", task_id) for table in TABLES}


def test_only_a_higher_epoch_can_claim(session):
    assert session(1).claim()
    assert not session(1).claim()
    assert session(3).claim()
    assert not session(2).claim()


def test_old_epoch_cannot_write_and_changes_nothing(session, query, task_id):
    old, new = session(1), session(2)
    assert old.claim()
    saved = save(old)
    assert new.claim()
    before = rows(query, task_id)
    assert all(before.values())

    with pytest.raises(StaleOwner):
        save(old, "stale")
    with pytest.raises(StaleOwner):
        FencedSaver(old).put_writes(saved, [("records", ["stale"])], "other-task")
    with pytest.raises(StaleOwner):
        FencedSaver(old).delete_thread(task_id)

    assert rows(query, task_id) == before
    save(new)


@pytest.mark.parametrize(
    "statement",
    [
        "INSERT INTO tool_journal (task_id, scope, step, tool_name, args_hash, occurrence, epoch, status) VALUES (%s, '', 1, 't', '', 0, 1, 'intended')",
        "INSERT INTO llm_journal (task_id, scope, step, call_index, epoch, response) VALUES (%s, '', 1, 0, 1, '{}')",
    ],
)
def test_old_epoch_cannot_write_to_the_journals(session, statement, task_id):
    old, new = session(1), session(2)
    old.claim()
    new.claim()
    with pytest.raises(StaleOwner):
        old.write(statement, (task_id,))
    new.write(statement, (task_id,))


def test_plain_langgraph_cannot_write_to_an_owned_task(session, database_url, task_id):
    session(1).claim()
    config = {"configurable": {"thread_id": task_id, "checkpoint_ns": ""}}
    with PostgresSaver.from_conn_string(database_url) as plain, pytest.raises(psycopg.Error) as error:
        plain.put(config, empty_checkpoint(), {"step": 1}, {})
    assert error.value.sqlstate == "AV001"


def test_plain_langgraph_still_works_for_tasks_without_an_owner(session, database_url, task_id):
    session(1)
    config = {"configurable": {"thread_id": task_id, "checkpoint_ns": ""}}
    with PostgresSaver.from_conn_string(database_url) as plain:
        plain.put(config, empty_checkpoint(), {"step": 1}, {})


def test_claim_waits_for_a_write_in_progress(session, task_id):
    old, new = session(1), session(2)
    old.claim()
    with ThreadPoolExecutor(1) as pool, old.pool.connection() as conn:
        with conn.transaction():
            conn.execute(
                "INSERT INTO llm_journal (task_id, scope, step, call_index, epoch, response) VALUES (%s, '', 1, 0, 1, '{}')",
                (task_id,),
            )
            claim = pool.submit(new.claim)
            with pytest.raises(TimeoutError):
                claim.result(timeout=0.5)
        assert claim.result(timeout=5)


def test_write_racing_with_a_claim_is_rejected(session, database_url, task_id):
    old = session(1)
    old.claim()
    with ThreadPoolExecutor(1) as pool, psycopg.connect(database_url, row_factory=dict_row) as claimer:
        claimer.execute(CLAIM, (task_id, 2, "pod-2"))
        write = pool.submit(save, old)
        with pytest.raises(TimeoutError):
            write.result(timeout=0.5)
        claimer.commit()
        with pytest.raises(StaleOwner):
            write.result(timeout=5)


def test_many_agents_can_create_the_tables_at_once(database_url):
    name = "fresh_schema"
    with psycopg.connect(database_url, autocommit=True) as admin:
        admin.execute(f"CREATE SCHEMA {name}")

    def start(_):
        with psycopg.connect(
            database_url, autocommit=True, row_factory=dict_row, options=f"-csearch_path={name}"
        ) as conn:
            create_tables(conn)

    with ThreadPoolExecutor(6) as pool:
        list(pool.map(start, range(6)))


def test_replaced_agent_stops_itself(run, session, task_id):
    entered, taken_over = threading.Event(), threading.Event()
    reached = []

    def first(state):
        entered.set()
        assert taken_over.wait(10)
        return {"value": "from the old pod"}

    def second(state):
        reached.append(state)
        return {}

    with ThreadPoolExecutor(1) as pool:
        old_pod = pool.submit(run, graph_of(first, second))
        assert entered.wait(20)
        assert session(2).claim()
        taken_over.set()
        assert old_pod.result(timeout=20) == EXIT_STALE
    assert reached == []


def test_agent_started_with_an_old_epoch_does_nothing(run):
    calls = []

    def node(state):
        calls.append(1)
        return {}

    assert run(graph_of(node), epoch=2) == EXIT_FINISHED
    assert run(graph_of(node), epoch=1) == EXIT_STALE
    assert run(graph_of(node), epoch=2) == EXIT_STALE
    assert calls == [1]
