import random
import threading
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest
from conftest import Killed, graph_of
from langchain_core.messages import AIMessage
from langchain_core.runnables import RunnableLambda
from psycopg import sql
from psycopg.rows import dict_row

from agentvisor_sdk import JournaledChatModel, agentvisor_tool, workspace
from agentvisor_sdk.errors import StaleOwner
from agentvisor_sdk.journal import INTEND_TOOL
from agentvisor_sdk.schema import VERSION_1, create_tables
from agentvisor_sdk.session import Session, open_pool

TABLES = {
    "checkpoint": ("checkpoints", "thread_id"),
    "blob": ("checkpoint_blobs", "thread_id"),
    "checkpoint_write": ("checkpoint_writes", "thread_id"),
    "tool_journal": ("tool_journal", "task_id"),
    "llm_journal": ("llm_journal", "task_id"),
    "workspace_file": ("workspace_file", "task_id"),
}


@pytest.fixture
def new_database(database_url, request):
    name = f"other_{abs(hash(request.node.name))}"
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    url = database_url.rsplit("/", 1)[0] + f"/{name}"
    with psycopg.connect(url, autocommit=True, row_factory=dict_row) as conn:
        yield conn


@pytest.fixture
def session(database_url, task_id, lease):
    with psycopg.connect(database_url, autocommit=True, row_factory=dict_row) as conn:
        create_tables(conn)
    pools = []

    def _session(epoch=1, replicated=True):
        pools.append(open_pool(database_url, epoch))
        return Session(task_id, epoch, "pod", pools[-1], replicated=replicated)

    yield _session
    for pool in pools:
        pool.close()


def tool_row(session, name):
    return (session.task_id, "", 1, name, "hash", 0, session.epoch)


def busy_agent(killed=()):
    kills = list(killed)

    @agentvisor_tool()
    def send(text):
        return {"text": text, "float": 1e5, "order": {"z": 1, "a": 2}}

    @agentvisor_tool()
    def notify(text):
        return None

    llm = JournaledChatModel(inner=RunnableLambda(lambda _, **options: AIMessage("réponse \u2603")))

    def think(state):
        (workspace() / "notes").mkdir(exist_ok=True)
        (workspace() / "notes" / "raw.bin").write_bytes(bytes(range(256)))
        (workspace() / "draft.txt").write_text("draft")
        return {"value": llm.invoke("hello").text}

    def act(state):
        send(state["value"])
        assert notify(state["value"]) is None
        (workspace() / "draft.txt").unlink()
        if kills:
            raise kills.pop()
        return {"trail": ["act"]}

    return graph_of(think, act)


def test_outbox_alone_rebuilds_the_same_state(run, query, task_id, new_database):
    build = busy_agent(killed=[Killed])
    with pytest.raises(Killed):
        run(build, replicated=True)
    assert run(build, epoch=2, replicated=True) == 0

    changes = query("SELECT seq, kind, deleted, payload::text FROM outbox WHERE task_id = %s ORDER BY seq", task_id)
    assert [change[0] for change in changes] == list(range(1, len(changes) + 1))
    assert {change[1] for change in changes} == set(TABLES)

    create_tables(new_database)
    for _, kind, deleted, payload in changes:
        table = sql.Identifier(TABLES[kind][0])
        keys = [
            row["attname"]
            for row in new_database.execute(
                "SELECT attname FROM pg_index JOIN pg_attribute ON attrelid = indrelid AND attnum = ANY(indkey) "
                "WHERE indisprimary AND indrelid = %s::regclass", (TABLES[kind][0],),
            )
        ]
        same = sql.SQL(" AND ").join(sql.SQL("t.{0} = new.{0}").format(sql.Identifier(key)) for key in keys)
        new_database.execute(
            sql.SQL("DELETE FROM {0} t USING json_populate_record(NULL::{0}, %s) new WHERE {1}").format(table, same),
            (payload,),
        )
        if not deleted:
            new_database.execute(
                sql.SQL("INSERT INTO {0} SELECT * FROM json_populate_record(NULL::{0}, %s)").format(table), (payload,)
            )
    for table, column in TABLES.values():
        rows = f"SELECT t::text AS row FROM {table} t WHERE {column} = %s ORDER BY 1"
        original = [row[0] for row in query(rows, task_id)]
        assert original
        assert [row["row"] for row in new_database.execute(rows, (task_id,))] == original


def test_every_write_makes_one_outbox_row(session, query, task_id):
    agent = session()
    agent.claim()
    for name in ("a", "b", "a"):
        agent.write(INTEND_TOOL, tool_row(agent, name))
    found = query("SELECT seq, epoch, payload->>'tool_name' FROM outbox WHERE task_id = %s ORDER BY seq", task_id)
    assert found == [(1, 1, "a"), (2, 1, "b"), (3, 1, "a")]


def test_failed_transaction_leaves_no_row_and_no_gap(session, query, task_id):
    agent = session()
    agent.claim()
    with pytest.raises(ZeroDivisionError), agent.pool.connection() as conn, conn.transaction():
        conn.execute(INTEND_TOOL, tool_row(agent, "lost"))
        raise ZeroDivisionError
    agent.write(INTEND_TOOL, tool_row(agent, "kept"))
    assert query("SELECT seq, payload->>'tool_name' FROM outbox WHERE task_id = %s", task_id) == [(1, "kept")]


def test_rejected_write_leaves_no_row(session, query, task_id):
    old, new = session(epoch=1), session(epoch=2)
    old.claim()
    new.claim()
    with pytest.raises(StaleOwner):
        old.write(INTEND_TOOL, tool_row(old, "late"))
    assert query("SELECT count(*) FROM outbox WHERE task_id = %s", task_id) == [(0,)]


def test_task_without_replication_has_no_outbox(run, query, task_id):
    assert run(busy_agent()) == 0
    assert query("SELECT count(*) FROM outbox WHERE task_id = %s", task_id) == [(0,)]


def test_reader_never_sees_a_gap(session, database_url, query, task_id):
    agent = session()
    agent.claim()
    stop = threading.Event()
    looks = []

    def read():
        with psycopg.connect(database_url, autocommit=True) as conn:
            while not stop.is_set():
                looks.append(conn.execute(
                    "SELECT count(*), coalesce(max(seq), 0) FROM outbox WHERE task_id = %s", (task_id,)
                ).fetchone())

    def write(worker):
        for i in range(25):
            with agent.pool.connection() as conn, conn.transaction():
                conn.execute(INTEND_TOOL, tool_row(agent, f"{worker}-{i}"))
                conn.execute("SELECT pg_sleep(%s)", (random.uniform(0, 0.004),))

    reader = threading.Thread(target=read)
    reader.start()
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(write, range(8)))
    stop.set()
    reader.join()
    assert query("SELECT count(*), max(seq) FROM outbox WHERE task_id = %s", task_id) == [(200, 200)]
    assert len({look[1] for look in looks}) > 10
    assert all(count == last for count, last in looks)


def test_database_from_phase_1_is_upgraded(new_database):
    from langgraph.checkpoint.postgres import PostgresSaver

    PostgresSaver(new_database).setup()
    new_database.execute("CREATE TABLE agentvisor_schema (version INT PRIMARY KEY)")
    new_database.execute(VERSION_1, prepare=False)
    new_database.execute("INSERT INTO agentvisor_schema (version) VALUES (1)")
    new_database.execute("INSERT INTO task_owner (task_id, epoch, owner_pod) VALUES ('old', 3, 'pod')")
    for _ in range(2):
        create_tables(new_database)
    assert [r["version"] for r in new_database.execute("SELECT version FROM agentvisor_schema ORDER BY 1")] == [1, 2, 3, 4]
    assert new_database.execute("SELECT epoch FROM task_owner").fetchone()["epoch"] == 3
    assert new_database.execute("SELECT count(*) AS n FROM workspace_file").fetchone()["n"] == 0
