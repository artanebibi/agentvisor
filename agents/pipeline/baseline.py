import os
import signal
import threading
import time

from agentvisor_sdk import log
from langgraph.checkpoint.postgres import PostgresSaver

SETUP_LOCK = 4101


def create_tables(checkpointer: PostgresSaver) -> None:
    conn = checkpointer.conn
    while not conn.execute("SELECT pg_try_advisory_lock(%s) AS ok", (SETUP_LOCK,)).fetchone()["ok"]:
        time.sleep(0.1)
    try:
        checkpointer.setup()
    finally:
        conn.execute("SELECT pg_advisory_unlock(%s)", (SETUP_LOCK,))


def run_plain(build, task_id: str, initial_state: dict) -> int:
    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGTERM, lambda *_: os._exit(128 + signal.SIGTERM))
    with PostgresSaver.from_conn_string(os.environ["DATABASE_URL"]) as checkpointer:
        create_tables(checkpointer)
        run_graph(build(checkpointer), task_id, initial_state)
    return 0


def run_graph(graph, task_id: str, initial_state: dict) -> None:
    config = {"configurable": {"thread_id": task_id}, "recursion_limit": 10_000}
    snapshot = graph.get_state(config)
    if not snapshot.values:
        log("started", task_id=task_id)
        graph.invoke(initial_state, config, durability="sync")
    elif snapshot.tasks:
        log("resumed", task_id=task_id, node=snapshot.tasks[0].name)
        graph.invoke(None, config, durability="sync")
    log("finished", task_id=task_id)
