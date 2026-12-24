import os
import time

import httpx
from agentvisor_sdk import MockChatModel
from langgraph.checkpoint.postgres import PostgresSaver

from pipeline import build_graph, run_or_resume

SETUP_LOCK = 4101


def create_tables(checkpointer: PostgresSaver) -> None:
    conn = checkpointer.conn
    while not conn.execute("SELECT pg_try_advisory_lock(%s) AS ok", (SETUP_LOCK,)).fetchone()["ok"]:
        time.sleep(0.1)
    try:
        checkpointer.setup()
    finally:
        conn.execute("SELECT pg_advisory_unlock(%s)", (SETUP_LOCK,))


def main() -> None:
    task_id = os.environ["TASK_ID"]
    batches = int(os.getenv("BATCHES", "40"))
    llm = MockChatModel(latency_seconds=float(os.getenv("LLM_LATENCY_SECONDS", "0")))
    with (
        PostgresSaver.from_conn_string(os.environ["DATABASE_URL"]) as checkpointer,
        httpx.Client(timeout=30) as http,
    ):
        create_tables(checkpointer)
        graph = build_graph(
            task_id=task_id,
            batches=batches,
            batch_size=int(os.getenv("BATCH_SIZE", "10")),
            source_url=os.environ["SOURCE_URL"],
            dest_url=os.environ["DEST_URL"],
            http=http,
            llm=llm,
            checkpointer=checkpointer,
        )
        run_or_resume(graph, task_id, batches)


if __name__ == "__main__":
    main()
