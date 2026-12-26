import collections
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import NamedTuple

import psycopg
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.config import get_config
from langgraph.runtime import get_runtime
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from agentvisor_sdk.errors import StaleOwner
from agentvisor_sdk.log import log
from agentvisor_sdk.schema import STALE_OWNER

CLAIM = """
INSERT INTO task_owner AS current (task_id, epoch, owner_pod) VALUES (%s, %s, %s)
ON CONFLICT (task_id) DO UPDATE
    SET epoch = EXCLUDED.epoch, owner_pod = EXCLUDED.owner_pod, claimed_at = now()
    WHERE current.epoch < EXCLUDED.epoch
RETURNING epoch
"""


def open_pool(database_url: str, epoch: int) -> ConnectionPool:
    def set_epoch(conn: psycopg.Connection) -> None:
        conn.execute("SELECT set_config('agentvisor.epoch', %s, false)", (str(epoch),))

    return ConnectionPool(
        database_url,
        min_size=1,
        max_size=8,
        kwargs={"autocommit": True, "prepare_threshold": 0, "row_factory": dict_row},
        configure=set_epoch,
        open=True,
    )


class Position(NamedTuple):
    step: int
    scope: str
    attempt: int


class Session:
    def __init__(
        self, task_id: str, epoch: int, pod: str, pool: ConnectionPool, count: Callable[[str], None] = lambda name: None
    ):
        self.task_id = task_id
        self.epoch = epoch
        self.pod = pod
        self.pool = pool
        self.count = count
        self._counts = collections.Counter()
        self._lock = threading.Lock()

    def claim(self) -> bool:
        with self.pool.connection() as conn:
            return conn.execute(CLAIM, (self.task_id, self.epoch, self.pod)).fetchone() is not None

    @contextmanager
    def fenced(self) -> Iterator[None]:
        try:
            yield
        except psycopg.Error as error:
            if error.sqlstate != STALE_OWNER:
                raise
            self.count("stale_writes_rejected")
            log("stale_write_rejected", task_id=self.task_id, epoch=self.epoch)
            raise StaleOwner(str(error)) from error

    def read(self, query: str, params: tuple) -> dict | None:
        with self.pool.connection() as conn:
            return conn.execute(query, params).fetchone()

    def write(self, query: str, params: tuple) -> None:
        with self.fenced(), self.pool.connection() as conn:
            conn.execute(query, params)

    def position(self) -> Position:
        metadata = get_config()["metadata"]
        attempt = get_runtime().execution_info.node_attempt
        return Position(metadata["langgraph_step"], metadata["langgraph_checkpoint_ns"], attempt)

    def next_index(self, *key) -> int:
        with self._lock:
            index = self._counts[key]
            self._counts[key] += 1
            return index


class FencedSaver(PostgresSaver):
    def __init__(self, session: Session, on_checkpoint: Callable[[int], None] = lambda step: None):
        super().__init__(session.pool)
        self.session = session
        self.on_checkpoint = on_checkpoint

    def put(self, config, checkpoint, metadata, new_versions):
        with self.session.fenced():
            saved = super().put(config, checkpoint, metadata, new_versions)
        if not config["configurable"].get("checkpoint_ns"):
            self.on_checkpoint(metadata["step"])
        return saved

    def put_writes(self, config, writes, task_id, task_path=""):
        with self.session.fenced():
            super().put_writes(config, writes, task_id, task_path)

    def delete_thread(self, thread_id):
        with self.session.fenced():
            super().delete_thread(thread_id)


_current: Session | None = None


def set_session(session: Session | None) -> None:
    global _current
    _current = session


def current_session() -> Session:
    if _current is None:
        raise RuntimeError("no agentvisor session: call this from an agent started with run_or_resume()")
    return _current
