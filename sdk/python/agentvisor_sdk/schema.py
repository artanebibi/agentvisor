import time

from langgraph.checkpoint.postgres import PostgresSaver
from psycopg import Connection

SETUP_LOCK = 4101
VERSION = 1
STALE_OWNER = "AV001"

SCHEMA = f"""
CREATE TABLE task_owner (
    task_id    TEXT PRIMARY KEY,
    epoch      BIGINT NOT NULL,
    owner_pod  TEXT NOT NULL,
    claimed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE tool_journal (
    task_id    TEXT NOT NULL,
    scope      TEXT NOT NULL,
    step       INT NOT NULL,
    tool_name  TEXT NOT NULL,
    args_hash  TEXT NOT NULL,
    occurrence INT NOT NULL,
    epoch      BIGINT NOT NULL,
    status     TEXT NOT NULL CHECK (status IN ('intended', 'completed', 'failed')),
    result     JSON,
    error      TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (task_id, scope, step, tool_name, args_hash, occurrence)
);

CREATE TABLE llm_journal (
    task_id    TEXT NOT NULL,
    scope      TEXT NOT NULL,
    step       INT NOT NULL,
    call_index INT NOT NULL,
    epoch      BIGINT NOT NULL,
    response   JSON NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (task_id, scope, step, call_index)
);

CREATE FUNCTION agentvisor_check_owner(task TEXT) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    current_epoch BIGINT;
    writer_epoch  BIGINT := nullif(current_setting('agentvisor.epoch', true), '')::bigint;
BEGIN
    SELECT epoch INTO current_epoch FROM task_owner WHERE task_id = task FOR SHARE;
    IF current_epoch IS NOT NULL AND current_epoch IS DISTINCT FROM writer_epoch THEN
        RAISE EXCEPTION 'task % is owned by epoch %, not %', task, current_epoch, writer_epoch
            USING ERRCODE = '{STALE_OWNER}';
    END IF;
END $$;

CREATE FUNCTION agentvisor_fence_thread() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        PERFORM agentvisor_check_owner(OLD.thread_id);
        RETURN OLD;
    END IF;
    PERFORM agentvisor_check_owner(NEW.thread_id);
    RETURN NEW;
END $$;

CREATE FUNCTION agentvisor_fence_task() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        PERFORM agentvisor_check_owner(OLD.task_id);
        RETURN OLD;
    END IF;
    PERFORM agentvisor_check_owner(NEW.task_id);
    RETURN NEW;
END $$;

CREATE TRIGGER agentvisor_fence BEFORE INSERT OR UPDATE OR DELETE ON checkpoints
    FOR EACH ROW EXECUTE FUNCTION agentvisor_fence_thread();
CREATE TRIGGER agentvisor_fence BEFORE INSERT OR UPDATE OR DELETE ON checkpoint_blobs
    FOR EACH ROW EXECUTE FUNCTION agentvisor_fence_thread();
CREATE TRIGGER agentvisor_fence BEFORE INSERT OR UPDATE OR DELETE ON checkpoint_writes
    FOR EACH ROW EXECUTE FUNCTION agentvisor_fence_thread();
CREATE TRIGGER agentvisor_fence BEFORE INSERT OR UPDATE OR DELETE ON tool_journal
    FOR EACH ROW EXECUTE FUNCTION agentvisor_fence_task();
CREATE TRIGGER agentvisor_fence BEFORE INSERT OR UPDATE OR DELETE ON llm_journal
    FOR EACH ROW EXECUTE FUNCTION agentvisor_fence_task();
"""


def create_tables(conn: Connection) -> None:
    while not conn.execute("SELECT pg_try_advisory_lock(%s) AS ok", (SETUP_LOCK,)).fetchone()["ok"]:
        time.sleep(0.1)
    try:
        PostgresSaver(conn).setup()
        conn.execute("CREATE TABLE IF NOT EXISTS agentvisor_schema (version INT PRIMARY KEY)")
        if conn.execute("SELECT 1 FROM agentvisor_schema WHERE version = %s", (VERSION,)).fetchone() is None:
            with conn.transaction():
                conn.execute(SCHEMA, prepare=False)
                conn.execute("INSERT INTO agentvisor_schema (version) VALUES (%s)", (VERSION,))
    finally:
        conn.execute("SELECT pg_advisory_unlock(%s)", (SETUP_LOCK,))
