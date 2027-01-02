import time

from langgraph.checkpoint.postgres import PostgresSaver
from psycopg import Connection

SETUP_LOCK = 4101
STALE_OWNER = "AV001"
LEASE_EXPIRED = "AV002"

VERSION_1 = f"""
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

VERSION_2 = """
CREATE TABLE workspace_file (
    task_id    TEXT NOT NULL,
    path       TEXT NOT NULL,
    epoch      BIGINT NOT NULL,
    content    BYTEA NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (task_id, path)
);

CREATE TRIGGER agentvisor_fence BEFORE INSERT OR UPDATE OR DELETE ON workspace_file
    FOR EACH ROW EXECUTE FUNCTION agentvisor_fence_task();

CREATE TABLE replicated_task (
    task_id  TEXT PRIMARY KEY,
    last_seq BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE outbox (
    task_id    TEXT NOT NULL,
    seq        BIGINT NOT NULL,
    epoch      BIGINT,
    kind       TEXT NOT NULL,
    deleted    BOOLEAN NOT NULL,
    payload    JSON NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (task_id, seq)
);

CREATE FUNCTION agentvisor_next_seq(task TEXT) RETURNS BIGINT LANGUAGE sql AS $$
    UPDATE replicated_task SET last_seq = last_seq + 1 WHERE task_id = task RETURNING last_seq;
$$;

CREATE FUNCTION agentvisor_outbox() RETURNS trigger LANGUAGE plpgsql SET bytea_output = 'hex' AS $$
DECLARE
    changed RECORD;
    task    TEXT;
    next    BIGINT;
BEGIN
    IF TG_OP = 'DELETE' THEN changed := OLD; ELSE changed := NEW; END IF;
    IF TG_ARGV[1] = 'thread_id' THEN task := changed.thread_id; ELSE task := changed.task_id; END IF;
    next := agentvisor_next_seq(task);
    IF next IS NOT NULL THEN
        INSERT INTO outbox (task_id, seq, epoch, kind, deleted, payload) VALUES (
            task, next, nullif(current_setting('agentvisor.epoch', true), '')::bigint,
            TG_ARGV[0], TG_OP = 'DELETE', row_to_json(changed)
        );
    END IF;
    RETURN NULL;
END $$;

CREATE TRIGGER agentvisor_outbox AFTER INSERT OR UPDATE OR DELETE ON checkpoints
    FOR EACH ROW EXECUTE FUNCTION agentvisor_outbox('checkpoint', 'thread_id');
CREATE TRIGGER agentvisor_outbox AFTER INSERT OR UPDATE OR DELETE ON checkpoint_blobs
    FOR EACH ROW EXECUTE FUNCTION agentvisor_outbox('blob', 'thread_id');
CREATE TRIGGER agentvisor_outbox AFTER INSERT OR UPDATE OR DELETE ON checkpoint_writes
    FOR EACH ROW EXECUTE FUNCTION agentvisor_outbox('checkpoint_write', 'thread_id');
CREATE TRIGGER agentvisor_outbox AFTER INSERT OR UPDATE OR DELETE ON tool_journal
    FOR EACH ROW EXECUTE FUNCTION agentvisor_outbox('tool_journal', 'task_id');
CREATE TRIGGER agentvisor_outbox AFTER INSERT OR UPDATE OR DELETE ON llm_journal
    FOR EACH ROW EXECUTE FUNCTION agentvisor_outbox('llm_journal', 'task_id');
CREATE TRIGGER agentvisor_outbox AFTER INSERT OR UPDATE OR DELETE ON workspace_file
    FOR EACH ROW EXECUTE FUNCTION agentvisor_outbox('workspace_file', 'task_id');
"""

VERSION_3 = """
CREATE TABLE task_definition (
    task_id    TEXT PRIMARY KEY,
    definition JSON NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TRIGGER agentvisor_fence BEFORE INSERT OR UPDATE OR DELETE ON task_definition
    FOR EACH ROW EXECUTE FUNCTION agentvisor_fence_task();
CREATE TRIGGER agentvisor_outbox AFTER INSERT OR UPDATE OR DELETE ON task_definition
    FOR EACH ROW EXECUTE FUNCTION agentvisor_outbox('task_definition', 'task_id');

CREATE TABLE outbox_ack (
    task_id   TEXT PRIMARY KEY,
    acked_seq BIGINT NOT NULL
);

CREATE TABLE replica (
    task_id     TEXT PRIMARY KEY,
    source      TEXT NOT NULL,
    applied_seq BIGINT NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

VERSION_4 = f"""
CREATE TABLE cluster_lease (
    only_row    BOOLEAN PRIMARY KEY DEFAULT true CHECK (only_row),
    cluster     TEXT NOT NULL,
    valid_until TIMESTAMPTZ NOT NULL
);

CREATE OR REPLACE FUNCTION agentvisor_check_owner(task TEXT) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    current_epoch BIGINT;
    writer_epoch  BIGINT := nullif(current_setting('agentvisor.epoch', true), '')::bigint;
BEGIN
    SELECT epoch INTO current_epoch FROM task_owner WHERE task_id = task FOR SHARE;
    IF current_epoch IS NOT NULL AND current_epoch IS DISTINCT FROM writer_epoch THEN
        RAISE EXCEPTION 'task % is owned by epoch %, not %', task, current_epoch, writer_epoch
            USING ERRCODE = '{STALE_OWNER}';
    END IF;
    IF EXISTS (SELECT FROM replicated_task WHERE task_id = task)
        AND NOT EXISTS (SELECT FROM cluster_lease WHERE valid_until > clock_timestamp()) THEN
        RAISE EXCEPTION 'this cluster has no valid lease, so task % cannot write', task
            USING ERRCODE = '{LEASE_EXPIRED}';
    END IF;
END $$;
"""

MIGRATIONS = [VERSION_1, VERSION_2, VERSION_3, VERSION_4]


def create_tables(conn: Connection) -> None:
    while not conn.execute("SELECT pg_try_advisory_lock(%s) AS ok", (SETUP_LOCK,)).fetchone()["ok"]:
        time.sleep(0.1)
    try:
        PostgresSaver(conn).setup()
        conn.execute("CREATE TABLE IF NOT EXISTS agentvisor_schema (version INT PRIMARY KEY)")
        done = conn.execute("SELECT coalesce(max(version), 0) AS version FROM agentvisor_schema").fetchone()["version"]
        for version, statements in enumerate(MIGRATIONS[done:], done + 1):
            with conn.transaction():
                conn.execute(statements, prepare=False)
                conn.execute("INSERT INTO agentvisor_schema (version) VALUES (%s)", (version,))
    finally:
        conn.execute("SELECT pg_advisory_unlock(%s)", (SETUP_LOCK,))
