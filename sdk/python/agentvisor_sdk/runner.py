import json
import os
import signal
import socket
import threading
from collections.abc import Callable
from typing import Any

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.errors import GraphDrained

from agentvisor_sdk.control import Control, serve
from agentvisor_sdk.errors import StaleOwner, UncertainToolCall
from agentvisor_sdk.log import log
from agentvisor_sdk.schema import create_tables
from agentvisor_sdk.session import FencedSaver, Session, open_pool, set_session

EXIT_FINISHED = 0
EXIT_PAUSED = 10
EXIT_STALE = 11
EXIT_NEEDS_ATTENTION = 12


def _report(control: Control) -> None:
    path = os.getenv("AGENTVISOR_TERMINATION_LOG", "/dev/termination-log")
    if os.path.exists(path):
        status = control.status()
        status["detail"] = str(status.get("detail", ""))[:1000]
        with open(path, "w") as file:
            json.dump(status, file)


def _exit_on_sigterm(control: Control, deadline_seconds: float) -> None:
    def shut_down():
        control.stop.set()
        control.request_pause(deadline_seconds)
        while control.status()["state"] == "pausing":
            threading.Event().wait(0.05)
        if control.status()["step_abandoned"]:
            _report(control)
            os._exit(EXIT_PAUSED)

    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=shut_down, daemon=True).start())


def run_or_resume(
    build_graph: Callable[[BaseCheckpointSaver], Any], initial_state: dict, recursion_limit: int = 10_000
) -> int:
    task_id = os.environ["AGENTVISOR_TASK_ID"]
    epoch = int(os.environ["AGENTVISOR_EPOCH"])
    control = Control(task_id, epoch)
    server = serve(control, int(os.getenv("AGENTVISOR_CONTROL_PORT", "8090")))
    if threading.current_thread() is threading.main_thread():
        _exit_on_sigterm(control, float(os.getenv("AGENTVISOR_SIGTERM_DEADLINE_SECONDS", "20")))
    try:
        with open_pool(os.environ["DATABASE_URL"], epoch) as pool:
            replicated = os.getenv("AGENTVISOR_REPLICATED") == "true"
            session = Session(task_id, epoch, socket.gethostname(), pool, control.count, replicated)
            set_session(session)
            code = _run(session, control, build_graph, initial_state, recursion_limit)
        if code == EXIT_PAUSED:
            control.stop.wait()
        return code
    finally:
        _report(control)
        set_session(None)
        server.shutdown()
        server.server_close()


def _run(session: Session, control: Control, build_graph, initial_state, recursion_limit) -> int:
    with session.pool.connection() as conn:
        create_tables(conn)
    if not session.claim():
        control.set(state="stale")
        log("claim_rejected", task_id=session.task_id, epoch=session.epoch)
        return EXIT_STALE

    session.workspace.restore()
    graph = build_graph(FencedSaver(session, on_checkpoint=control.checkpoint_saved))
    config = {"configurable": {"thread_id": session.task_id}, "recursion_limit": recursion_limit}
    snapshot = graph.get_state(config)
    if snapshot.values:
        control.set(step=snapshot.metadata["step"])
    try:
        control.started()
        if not snapshot.values:
            log("started", task_id=session.task_id, epoch=session.epoch)
            graph.invoke(initial_state, config, durability="sync", control=control.run_control)
        elif snapshot.tasks:
            log("resumed", task_id=session.task_id, epoch=session.epoch, node=snapshot.tasks[0].name)
            graph.invoke(None, config, durability="sync", control=control.run_control)
    except GraphDrained:
        control.set(state="paused", step_abandoned=False)
        log("paused", step=control.status()["step"], step_abandoned=False)
        return EXIT_PAUSED
    except StaleOwner as error:
        control.set(state="stale")
        log("stopped_stale", detail=str(error))
        return EXIT_STALE
    except UncertainToolCall as error:
        control.set(state="needs_attention", detail=str(error))
        log("needs_attention", detail=str(error))
        return EXIT_NEEDS_ATTENTION
    except Exception as error:
        control.set(state="failed", detail=repr(error))
        raise
    control.set(state="finished")
    log("finished", task_id=session.task_id)
    return EXIT_FINISHED
