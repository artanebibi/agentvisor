import json
from typing import TypedDict

import httpx
from langchain_core.language_models import BaseChatModel
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph


class PipelineState(TypedDict, total=False):
    batch: int
    records: list[dict]
    summary: str


def log(event: str, **fields) -> None:
    print(json.dumps({"event": event, **fields}), flush=True)


def build_graph(
    task_id: str,
    batches: int,
    batch_size: int,
    source_url: str,
    dest_url: str,
    http: httpx.Client,
    llm: BaseChatModel,
    checkpointer: BaseCheckpointSaver,
):
    def fetch(state: PipelineState) -> PipelineState:
        log("step", node="fetch", batch=state["batch"])
        response = http.get(source_url, params={"page": state["batch"], "size": batch_size})
        response.raise_for_status()
        return {"records": response.json()["records"]}

    def transform(state: PipelineState) -> PipelineState:
        log("step", node="transform", batch=state["batch"])
        reply = llm.invoke(f"Summarise these records: {json.dumps(state['records'])}")
        return {"summary": reply.content}

    def write(state: PipelineState) -> PipelineState:
        log("step", node="write", batch=state["batch"])
        body = {
            "write_id": f"{task_id}/batch-{state['batch']}",
            "records": [{**record, "summary": state["summary"]} for record in state["records"]],
        }
        http.post(dest_url, json=body).raise_for_status()
        return {"batch": state["batch"] + 1}

    def next_step(state: PipelineState) -> str:
        return "fetch" if state["batch"] < batches else END

    graph = StateGraph(PipelineState)
    graph.add_node("fetch", fetch)
    graph.add_node("transform", transform)
    graph.add_node("write", write)
    graph.add_edge(START, "fetch")
    graph.add_edge("fetch", "transform")
    graph.add_edge("transform", "write")
    graph.add_conditional_edges("write", next_step, ["fetch", END])
    return graph.compile(checkpointer=checkpointer)


def run_or_resume(graph, task_id: str, batches: int) -> None:
    config = {"configurable": {"thread_id": task_id}, "recursion_limit": batches * 3 + 10}
    snapshot = graph.get_state(config)
    if not snapshot.values:
        log("started", task_id=task_id)
        graph.invoke({"batch": 0}, config, durability="sync")
    elif snapshot.next:
        log("resumed", task_id=task_id, batch=snapshot.values["batch"], node=snapshot.next[0])
        graph.invoke(None, config, durability="sync")
    log("finished", task_id=task_id)
