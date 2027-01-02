import json
from collections.abc import Callable
from pathlib import Path
from typing import TypedDict

import httpx
from agentvisor_sdk import log
from langchain_core.language_models import BaseChatModel
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph


class PipelineState(TypedDict, total=False):
    batch: int
    records: list[dict]
    summary: str


class Services:
    def __init__(self, http: httpx.Client, source_url: str, dest_url: str):
        self.http = http
        self.source_url = source_url
        self.dest_url = dest_url

    def fetch_records(self, page: int, size: int) -> list[dict]:
        response = self.http.get(self.source_url, params={"page": page, "size": size})
        response.raise_for_status()
        return response.json()["records"]

    def write_records(self, write_id: str, records: list[dict], idempotency_key: str | None = None) -> None:
        headers = {"Idempotency-Key": idempotency_key} if idempotency_key else {}
        body = {"write_id": write_id, "records": records}
        self.http.post(self.dest_url, json=body, headers=headers).raise_for_status()


def build_graph(
    task_id: str,
    batches: int,
    batch_size: int,
    fetch_records: Callable,
    write_records: Callable,
    llm: BaseChatModel,
    checkpointer: BaseCheckpointSaver,
    workspace: Callable[[], Path] | None = None,
):
    def batch_file(state: PipelineState) -> Path:
        return workspace() / f"batch-{state['batch']}.txt"

    def fetch(state: PipelineState) -> PipelineState:
        log("step", node="fetch", batch=state["batch"])
        return {"records": fetch_records(page=state["batch"], size=batch_size)}

    def transform(state: PipelineState) -> PipelineState:
        log("step", node="transform", batch=state["batch"])
        reply = llm.invoke(f"Summarise these records in one sentence: {json.dumps(state['records'])}")
        if workspace:
            batch_file(state).write_text(str(reply.text), encoding="utf-8")
            return {}
        return {"summary": str(reply.text)}

    def write(state: PipelineState) -> PipelineState:
        log("step", node="write", batch=state["batch"])
        summary = batch_file(state).read_text(encoding="utf-8") if workspace else state["summary"]
        records = [{**record, "summary": summary} for record in state["records"]]
        write_records(write_id=f"{task_id}/batch-{state['batch']}", records=records)
        if workspace:
            batch_file(state).unlink()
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
