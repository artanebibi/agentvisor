import os
import sys
from functools import partial

import httpx
from agentvisor_sdk import JournaledChatModel, MockChatModel, agentvisor_tool, run_or_resume, task_input, workspace

from baseline import run_plain
from pipeline import Services, build_graph


def choose_llm(settings: dict):
    model = settings.get("llm", "mock")
    if model == "mock":
        return MockChatModel(latency_seconds=settings.get("llm_latency_seconds", 0))
    from langchain_core.rate_limiters import InMemoryRateLimiter
    from langchain_google_genai import ChatGoogleGenerativeAI

    per_minute = settings.get("llm_requests_per_minute")
    limiter = InMemoryRateLimiter(requests_per_second=per_minute / 60) if per_minute else None
    return ChatGoogleGenerativeAI(model=model, rate_limiter=limiter)


def main() -> int:
    task_id = os.environ["AGENTVISOR_TASK_ID"]
    settings = task_input()
    llm = choose_llm(settings)
    with httpx.Client(timeout=30) as http:
        services = Services(http, settings["source"], settings["dest"])
        build = partial(build_graph, task_id, settings.get("batches", 40), settings.get("batch_size", 10))
        if os.getenv("AGENT_MODE", "agentvisor") == "baseline":
            plain = partial(build, services.fetch_records, services.write_records, llm)
            return run_plain(plain, task_id, {"batch": 0})
        protected = partial(
            build,
            agentvisor_tool(idempotent=True)(services.fetch_records),
            agentvisor_tool(uses_idempotency_key=True)(services.write_records),
            JournaledChatModel(inner=llm),
            workspace=workspace if settings.get("workspace_files") else None,
        )
        return run_or_resume(protected, {"batch": 0})


if __name__ == "__main__":
    sys.exit(main())
