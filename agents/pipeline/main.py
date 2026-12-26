import os
import sys
from functools import partial

import httpx
from agentvisor_sdk import JournaledChatModel, MockChatModel, agentvisor_tool, run_or_resume

from baseline import run_plain
from pipeline import Services, build_graph


def main() -> int:
    task_id = os.environ["AGENTVISOR_TASK_ID"]
    llm = MockChatModel(latency_seconds=float(os.getenv("LLM_LATENCY_SECONDS", "0")))
    with httpx.Client(timeout=30) as http:
        services = Services(http, os.environ["SOURCE_URL"], os.environ["DEST_URL"])
        build = partial(
            build_graph,
            task_id,
            int(os.getenv("BATCHES", "40")),
            int(os.getenv("BATCH_SIZE", "10")),
        )
        if os.getenv("AGENT_MODE", "agentvisor") == "baseline":
            plain = partial(build, services.fetch_records, services.write_records, llm)
            return run_plain(plain, task_id, {"batch": 0})
        protected = partial(
            build,
            agentvisor_tool(idempotent=True)(services.fetch_records),
            agentvisor_tool(uses_idempotency_key=True)(services.write_records),
            JournaledChatModel(inner=llm),
        )
        return run_or_resume(protected, {"batch": 0})


if __name__ == "__main__":
    sys.exit(main())
