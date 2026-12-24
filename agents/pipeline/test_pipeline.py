import json

import httpx
import pytest
from agentvisor_sdk import MockChatModel
from langgraph.checkpoint.memory import InMemorySaver

from pipeline import build_graph, run_or_resume

BATCHES = 12


class Killed(BaseException):
    pass


class FakeServices:
    def __init__(self):
        self.writes = []
        self.fetches = []
        self.kill_after_write = None

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            page = int(request.url.params["page"])
            self.fetches.append(page)
            return httpx.Response(200, json={"records": [{"id": page}]})
        self.writes.append(json.loads(request.content))
        if len(self.writes) == self.kill_after_write:
            raise Killed
        return httpx.Response(200, json={})

    def written_ids(self):
        return [write["write_id"] for write in self.writes]


@pytest.fixture
def services():
    return FakeServices()


@pytest.fixture
def run(services):
    checkpointer = InMemorySaver()

    def _run(task_id="t1"):
        with httpx.Client(transport=httpx.MockTransport(services)) as http:
            graph = build_graph(
                task_id=task_id,
                batches=BATCHES,
                batch_size=1,
                source_url="http://source/records",
                dest_url="http://dest/write",
                http=http,
                llm=MockChatModel(),
                checkpointer=checkpointer,
            )
            run_or_resume(graph, task_id, BATCHES)

    return _run


def test_clean_run_writes_every_batch_once(run, services):
    run()
    assert services.written_ids() == [f"t1/batch-{i}" for i in range(BATCHES)]
    assert services.writes[3]["records"][0]["id"] == 3
    assert services.writes[3]["records"][0]["summary"].startswith("mock-reply-")


def test_kill_after_a_write_repeats_only_that_write_on_resume(run, services):
    services.kill_after_write = 5
    with pytest.raises(Killed):
        run()
    run()
    ids = services.written_ids()
    assert len(ids) == BATCHES + 1
    assert [i for i in set(ids) if ids.count(i) == 2] == ["t1/batch-4"]
    assert services.fetches == list(range(BATCHES))


def test_finished_task_does_nothing_when_run_again(run, services):
    run()
    run()
    assert len(services.writes) == BATCHES


def test_tasks_do_not_share_progress(run, services):
    run("t1")
    run("t2")
    assert len(services.writes) == 2 * BATCHES
