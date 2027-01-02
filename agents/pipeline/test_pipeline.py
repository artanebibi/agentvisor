import json

import httpx
import pytest
from agentvisor_sdk.testing import postgres

import main

BATCHES = 12


class Killed(BaseException):
    pass


class FakeServices:
    def __init__(self):
        self.writes = []
        self.keys = []
        self.fetches = []
        self.kill_after_write = None

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            page = int(request.url.params["page"])
            self.fetches.append(page)
            return httpx.Response(200, json={"records": [{"id": page}]})
        self.writes.append(json.loads(request.content))
        self.keys.append(request.headers.get("Idempotency-Key"))
        if len(self.writes) == self.kill_after_write:
            raise Killed
        return httpx.Response(200, json={})

    def written_ids(self):
        return [write["write_id"] for write in self.writes]


@pytest.fixture(scope="module")
def database_url():
    with postgres() as url:
        yield url


@pytest.fixture
def services():
    return FakeServices()


@pytest.fixture(params=["baseline", "agentvisor"])
def mode(request):
    return request.param


@pytest.fixture
def run(services, mode, monkeypatch, database_url, request):
    client = httpx.Client
    monkeypatch.setattr(main.httpx, "Client", lambda **_: client(transport=httpx.MockTransport(services)))

    def _run(epoch=1, task="", **extra):
        settings = {
            "AGENT_MODE": mode,
            "AGENTVISOR_TASK_ID": request.node.name + task,
            "AGENTVISOR_EPOCH": epoch,
            "AGENTVISOR_CONTROL_PORT": 0,
            "DATABASE_URL": database_url,
            "AGENTVISOR_INPUT": json.dumps(
                {
                    "source": "http://source/records",
                    "dest": "http://dest/write",
                    "batches": BATCHES,
                    "batch_size": 1,
                    **extra,
                }
            ),
        }
        for name, value in settings.items():
            monkeypatch.setenv(name, str(value))
        return main.main()

    return _run


def test_clean_run_writes_every_batch_once(run, services):
    assert run() == 0
    assert [i.rsplit("-", 1)[1] for i in services.written_ids()] == [str(i) for i in range(BATCHES)]
    assert services.writes[3]["records"][0]["id"] == 3
    assert services.writes[3]["records"][0]["summary"].startswith("mock-reply-")


def test_killed_write_is_repeated_and_only_agentvisor_sends_the_same_key(run, services, mode):
    services.kill_after_write = 5
    with pytest.raises(Killed):
        run()
    assert run(epoch=2) == 0
    ids = services.written_ids()
    assert len(ids) == BATCHES + 1
    assert ids[4] == ids[5]
    assert services.fetches == list(range(BATCHES))
    if mode == "agentvisor":
        assert services.keys[4] == services.keys[5]
        assert len(set(services.keys)) == BATCHES
    else:
        assert set(services.keys) == {None}


@pytest.mark.parametrize("mode", ["agentvisor"], indirect=True)
def test_workspace_files_survive_a_killed_pod(run, services):
    services.kill_after_write = 5
    with pytest.raises(Killed):
        run(workspace_files=True)
    assert run(epoch=2, workspace_files=True) == 0
    assert len(services.writes) == BATCHES + 1
    assert len(set(services.keys)) == BATCHES
    assert services.writes[4] == services.writes[5]
    assert all(w["records"][0]["summary"].startswith("mock-reply-") for w in services.writes)


def test_finished_task_does_nothing_when_run_again(run, services):
    run()
    assert run(epoch=2) == 0
    assert len(services.writes) == BATCHES


def test_tasks_do_not_share_progress(run, services):
    run(task="a")
    run(task="b")
    assert len(services.writes) == 2 * BATCHES


def test_llm_is_chosen_by_one_setting(monkeypatch):
    monkeypatch.setenv("GOOGLE_API_KEY", "not-a-real-key")
    assert type(main.choose_llm({})).__name__ == "MockChatModel"
    gemini = main.choose_llm({"llm": "gemini-3.5-flash-lite", "llm_requests_per_minute": 30})
    assert type(gemini).__name__ == "ChatGoogleGenerativeAI"
    assert gemini.model.endswith("gemini-3.5-flash-lite")
    assert gemini.rate_limiter.requests_per_second == 0.5
