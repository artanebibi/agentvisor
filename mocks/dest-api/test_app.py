import time

import pytest
from fastapi.testclient import TestClient

from app import create_app


def send(client, write_id, key=None):
    headers = {"Idempotency-Key": key} if key else {}
    response = client.post(
        "/write", json={"write_id": write_id, "records": [{"id": 1}]}, headers=headers
    )
    assert response.status_code == 200
    return response.json()


def stats(client):
    return client.get("/stats").json()


@pytest.fixture
def client():
    return TestClient(create_app())


@pytest.fixture
def keyed_client():
    return TestClient(create_app(honour_keys=True))


def test_different_writes_are_not_duplicates(client):
    send(client, "batch-1")
    send(client, "batch-2")
    assert stats(client) == {"received": 2, "applied": 2, "duplicates": 0, "replayed": 0}


def test_repeated_write_is_a_duplicate(client):
    send(client, "batch-1")
    send(client, "batch-1")
    assert stats(client) == {"received": 2, "applied": 2, "duplicates": 1, "replayed": 0}


def test_key_is_ignored_by_default(client):
    send(client, "batch-1", key="k1")
    send(client, "batch-1", key="k1")
    assert stats(client)["duplicates"] == 1


def test_honoured_key_applies_the_write_once(keyed_client):
    assert send(keyed_client, "batch-1", key="k1")["replayed"] is False
    assert send(keyed_client, "batch-1", key="k1")["replayed"] is True
    assert stats(keyed_client) == {"received": 2, "applied": 1, "duplicates": 0, "replayed": 1}


def test_new_key_for_the_same_write_is_a_duplicate(keyed_client):
    send(keyed_client, "batch-1", key="k1")
    send(keyed_client, "batch-1", key="k2")
    assert stats(keyed_client)["duplicates"] == 1


def test_missing_key_is_never_replayed(keyed_client):
    send(keyed_client, "batch-1")
    send(keyed_client, "batch-1")
    assert stats(keyed_client) == {"received": 2, "applied": 2, "duplicates": 1, "replayed": 0}


def test_reset_forgets_everything(keyed_client):
    send(keyed_client, "batch-1", key="k1")
    keyed_client.post("/reset")
    assert stats(keyed_client) == {"received": 0, "applied": 0, "duplicates": 0, "replayed": 0}
    send(keyed_client, "batch-1", key="k1")
    assert stats(keyed_client) == {"received": 1, "applied": 1, "duplicates": 0, "replayed": 0}


def test_invalid_write_is_rejected_and_not_counted(client):
    assert client.post("/write", json={"records": []}).status_code == 422
    assert stats(client)["received"] == 0


def test_only_the_held_write_is_slow(client):
    client.post("/reset", params={"hold_write": 2, "hold_seconds": 0.3})
    durations = []
    for write_id in ("batch-1", "batch-2", "batch-3"):
        start = time.monotonic()
        send(client, write_id)
        durations.append(time.monotonic() - start)
    assert durations[1] >= 0.29
    assert max(durations[0], durations[2]) < 0.2


def test_plain_reset_clears_the_hold(client):
    client.post("/reset", params={"hold_write": 1, "hold_seconds": 5})
    client.post("/reset")
    start = time.monotonic()
    send(client, "batch-1")
    assert time.monotonic() - start < 1


def test_metrics_survive_a_reset(keyed_client):
    send(keyed_client, "a", key="1")
    send(keyed_client, "a", key="1")
    send(keyed_client, "a", key="2")
    keyed_client.post("/reset")
    lines = keyed_client.get("/metrics").text.splitlines()
    assert "dest_writes_total 2" in lines
    assert "dest_duplicate_writes_total 1" in lines
    assert "dest_replayed_writes_total 1" in lines


def test_next_write_can_be_held(client):
    send(client, "a")
    client.post("/hold", params={"seconds": 0.2})
    assert client.get("/history").json()["holding"] is False
    start = time.monotonic()
    send(client, "b")
    assert time.monotonic() - start >= 0.2
    start = time.monotonic()
    send(client, "c")
    assert time.monotonic() - start < 0.2
    history = client.get("/history").json()
    assert history["holding"] is True
    assert [write["write_id"] for write in history["writes"]] == ["a", "b", "c"]
    client.post("/reset")
    assert client.get("/history").json() == {"holding": False, "writes": []}
