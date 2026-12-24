import pytest
from fastapi.testclient import TestClient

from app import create_app


def fetch(client, **params):
    response = client.get("/records", params=params)
    assert response.status_code == 200
    return response.json()


def ids(page):
    return [record["id"] for record in page["records"]]


@pytest.fixture
def client():
    return TestClient(create_app(total_records=25))


def test_pages_cover_every_record_once(client):
    seen = [i for page in range(3) for i in ids(fetch(client, page=page, size=10))]
    assert seen == list(range(25))


def test_last_page_can_be_partial(client):
    assert ids(fetch(client, page=2, size=10)) == [20, 21, 22, 23, 24]


def test_page_past_the_end_is_empty(client):
    page = fetch(client, page=99, size=10)
    assert page["records"] == []
    assert page["total"] == 25


def test_same_page_is_identical_in_a_new_instance(client):
    other = TestClient(create_app(total_records=25))
    assert fetch(client, page=1, size=10) == fetch(other, page=1, size=10)


@pytest.mark.parametrize("params", [{"page": -1}, {"size": 0}, {"size": 101}])
def test_invalid_paging_is_rejected(client, params):
    assert client.get("/records", params=params).status_code == 422
