import pytest

from agentvisor_sdk import task_input


def test_input_is_read_as_json(monkeypatch):
    monkeypatch.setenv("AGENTVISOR_INPUT", '{"batches": 40, "nested": {"list": [1, null]}}')
    assert task_input() == {"batches": 40, "nested": {"list": [1, None]}}


@pytest.mark.parametrize("value", [None, "", "{}"])
def test_missing_input_is_empty(monkeypatch, value):
    monkeypatch.delenv("AGENTVISOR_INPUT", raising=False)
    if value is not None:
        monkeypatch.setenv("AGENTVISOR_INPUT", value)
    assert task_input() == {}


@pytest.mark.parametrize("value", ["{batches: 40}", "[1]", "null", '"text"'])
def test_anything_but_an_object_is_refused(monkeypatch, value):
    monkeypatch.setenv("AGENTVISOR_INPUT", value)
    with pytest.raises(ValueError, match="AGENTVISOR_INPUT"):
        task_input()
