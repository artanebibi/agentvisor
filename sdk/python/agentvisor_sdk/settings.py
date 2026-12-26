import json
import os


def task_input() -> dict:
    text = os.getenv("AGENTVISOR_INPUT") or "{}"
    try:
        value = json.loads(text)
    except json.JSONDecodeError as error:
        raise ValueError(f"AGENTVISOR_INPUT is not valid JSON: {error}") from error
    if not isinstance(value, dict):
        raise ValueError("AGENTVISOR_INPUT must be a JSON object")
    return value
