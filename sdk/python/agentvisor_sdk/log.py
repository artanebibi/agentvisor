import json


def log(event: str, **fields) -> None:
    print(json.dumps({"event": event, **fields}), flush=True)
