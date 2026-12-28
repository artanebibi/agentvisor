import asyncio
import os
import time

from fastapi import FastAPI, Header
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel


class Write(BaseModel):
    write_id: str
    records: list[dict]


def create_app(honour_keys: bool = False, delay_seconds: float = 0.0) -> FastAPI:
    app = FastAPI(title="dest-api")
    counts = {"received": 0, "applied": 0, "duplicates": 0, "replayed": 0}
    totals = {"writes": 0, "duplicate_writes": 0, "replayed_writes": 0}
    applied_ids: set[str] = set()
    seen_keys: set[str] = set()
    held_write, held_seconds = 0, 0.0
    hold_next, holding = 0.0, False
    history: list[dict] = []

    @app.post("/write")
    async def write(body: Write, idempotency_key: str | None = Header(default=None)):
        nonlocal hold_next, holding
        counts["received"] += 1
        delay = held_seconds if counts["received"] == held_write else delay_seconds
        if hold_next:
            delay, hold_next, holding = hold_next, 0.0, True
        replayed = honour_keys and idempotency_key in seen_keys
        if replayed:
            counts["replayed"] += 1
            totals["replayed_writes"] += 1
        else:
            counts["applied"] += 1
            totals["writes"] += 1
            if body.write_id in applied_ids:
                counts["duplicates"] += 1
                totals["duplicate_writes"] += 1
            applied_ids.add(body.write_id)
            if idempotency_key is not None:
                seen_keys.add(idempotency_key)
        history.append({"at": time.time(), "write_id": body.write_id, "replayed": replayed})
        await asyncio.sleep(delay)
        return {"write_id": body.write_id, "replayed": replayed}

    @app.get("/stats")
    async def stats():
        return counts

    @app.post("/reset")
    async def reset(hold_write: int = 0, hold_seconds: float = 0.0):
        nonlocal held_write, held_seconds, hold_next, holding
        hold_next, holding = 0.0, False
        history.clear()
        held_write, held_seconds = hold_write, hold_seconds
        for name in counts:
            counts[name] = 0
        applied_ids.clear()
        seen_keys.clear()
        return counts

    @app.post("/hold")
    async def hold(seconds: float):
        nonlocal hold_next, holding
        hold_next, holding = seconds, False
        return {"hold_next": seconds}

    @app.get("/history")
    async def get_history():
        return {"holding": holding, "writes": history}

    @app.get("/metrics", response_class=PlainTextResponse)
    async def metrics():
        return "".join(f"# TYPE dest_{name}_total counter\ndest_{name}_total {value}\n" for name, value in totals.items())

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    return app


app = create_app(
    honour_keys=os.getenv("HONOUR_IDEMPOTENCY_KEY", "false").lower() == "true",
    delay_seconds=float(os.getenv("RESPONSE_DELAY_SECONDS", "0")),
)
