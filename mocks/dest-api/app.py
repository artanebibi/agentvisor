import asyncio
import os

from fastapi import FastAPI, Header
from pydantic import BaseModel


class Write(BaseModel):
    write_id: str
    records: list[dict]


def create_app(honour_keys: bool = False, delay_seconds: float = 0.0) -> FastAPI:
    app = FastAPI(title="dest-api")
    counts = {"received": 0, "applied": 0, "duplicates": 0, "replayed": 0}
    applied_ids: set[str] = set()
    seen_keys: set[str] = set()

    @app.post("/write")
    async def write(body: Write, idempotency_key: str | None = Header(default=None)):
        counts["received"] += 1
        replayed = honour_keys and idempotency_key in seen_keys
        if replayed:
            counts["replayed"] += 1
        else:
            counts["applied"] += 1
            if body.write_id in applied_ids:
                counts["duplicates"] += 1
            applied_ids.add(body.write_id)
            if idempotency_key is not None:
                seen_keys.add(idempotency_key)
        await asyncio.sleep(delay_seconds)
        return {"write_id": body.write_id, "replayed": replayed}

    @app.get("/stats")
    async def stats():
        return counts

    @app.post("/reset")
    async def reset():
        for name in counts:
            counts[name] = 0
        applied_ids.clear()
        seen_keys.clear()
        return counts

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    return app


app = create_app(
    honour_keys=os.getenv("HONOUR_IDEMPOTENCY_KEY", "false").lower() == "true",
    delay_seconds=float(os.getenv("RESPONSE_DELAY_SECONDS", "0")),
)
