import os

from fastapi import FastAPI, Query

ITEMS = ["keyboard", "monitor", "desk", "lamp", "chair", "headset", "webcam"]
CITIES = ["Skopje", "Berlin", "Lisbon", "Oslo", "Vienna"]


def make_record(record_id: int) -> dict:
    return {
        "id": record_id,
        "item": ITEMS[record_id % len(ITEMS)],
        "city": CITIES[record_id % len(CITIES)],
        "quantity": record_id % 9 + 1,
    }


def create_app(total_records: int = 400) -> FastAPI:
    app = FastAPI(title="source-api")

    @app.get("/records")
    async def records(page: int = Query(0, ge=0), size: int = Query(10, ge=1, le=100)):
        start = min(page * size, total_records)
        end = min(start + size, total_records)
        return {
            "page": page,
            "total": total_records,
            "records": [make_record(i) for i in range(start, end)],
        }

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    return app


app = create_app(total_records=int(os.getenv("TOTAL_RECORDS", "400")))
