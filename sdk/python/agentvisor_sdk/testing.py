import os
import subprocess
import time
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg

IMAGE = "postgres:17-alpine"


@contextmanager
def postgres() -> Iterator[str]:
    if url := os.getenv("TEST_DATABASE_URL"):
        yield url
        return
    container = _docker("run", "-d", "--rm", "-e", "POSTGRES_PASSWORD=test", "-p", "127.0.0.1::5432", IMAGE, "-c", "fsync=off")
    try:
        port = _docker("port", container, "5432").splitlines()[0].rsplit(":", 1)[1]
        url = f"postgresql://postgres:test@127.0.0.1:{port}/postgres"
        deadline = time.monotonic() + 60
        while True:
            try:
                psycopg.connect(url, connect_timeout=2).close()
                break
            except psycopg.OperationalError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.2)
        yield url
    finally:
        _docker("stop", "-t", "1", container)


def _docker(*args: str) -> str:
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True).stdout.strip()
