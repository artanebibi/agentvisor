import hashlib
import os
import shutil
import tempfile
import threading
from pathlib import Path

MAX_FILE_BYTES = 16 * 1024 * 1024

LOAD = "SELECT path, content FROM workspace_file WHERE task_id = %s"
SAVE = """
INSERT INTO workspace_file (task_id, path, epoch, content) VALUES (%s, %s, %s, %s)
ON CONFLICT (task_id, path) DO UPDATE
    SET epoch = EXCLUDED.epoch, content = EXCLUDED.content, updated_at = now()
"""
REMOVE = "DELETE FROM workspace_file WHERE task_id = %s AND path = %s"


class Workspace:
    def __init__(self, session):
        root = Path(os.getenv("AGENTVISOR_WORKSPACE") or Path(tempfile.gettempdir()) / "agentvisor")
        name = hashlib.sha256(session.task_id.encode()).hexdigest()[:16]
        self.path = root / f"{name}-e{session.epoch}"
        self._session = session
        self._saved: dict[str, bytes] = {}
        self._lock = threading.Lock()

    def restore(self) -> None:
        if self.path.exists():
            shutil.rmtree(self.path)
        self.path.mkdir(parents=True)
        with self._session.pool.connection() as conn:
            files = conn.execute(LOAD, (self._session.task_id,)).fetchall()
        for file in files:
            target = self.path / file["path"]
            if not target.resolve().is_relative_to(self.path.resolve()):
                raise ValueError(f"workspace file {file['path']!r} is outside the workspace")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(file["content"])
            self._saved[file["path"]] = _digest(file["content"])

    def save(self) -> None:
        with self._lock:
            found, changed = {}, []
            for path in self._files():
                name = path.relative_to(self.path).as_posix()
                try:
                    if path.stat().st_size > MAX_FILE_BYTES:
                        raise ValueError(f"workspace file {name!r} is larger than {MAX_FILE_BYTES} bytes")
                    content = path.read_bytes()
                except FileNotFoundError:
                    continue
                found[name] = _digest(content)
                if self._saved.get(name) != found[name]:
                    changed.append((self._session.task_id, name, self._session.epoch, content))
            removed = [(self._session.task_id, name) for name in self._saved if name not in found]
            if not changed and not removed:
                return

            def write():
                with self._session.pool.connection() as conn, conn.transaction():
                    for params in changed:
                        conn.execute(SAVE, params)
                    for params in removed:
                        conn.execute(REMOVE, params)

            self._session.fenced(write)
            self._saved = found

    def _files(self) -> list[Path]:
        return [
            Path(folder, name)
            for folder, _, names in os.walk(self.path)
            for name in names
            if not Path(folder, name).is_symlink()
        ]


def _digest(content: bytes) -> bytes:
    return hashlib.sha256(content).digest()


def workspace() -> Path:
    from agentvisor_sdk.session import current_session

    return current_session().workspace.path
