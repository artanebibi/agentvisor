import pytest
from conftest import Killed, graph_of

from agentvisor_sdk import workspace
from agentvisor_sdk.session import FencedSaver


def test_files_of_finished_steps_come_back_and_others_do_not(run):
    kills = [Killed]
    seen = []

    def first(state):
        (workspace() / "sub").mkdir()
        (workspace() / "sub" / "kept.bin").write_bytes(b"\x00\xff")
        (workspace() / "removed.txt").write_text("old")
        return {"value": "one"}

    def second(state):
        (workspace() / "removed.txt").unlink()
        return {"value": "two"}

    def third(state):
        files = [p for p in workspace().rglob("*") if p.is_file()]
        seen.append({p.relative_to(workspace()).as_posix(): p.read_bytes() for p in files})
        (workspace() / "unfinished.txt").write_text("half")
        if kills:
            raise kills.pop()
        return {"value": "three"}

    build = graph_of(first, second, third)
    with pytest.raises(Killed):
        run(build)
    assert run(build, epoch=2) == 0
    assert seen == [{"sub/kept.bin": b"\x00\xff"}] * 2


@pytest.mark.parametrize("killed_at", range(1, 5))
def test_file_is_saved_before_its_step_counts_as_finished(run, monkeypatch, killed_at):
    save = FencedSaver.put
    saves = 0

    def dying_save(self, *args):
        nonlocal saves
        saves += 1
        if saves == killed_at:
            raise Killed
        return save(self, *args)

    def write(state):
        (workspace() / "file.txt").write_text("content")
        return {"value": "written"}

    def read(state):
        return {"value": (workspace() / "file.txt").read_text()}

    monkeypatch.setattr(FencedSaver, "put", dying_save)
    build = graph_of(write, read)
    with pytest.raises(Killed):
        run(build)
    assert run(build, epoch=2) == 0


def test_too_large_file_stops_the_agent(run, monkeypatch):
    monkeypatch.setattr("agentvisor_sdk.files.MAX_FILE_BYTES", 10)

    def write(state):
        (workspace() / "big.txt").write_text("x" * 11)
        return {"value": "written"}

    with pytest.raises(ValueError, match="big.txt"):
        run(graph_of(write))


def test_unchanged_files_are_not_written_again(run, query, task_id):
    def write(state):
        (workspace() / "same.txt").write_text("same")
        return {"value": "x"}

    def again(state):
        (workspace() / "same.txt").write_text("same")
        return {"value": "y"}

    assert run(graph_of(write, again), replicated=True) == 0
    assert query("SELECT count(*) FROM outbox WHERE task_id = %s AND kind = 'workspace_file'", task_id) == [(1,)]
