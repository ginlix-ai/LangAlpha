"""Reading background tasks' reports into the search index."""

import pytest

from src.server.database.search import tasks as db
from src.server.services import background_registry_store
from src.server.services.history import reader
from src.server.services.search import tasks


@pytest.fixture
def reports(monkeypatch):
    """The thread's stale tasks, what each one's history says, and what was
    read and written."""

    class Reports:
        stale: list[db.TaskSource] = []
        says: dict[str, str | None | Exception] = {}
        read: list[tuple] = []
        written: list[db.IndexedTask] = []

        async def aget_task_history(self, thread_id, task_id, at=None):
            self.read.append((thread_id, task_id, at))
            if isinstance(said := self.says[task_id], Exception):
                raise said
            return said

    found = Reports()
    found.read, found.written = [], []

    async def to_index(_thread_id):
        return found.stale, "read at"

    async def write(_thread_id, rows, *, read_at):
        assert read_at == "read at"
        found.written = rows
        return len(rows)

    monkeypatch.setattr(db, "tasks_to_index", to_index)
    monkeypatch.setattr(db, "write_tasks", write)
    monkeypatch.setattr(reader.CheckpointHistoryReader, "get_instance", lambda: found)
    monkeypatch.setattr(
        background_registry_store, "task_result_text",
        lambda said, _run, archived_only: None if archived_only else said,
    )
    return found


def _task(task_id: str, *, drew_nothing: bool = False, ended: bool = True) -> db.TaskSource:
    return db.TaskSource(
        task_id, f"run-{task_id}", f"end-{task_id}" if ended else None, drew_nothing
    )


@pytest.mark.asyncio
async def test_a_report_is_read_where_its_run_ended(reports):
    reports.stale, reports.says = [_task("a"), _task("b")], {"a": "found\x00 it", "b": None}
    assert await tasks.index_tasks("t") == 2
    assert reports.read == [("t", "a", "end-a"), ("t", "b", "end-b")]
    # One that said nothing is written too, or it would be read forever.
    assert reports.written == [db.IndexedTask("run-a", "found it"), db.IndexedTask("run-b", "")]


@pytest.mark.asyncio
async def test_a_turn_the_chat_draws_nothing_of_shows_no_report(reports):
    reports.stale = [_task("quiet", drew_nothing=True)]
    await tasks.index_tasks("t")
    assert reports.read == [] and reports.written == [db.IndexedTask("run-quiet", "")]


@pytest.mark.asyncio
async def test_a_later_runs_words_are_not_taken_for_a_report_whose_end_was_not_recorded(reports):
    reports.stale, reports.says = [_task("a", ended=False)], {"a": "what the next run began to say"}
    with pytest.raises(tasks.ReportsUnread):
        await tasks.index_tasks("t")
    assert reports.written == []


@pytest.mark.asyncio
async def test_one_unread_report_does_not_hold_back_the_others(reports):
    reports.stale = [_task("bad"), _task("good")]
    reports.says = {"bad": ValueError("no such checkpoint"), "good": "fine"}
    with pytest.raises(tasks.ReportsUnread, match="1 of 2"):
        await tasks.index_tasks("t")
    assert reports.written == [db.IndexedTask("run-good", "fine")]
