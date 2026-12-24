"""Fill ``thread_search_tasks``: what each background task reported.

The report is the text the task hands back (``task_result_text``): what a
workflow archived as its result, else the subagent's closing message. It is
read where the run ended, so a later run already writing on changes nothing;
of a run whose end was not recorded, only what it archived is its own.

A task is indexed when its launching turn settles, or when it ends itself if
that is later (``schedule_task_search_index``), and otherwise by the sweep,
which also backfills the tasks from before this index.
"""

from __future__ import annotations

import logging

from src.server.database.pool import DATABASE_UNAVAILABLE
from src.server.database.search import tasks as db
from src.server.services.search.index import clean_text
from src.utils.concurrency import CoalescingRunner

logger = logging.getLogger(__name__)


class ReportsUnread(RuntimeError):
    """Some of a thread's reports exist and could not be read this time."""


async def index_tasks(thread_id: str) -> int:
    """Index the thread's tasks whose latest report is not; returns the rows
    written. One whose report cannot be read is left for the sweep, and
    raises ``ReportsUnread`` once the others are written."""
    from src.server.services.background_registry_store import task_result_text
    from src.server.services.history.reader import CheckpointHistoryReader

    sources, read_at = await db.tasks_to_index(thread_id)
    rows: list[db.IndexedTask] = []
    failed: Exception | None = None
    for source in sources:
        report = None
        # A turn the chat draws nothing of shows no task to open.
        if not source.drew_nothing:
            try:
                history = await CheckpointHistoryReader.get_instance().aget_task_history(
                    thread_id, source.task_id, source.checkpoint_id
                )
                report = task_result_text(
                    history, source.task_run_id, archived_only=source.checkpoint_id is None
                )
                if report is None and source.checkpoint_id is None:
                    raise ReportsUnread(f"run {source.task_run_id} recorded no end")
            except DATABASE_UNAVAILABLE:
                raise
            except Exception as e:
                failed = e
                continue
        rows.append(db.IndexedTask(source.task_run_id, clean_text(report)))
    written = await db.write_tasks(thread_id, rows, read_at=read_at)
    if failed is not None:
        raise ReportsUnread(
            f"{len(sources) - len(rows)} of {len(sources)} reports unread"
        ) from failed
    return written


async def _index(thread_id: str, _: None) -> None:
    try:
        await index_tasks(thread_id)
    except Exception:
        logger.warning(
            "[SEARCH] indexing tasks failed for thread %s", thread_id, exc_info=True
        )


# Execution context only, as ``index._INDEXING`` is.
_INDEXING: CoalescingRunner[None] = CoalescingRunner(_index, lambda: None)


def schedule_task_search_index(thread_id: str) -> None:
    """Fire-and-forget: index what the thread's settled tasks reported. One
    whose launching turn is still running waits for its end."""
    _INDEXING.schedule(thread_id)
