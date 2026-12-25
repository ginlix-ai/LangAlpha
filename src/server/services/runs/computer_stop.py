"""Stopping what runs on a computer its owner is removing.

Each kind goes through its own stop, so a run on another worker ends as one
the user stopped would. The removal's own checks decide afterwards: work that
did not end in time refuses it as before, and nothing here deletes anything.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Dict, List

from src.server.database.runs.computer_work import work_on_computer

logger = logging.getLogger(__name__)

# How long a removal waits for the work it stopped to end. Under the shortest
# timeout a client or a proxy puts on the request.
STOP_WAIT_S = 20.0
_POLL_S = 0.5


async def running_threads(computer_id: str, user_id: str) -> List[Dict[str, Any]]:
    """The threads with work on the computer, once each. Which one and its
    title are given only where the work is ``user_id``'s own: in a shared
    workspace a member's thread may be private to them."""
    threads: Dict[str, Dict[str, Any]] = {}
    for work in await work_on_computer(computer_id):
        thread = threads.setdefault(
            work["thread_id"], {"thread_id": None, "title": None}
        )
        if work["user_id"] == user_id:
            thread.update(thread_id=work["thread_id"], title=work["title"])
    return list(threads.values())


async def stop_work_on_computer(computer_id: str) -> bool:
    """Stop the computer's turns, subagent tasks and commands and wait for
    them to end; False if some had not within ``STOP_WAIT_S``."""
    asked: set[str] = set()
    try:
        async with asyncio.timeout(STOP_WAIT_S):
            # Read again until nothing is left: a task or command that ends
            # can start a turn that reports it.
            while work := await work_on_computer(computer_id):
                new = [w for w in work if w["id"] not in asked]
                asked.update(w["id"] for w in new)
                # Turns first, as their stop takes their subagents with it.
                for kinds in (("turn",), ("task", "command")):
                    await asyncio.gather(*(_stop(w) for w in new if w["kind"] in kinds))
                await asyncio.sleep(_POLL_S)
    except TimeoutError:
        logger.warning(
            "Work on computer %s had not ended %.0fs after its removal stopped it",
            computer_id, STOP_WAIT_S,
        )
        return False
    if asked:
        logger.info("Stopped %d runs on computer %s for its removal", len(asked), computer_id)
    return True


async def _stop(work: Dict[str, Any]) -> None:
    from src.server.services.cancel_dispatch import cancel_subagent_task, cancel_workflow
    from src.server.services.commands.control import stop_thread_command

    thread_id = work["thread_id"]
    try:
        if work["kind"] == "turn":
            # Not ``user``, which hands queued messages back to a composer:
            # this caller has none, so they stay with the thread.
            await cancel_workflow(thread_id, work["id"], by="agent")
        elif work["kind"] == "task":
            await cancel_subagent_task(thread_id, work["task_id"], task_run_id=work["id"])
        else:
            await stop_thread_command(thread_id, work["id"], by="user")
    except Exception:
        # The removal's own check says what still runs.
        logger.warning("Could not stop %s %s", work["kind"], work["id"], exc_info=True)
