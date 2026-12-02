"""Waiting on the ledger for a stopped run, or task run, to end."""

from __future__ import annotations

import asyncio

# How long a stop waits for the run it stopped to end before reading what that
# ending gave back. The ending settles the rows in the same transaction that
# ends the run.
RUN_SETTLE_WAIT_S = 10.0
_RUN_SETTLE_POLL_S = 0.5


async def wait_run_settled(run_id: str, *, task: bool = False) -> bool:
    """Wait up to ``RUN_SETTLE_WAIT_S`` for a run (or a task run) to leave
    ``in_progress``; False if it has not."""
    from src.server.database.runs import lifecycle as tl_db
    from src.server.database.runs import subagent_runs as sr_db

    async def status() -> str | None:
        if task:
            return ((await sr_db.get_task_run(run_id)) or {}).get("status")
        return (await tl_db.get_run_statuses([run_id])).get(run_id)

    loop = asyncio.get_running_loop()
    deadline = loop.time() + RUN_SETTLE_WAIT_S
    while True:
        current = await status()
        if current is not None and current != "in_progress":
            return True
        if loop.time() >= deadline:
            return False
        await asyncio.sleep(_RUN_SETTLE_POLL_S)
