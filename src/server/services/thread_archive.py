"""What archiving a thread ends, once the archive statement has committed:
one path for the thread route and for a bot's delete, which archives its
conversation in the transaction that deletes the bot."""

from __future__ import annotations

from typing import Optional


async def thread_archived(
    *, user_id: str, thread_id: str, workspace_id: str, shared_org: Optional[str] = None
) -> None:
    """Tell the person's tabs, and end the thread's scratchpad, wakeups and
    background commands."""
    from src.server.services.commands.control import request_running_stops
    from src.server.services.thread_feed import publish_thread_archived
    from src.server.services.wakeups import cancel as wakeups_cancel
    from src.server.services.workspace_manager import prune_thread_dirs_soon

    # Post-commit only: the archive statement already stamped the latest
    # terminal attempt seen, so the row's absence from the next snapshot is
    # honest rather than truncation.
    await publish_thread_archived(
        user_id=user_id,
        thread_id=thread_id,
        workspace_id=workspace_id,
        shared_org=shared_org,
    )
    prune_thread_dirs_soon(workspace_id)
    await wakeups_cancel.cancel_on_archive(thread_id)
    # No turn starts here again, so a command's report would only be
    # dropped; its computer need not stay up for it.
    await request_running_stops(thread_id=thread_id, by="archive")
