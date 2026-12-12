"""Knowledge base entries taken down rather than unpublished: deleted for
good at once, with every version and every file withdrawn from them, never
left in the trash for its days (``knowledge.take_down_entry``).

Two kinds: one an organization's owner or admin asks for in the console, and
the system's, which follows a shared workspace's work out of every knowledge
base it reached once it may no longer be shared: a thread made private, the
workspace's work kept inside it, or the workspace deleted.
"""

from __future__ import annotations

import logging
from typing import Any, Literal

from src.server.database.drive import publications
from src.server.database.drive import spaces as space_rows
from src.server.database.drive.records import Actor, DriveError
from src.server.services.drive import knowledge
from src.server.services.drive.access import canonical_id

logger = logging.getLogger(__name__)

#: Why the system took a thread's entries down, as the activity log records it.
TakeDownReason = Literal["thread_private", "kept_in", "workspace_deleted"]


async def unpublish_for_console(root: str, *, org_id: str, actor_id: str) -> str:
    """A takedown an organization's owner or admin asked in the console: any
    entry of one of its knowledge bases. ``not_found`` for an entry of
    another organization. The trash id it went through."""
    root = canonical_id(root, "No such knowledge base entry")
    found = await publications.entry(None, root=root)
    if found is None or found["org_id"] != org_id:
        raise knowledge.not_found()
    space = await space_rows.get_space(found["space_id"])
    rows = await publications.versions(found["space_id"], root)
    if space is None or space.purpose != "knowledge" or not rows:
        raise knowledge.not_found()
    actor = Actor(kind="person", user_id=actor_id, via="api")
    return await knowledge.take_down_entry(space, rows, actor, {"from_console": True})


async def take_down_threads(thread_ids: list[str], *, by: str, reason: TakeDownReason) -> int:
    """Take down every live entry a publish showing turns of one of
    ``thread_ids`` made, from the thread or from a fork borrowing them
    (``_take_down``)."""
    return await _take_down(await publications.live_roots_of_threads(thread_ids), by, reason)


async def take_down_workspace(workspace_id: str, *, by: str, reason: TakeDownReason) -> int:
    """``take_down_threads`` for every thread of the workspace."""
    return await _take_down(await publications.live_roots_of_workspace(workspace_id), by, reason)


async def _take_down(found: list[dict[str, Any]], by: str, reason: TakeDownReason) -> int:
    """Take each of ``found`` down as the system, recorded for ``by``, whose
    act it follows. Safe to run again: what is down already is not found.
    Every entry is tried; the first failure is raised once all were, so the
    caller's next request finishes what it left. The entries taken down."""
    actor = Actor(kind="system", user_id=by, via="api")
    done = 0
    failed: BaseException | None = None
    for row in found:
        try:
            space = await space_rows.get_space(row["space_id"])
            rows = await publications.versions(row["space_id"], row["root_entry_id"])
            if space is None or not rows:
                continue  # Unpublished meanwhile.
            await knowledge.take_down_entry(
                space, rows, actor, {"by_system": True, "reason": reason}
            )
            done += 1
        except Exception as e:  # noqa: BLE001 - every entry is tried first
            if isinstance(e, DriveError) and e.code == "not_found":
                continue  # Unpublished meanwhile.
            logger.warning(
                "[knowledge] takedown of %s (%s) failed", row["root_entry_id"], reason,
                exc_info=True,
            )
            failed = failed or e
    if failed is not None:
        raise failed
    return done
