"""Knowledge base entries taken down rather than unpublished: deleted for
good at once, with every version and every file withdrawn from them, never
left in the trash for its days (``knowledge.take_down_entry``).

Two kinds: one an organization's owner or admin asks for in the console, and
the system's, which follows a shared workspace's work out of every knowledge
base it reached once it may no longer be shared: a thread made private, the
workspace's work kept inside it, or the workspace deleted. That change
marks every entry published from it before owed a takedown and writes a
job naming them on the hook outbox, in its own transaction
(``publications.owe_takedown_of_thread`` / ``owe_takedown_of_workspace``);
``run_job`` takes them down. Owed from that moment, it stands though the
change is reversed before it runs; an entry published after the reversal was
never in it. The mark outlives the job, which is deleted with its thread and
may die, so the Drive sweep takes down what is owed still (``sweep_owed``).
"""

from __future__ import annotations

import logging
from itertools import groupby
from typing import Any, Literal

from src.server.database.drive import publications
from src.server.database.drive import spaces as space_rows
from src.server.database.drive.records import Actor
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
    if space is None or space.purpose != "knowledge":
        raise knowledge.not_found()
    actor = Actor(kind="person", user_id=actor_id, via="api")
    # Unpublished since it was found, it is taken from the trash it went to.
    trash_id = await knowledge.take_down_entry(space, root, actor, {"from_console": True})
    if trash_id is None:
        raise knowledge.not_found()
    return trash_id


async def run_job(job: dict[str, Any]) -> None:
    """The ``knowledge_takedown`` outbox job: take down every entry its
    change named (``_take_down``), recorded for whoever made the change."""
    payload = job.get("payload") or {}
    await _take_down(payload.get("roots") or [], payload["by"], payload["reason"])


#: How long an owed takedown is left to its job before the sweep takes it.
OWED_GRACE_SECONDS = 600
#: Entries one sweep pass takes down; a larger backlog waits for the next.
OWED_PER_PASS = 200


async def sweep_owed() -> int:
    """The Drive sweep's backstop: take down the entries owed a takedown
    past ``OWED_GRACE_SECONDS``, whose job was deleted with its thread or
    died, each recorded for whom and why it was owed. The entries taken down;
    a failure is logged and left to the next pass."""
    found = await publications.owed_to_sweep(OWED_GRACE_SECONDS, OWED_PER_PASS)
    done = 0
    for (by, reason), rows in groupby(
        sorted(found, key=lambda r: (r["by"], r["reason"])), key=lambda r: (r["by"], r["reason"])
    ):
        try:
            done += await _take_down(list(rows), by, reason)
        except Exception:  # noqa: BLE001 - logged per entry by _take_down
            pass
    return done


def register_outbox_executors() -> None:
    from src.server.ports.outbox import register_hook_executor

    register_hook_executor(publications.TAKEDOWN_HOOK, run_job)


async def _take_down(found: list[dict[str, Any]], by: str, reason: TakeDownReason) -> int:
    """Take each of ``found`` down as the system, recorded for ``by``, whose
    act it follows: live or in the trash (``knowledge.take_down_owed``).
    Safe to run again: what is down already is left as it is.
    Every entry is tried; the first failure is raised once all were, so the
    job's retry finishes what it left. The entries taken down."""
    actor = Actor(kind="system", user_id=by, via="api")
    done = 0
    failed: BaseException | None = None
    for row in found:
        try:
            space = await space_rows.get_space(row["space_id"])
            if space is None:
                continue  # Gone with its knowledge base.
            if await knowledge.take_down_owed(
                space, row["root_entry_id"], actor, {"by_system": True, "reason": reason}
            ):
                done += 1
        except Exception as e:  # noqa: BLE001 - every entry is tried first
            logger.warning(
                "[knowledge] takedown of %s (%s) failed", row["root_entry_id"], reason,
                exc_info=True,
            )
            failed = failed or e
    if failed is not None:
        raise failed
    return done
