"""Which version is live and which is the draft: promote, roll back,
unpublish, discard the draft. Each is a maintainer's or an org admin's, and
taking a version down from the console is the organization's."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from src.server.database import org_catalog as db
from src.server.services.activity import Action
from src.server.services.org_catalog import audience
from src.server.services.org_catalog.edit import Edit, editing, locked
from src.server.services.org_catalog.errors import no_version
from src.server.services.org_catalog.rights import Viewer


async def require_version(item_id: str, version: int, *, conn: Any = None) -> None:
    """Refuse a version the item does not have (404 ``no_version``)."""
    if await db.get_version(item_id, version, conn=conn) is None:
        raise no_version(f"This skill has no version {version}.")


async def make_live(
    viewer: Viewer, item_id: str, version: int, *, expected: Mapping[str, Any] | None = None
) -> None:
    """Make ``version`` live: the draft promoted (the draft clears), or an
    earlier version brought back. Making the live version live does nothing.
    ``expected`` is the item as the caller acted on it (``edit.editing``)."""
    async with editing(viewer, item_id, expected=expected) as edit:
        await require_version(item_id, version, conn=edit.tx.conn)
        before = edit.item["live_version"]
        if before == version:
            return
        promoted = version == edit.item["draft_version"]
        await edit.tx.set_pointers(live=version, **({"draft": None} if promoted else {}))
        edit.record(
            Action.CATALOG_MADE_LIVE, version=version,
            **{"from": before, "to": version, "rollback": before is not None and version < before},
        )


async def _take_live_down(edit: Edit, **extra: Any) -> None:
    before = edit.item["live_version"]
    if before is not None:
        await edit.tx.set_pointers(live=None)
        edit.record(Action.CATALOG_UNPUBLISHED, version=before, **extra)


async def unpublish(
    viewer: Viewer, item_id: str, *, expected: Mapping[str, Any] | None = None
) -> None:
    """Take the live version down; the draft and the audience stay."""
    async with editing(viewer, item_id, expected=expected) as edit:
        await _take_live_down(edit)


async def _drop_draft(edit: Edit, **extra: Any) -> None:
    draft = edit.item["draft_version"]
    if draft is not None:
        await edit.tx.set_pointers(draft=None)
        edit.record(Action.CATALOG_DRAFT_DISCARDED, version=draft, **extra)


async def discard_draft(
    viewer: Viewer, item_id: str, *, expected: Mapping[str, Any] | None = None
) -> None:
    """Drop the draft pointer; the version itself stays in the history."""
    async with editing(viewer, item_id, expected=expected) as edit:
        await _drop_draft(edit)


async def take_down(org_id: str, item_id: str, actor_id: str) -> None:
    """The console's removal, by an owner or admin ``actor_id``: the live
    version comes down, the draft is discarded and the audience clears, so
    nothing reaches anyone until a maintainer publishes and a deployer
    deploys again. 404 for an item of another organization."""
    async with locked(org_id, item_id, actor_id) as edit:
        await _take_live_down(edit, from_console=True)
        await _drop_draft(edit, from_console=True)
        await audience.change(edit, False, [], {}, from_console=True)
