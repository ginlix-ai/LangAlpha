"""A maintainer's ask for a wider audience, which deployers see as waiting
until one covers it with an audience change or dismisses it.

Each refusal is one pure rule over the rows it reads (``refuse_ask``,
``refuse_dismiss``), which the write runs on the held item and the approval
dialog's preview (``changes``) on the item as it reads it."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from src.server.database import org_catalog as db
from src.server.services.activity import Action
from src.server.services.org_catalog import rights
from src.server.services.org_catalog.audience import team_ids
from src.server.services.org_catalog.edit import editing
from src.server.services.org_catalog.errors import CatalogRefusal, not_found
from src.server.services.org_catalog.rights import Viewer


def refuse_ask(viewer: Viewer, item: Mapping[str, Any], org: bool, wanted: Sequence[str]) -> None:
    """Refuse asking for nothing, for a team the asker is not in (teams are
    named as the asker's account lists them: langalpha has no list of the
    organization's teams to name any other), and for what the audience
    already covers, as ``ItemWrite.settle_covered`` reads coverage, which
    would settle such a request at the next audience change without anyone's
    answer. ``wanted`` is ``team_ids`` of what was asked."""
    if not org and not wanted:
        raise CatalogRefusal(422, "no_audience", "Ask for the organization or a team", plain=True)
    if unknown := [t for t in wanted if t not in viewer.team_names]:
        raise CatalogRefusal(
            400, "unknown_team", "You can ask only for teams you belong to.", team_ids=unknown
        )
    if item["audience_org"] or (not org and set(wanted) <= set(item["audience_team_ids"])):
        raise CatalogRefusal(
            409, "already_covered", "This skill's audience already includes everyone asked for."
        )


async def ask(viewer: Viewer, item_id: str, org: bool, ids: list[str], note: str) -> None:
    wanted = team_ids(ids)
    async with editing(viewer, item_id) as edit:
        refuse_ask(viewer, edit.item, org, wanted)
        names = viewer.team_names
        request_id = await edit.tx.add_request(
            org=org, team_ids=wanted, team_names={t: names[t] for t in wanted},
            note=note.strip(), requested_by=viewer.user_id,
        )
        edit.record(
            Action.CATALOG_AUDIENCE_REQUESTED, request_id=request_id, org=org, team_ids=wanted
        )


def refuse_dismiss(
    viewer: Viewer, open_now: Mapping[str, Mapping[str, Any]], wanted: Sequence[str]
) -> None:
    """Refuse dismissing a request that is not open (``open_now``, by id) as
    one that does not exist, and one the viewer may not dismiss."""
    if any(r not in open_now for r in wanted):
        raise not_found()
    if refused := [open_now[r] for r in wanted if not rights.may_dismiss(viewer, open_now[r])]:
        raise CatalogRefusal(
            403, "not_deployer",
            "Only an organization admin can dismiss a request for the whole organization."
            if any(r["org"] for r in refused)
            else "Only an admin of a team it names can dismiss this.",
        )


async def dismiss(viewer: Viewer, request_id: str) -> None:
    item_id = await db.request_item(request_id)
    if item_id is None:
        raise not_found()
    await dismiss_open(viewer, item_id, [request_id])


async def dismiss_open(viewer: Viewer, item_id: str, request_ids: list[str]) -> None:
    """Dismiss these open requests of the item in one transaction: any
    refusal dismisses none."""
    if not viewer.deployer:
        raise not_found()
    async with editing(viewer, item_id, need="see") as edit:
        open_now = {
            r["request_id"]: r for r in await db.list_open_requests(item_id, conn=edit.tx.conn)
        }
        wanted = list(dict.fromkeys(request_ids))
        refuse_dismiss(viewer, open_now, wanted)
        for request_id in wanted:
            await edit.tx.settle_request(request_id, viewer.user_id)
            edit.record(Action.CATALOG_REQUEST_DISMISSED, request_id=request_id)
