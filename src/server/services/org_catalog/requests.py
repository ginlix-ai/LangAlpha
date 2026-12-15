"""A maintainer's ask for a wider audience, which deployers see as waiting
until one covers it with an audience change or dismisses it."""

from __future__ import annotations

from src.server.database import org_catalog as db
from src.server.services.activity import Action
from src.server.services.org_catalog import rights
from src.server.services.org_catalog.audience import team_ids
from src.server.services.org_catalog.edit import editing
from src.server.services.org_catalog.errors import CatalogRefusal, not_found
from src.server.services.org_catalog.rights import Viewer


async def ask(viewer: Viewer, item_id: str, org: bool, ids: list[str], note: str) -> None:
    wanted = team_ids(ids)
    if not org and not wanted:
        raise CatalogRefusal(422, "no_audience", "Ask for the organization or a team", plain=True)
    # Teams are named as the asker's account lists them: langalpha has no
    # list of the organization's teams to name any other.
    names = viewer.team_names
    if unknown := [t for t in wanted if t not in names]:
        raise CatalogRefusal(
            400, "unknown_team", "You can ask only for teams you belong to.", team_ids=unknown
        )
    async with editing(viewer, item_id) as edit:
        item = edit.item
        # As ``ItemWrite.settle_covered`` reads coverage, which would settle
        # such a request at the next audience change without anyone's answer.
        if item["audience_org"] or (not org and set(wanted) <= set(item["audience_team_ids"])):
            raise CatalogRefusal(
                409, "already_covered", "This skill's audience already includes everyone asked for."
            )
        request_id = await edit.tx.add_request(
            org=org, team_ids=wanted, team_names={t: names[t] for t in wanted},
            note=note.strip(), requested_by=viewer.user_id,
        )
        edit.record(
            Action.CATALOG_AUDIENCE_REQUESTED, request_id=request_id, org=org, team_ids=wanted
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
        if any(r not in open_now for r in wanted):
            raise not_found()
        if refused := [open_now[r] for r in wanted if not rights.may_dismiss(viewer, open_now[r])]:
            raise CatalogRefusal(
                403, "not_deployer",
                "Only an organization admin can dismiss a request for the whole organization."
                if any(r["org"] for r in refused)
                else "Only an admin of a team it names can dismiss this.",
            )
        for request_id in wanted:
            await edit.tx.settle_request(request_id, viewer.user_id)
            edit.record(Action.CATALOG_REQUEST_DISMISSED, request_id=request_id)
