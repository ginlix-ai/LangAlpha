"""What a viewer is shown of the catalog: the listing and an item's page,
and the console's listing."""

from __future__ import annotations

import asyncio
from typing import Any

from src.server.database import org_catalog as db
from src.server.models.org_catalog import (
    Audience,
    Event,
    EventsPage,
    ItemDetail,
    ItemsPage,
    ItemSummary,
    Maintainer,
    Request,
    Rights,
    ServiceLibraryItem,
    ServiceLibraryPage,
    Team,
    Version,
)
from src.server.services.activity import Action
from src.server.services.org_catalog import rights
from src.server.services.org_catalog.edit import stored
from src.server.services.org_catalog.errors import CatalogRefusal, not_found
from src.server.services.org_catalog.rights import Viewer

#: What only maintainers see of the history.
_DRAFT_ACTS = frozenset(
    stored(a) for a in (Action.CATALOG_DRAFT_PUBLISHED, Action.CATALOG_DRAFT_DISCARDED)
)


def _audience(item: dict[str, Any]) -> Audience:
    return Audience.of(item["audience_org"], item["audience_team_ids"], item["audience_team_names"])


def summary(viewer: Viewer, item: dict[str, Any]) -> ItemSummary:
    """``item`` as ``database.org_catalog`` reads one for the viewer."""
    maintain = rights.may_maintain(viewer, item)
    return ItemSummary.model_validate(
        {
            **item,
            "draft_version": item["draft_version"] if maintain else None,
            "audience": _audience(item),
            "may_publish": maintain,
            "waiting": rights.waiting(item),
        }
    )


def deployer(viewer: Viewer) -> Audience:
    """Where the viewer may deploy."""
    return Audience.of(viewer.admin, sorted(viewer.deploy_team_ids), viewer.team_names)


async def listing(viewer: Viewer) -> ItemsPage:
    rows = await db.list_items(
        viewer.org_id, user_id=viewer.user_id, team_ids=viewer.team_ids, admin=viewer.admin
    )
    return ItemsPage(
        items=[summary(viewer, row) for row in rows if rights.may_see(viewer, row)],
        can_publish=viewer.can_create,
        deployer=deployer(viewer),
        teams=[Team(id=tid, name=name) for tid, name in viewer.team_names.items()],
    )


async def visible_item(viewer: Viewer, item_id: str) -> tuple[dict[str, Any], bool]:
    """The item and whether the viewer maintains it; 404 for one of another
    organization or one they may not see."""
    item = await db.get_item(
        item_id, user_id=viewer.user_id, team_ids=viewer.team_ids, admin=viewer.admin
    )
    if item is None or item["org_id"] != viewer.org_id or not rights.may_see(viewer, item):
        raise not_found()
    return item, item["maintainer"]


async def readable_versions(viewer: Viewer, item: dict[str, Any]) -> list[dict[str, Any]]:
    """The item's versions the viewer may list and read, newest first."""
    return [
        v for v in await db.list_versions(item["item_id"])
        if rights.may_read_version(viewer, item, v)
    ]


async def detail(viewer: Viewer, item_id: str) -> ItemDetail:
    item, _ = await visible_item(viewer, item_id)
    versions, maintainers, requests = await asyncio.gather(
        readable_versions(viewer, item), db.list_maintainers(item_id), db.list_open_requests(item_id)
    )
    maintain = rights.may_maintain(viewer, item)
    live, draft = item["live_version"], item["draft_version"]
    return ItemDetail(
        **dict(summary(viewer, item)),
        versions=[
            Version.model_validate({**v, "live": v["version"] == live, "draft": v["version"] == draft})
            for v in versions
        ],
        maintainers=[Maintainer.model_validate(m) for m in maintainers],
        requests=[
            Request.model_validate(
                {**r, "teams": Audience.of(r["org"], r["team_ids"], r["team_names"]).teams}
            )
            for r in requests
        ],
        rights=Rights(
            publish=maintain,
            deploy_org=viewer.admin,
            deploy_teams=deployer(viewer).teams,
            manage_maintainers=maintain,
        ),
    )


async def events(viewer: Viewer, item_id: str) -> EventsPage:
    """The item's history; to one who may not maintain it, without the
    draft acts or any act on a version they may not read."""
    item, _ = await visible_item(viewer, item_id)
    # Left out in the query, so the page's cap counts only what is shown.
    hide = None if rights.may_maintain(viewer, item) else _DRAFT_ACTS
    return EventsPage(
        events=[Event.model_validate(e) for e in await db.list_events(item_id, hide=hide)]
    )


async def console_page(org_id: str, *, cursor: str | None, limit: int) -> ServiceLibraryPage:
    """One page of the organization's live skills, newest version first, for
    the platform console."""
    try:
        rows, next_cursor = await db.live_page(org_id, cursor=cursor, limit=limit)
    except ValueError:
        raise CatalogRefusal(400, "invalid_cursor", "Invalid cursor", plain=True) from None
    return ServiceLibraryPage(
        items=[
            ServiceLibraryItem(
                item_id=row["item_id"],
                kind="skill",
                title=row["name"],
                summary=row["description"] or "",
                publisher_name=row["publisher_name"] or None,
                audience=(
                    "organization" if row["audience_org"]
                    else "teams" if row["audience_teams"] else None
                ),
                published_at=row["published_at"],
                updated_at=row["updated_at"],
                skill_name=row["name"],
                publisher_id=row["publisher_id"],
            )
            for row in rows
        ],
        next_cursor=next_cursor,
    )
