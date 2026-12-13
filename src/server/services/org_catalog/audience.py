"""Who an item reaches. A deployer sets it: an org admin anything, a team
admin only the teams they admin. An audience change settles every open
request it now covers."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from src.server.models.org_catalog import Audience
from src.server.services.activity import Action
from src.server.services.org_catalog import rights
from src.server.services.org_catalog.edit import Edit, editing
from src.server.services.org_catalog.rights import Viewer


def team_ids(raw: Iterable[str]) -> list[str]:
    """The ids asked for, each once, in order, blanks left out."""
    return list(dict.fromkeys(t for t in raw if t))


def _flat(side: str, audience: Audience) -> dict[str, Any]:
    """One side of a change as the activity log keeps it: teams by id."""
    return {f"{side}_org": audience.org, f"{side}_teams": [t.id for t in audience.teams]}


async def change(
    edit: Edit, org: bool, ids: list[str], names: Mapping[str, str], **extra: Any
) -> None:
    """Set the held item's audience, unless it already is that one; either
    way settle the open requests it covers."""
    item = edit.item
    if (bool(item["audience_org"]), set(item["audience_team_ids"])) == (org, set(ids)):
        await edit.tx.settle_covered(edit.actor_id)
        return
    before = Audience.of(item["audience_org"], item["audience_team_ids"], item["audience_team_names"])
    after = Audience.of(org, ids, names)
    await edit.tx.set_audience(org=org, team_ids=ids, team_names={t.id: t.name for t in after.teams})
    edit.record(
        Action.CATALOG_AUDIENCE_CHANGED,
        before=before.model_dump(),
        after=after.model_dump(),
        **extra,
        logged={**_flat("before", before), **_flat("after", after), **extra},
    )
    await edit.tx.settle_covered(edit.actor_id)


def as_expected(org: bool, ids: Iterable[str]) -> dict[str, Any]:
    """An audience as :func:`set_audience`'s ``expected`` names it."""
    return {"audience_org": org, "audience_team_ids": list(ids)}


async def set_audience(
    viewer: Viewer,
    item_id: str,
    org: bool,
    ids: list[str],
    *,
    expected: Mapping[str, Any] | None = None,
) -> None:
    """``expected`` (:func:`as_expected`) is the audience the caller changed
    from: refused ``audience_changed`` once another change moved it."""
    wanted = team_ids(ids)
    async with editing(
        viewer, item_id, need="see", expected=expected, changed="audience_changed"
    ) as edit:
        item = edit.item
        rights.require_audience_change(
            viewer,
            (bool(item["audience_org"]), frozenset(item["audience_team_ids"])),
            (org, frozenset(wanted)),
        )
        # The name each team had when it was added, or the deployer's now.
        await change(edit, org, wanted, {**item["audience_team_names"], **viewer.team_names})
