"""A catalog write as the user is asked to approve it, when a computer's
``la admin catalog`` sends it (``cli_approval.catalog_change``).

Each builder reads the item as the viewer stands with it now, refuses what
the write would refuse, by the rule the write itself runs, and answers a
:class:`Change`: the item's state the write then expects, what else the OK
stands for, and what the approval dialog shows. The OK is pinned to that
state, so a change to the item while the request waits asks again, and the
write itself refuses one that lands between the OK and its lock.

``stated`` is what the caller's own request says it expects of the item
(``edit.require_unchanged``): a builder refuses an item that no longer
holds it before anyone is asked, and the write expects both.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from src.server.database import org_catalog as db
from src.server.models.org_catalog import (
    AskChange,
    AudienceChange,
    AudienceSide,
    CatalogChange,
    DismissChange,
    FileChange,
    LiveChange,
    MaintainerChange,
    PublishChange,
    VersionChange,
)
from src.server.services.org_catalog import (
    audience,
    diff,
    maintainers,
    publish,
    requests,
    rights,
    versions,
    views,
)
from src.server.services.org_catalog.archive import version_archive
from src.server.services.org_catalog.edit import require_unchanged
from src.server.services.org_catalog.errors import CatalogRefusal, not_found
from src.server.services.org_catalog.rights import Viewer

Stated = Mapping[str, Any] | None


@dataclass(frozen=True)
class Change:
    """``item_id`` is None for a skill the catalog does not hold yet.
    ``doing`` names the act for the CLI's waiting and declined lines
    (``publishing dcf``). ``expected`` is what the write checks under its
    lock, in the form its service takes; ``pinned`` is anything else the OK
    stands for (a folder's content, a person an address named, a publish's
    note and whether it is a draft). ``describe`` reads what the dialog
    shows, only when the request is first written down: for a version that
    is a download and a diff, which the check after the OK and a resend of
    the waiting command never need."""

    item_id: str | None
    name: str
    doing: str
    describe: Callable[[], Awaitable[CatalogChange]]
    expected: dict[str, Any] = field(default_factory=dict)
    pinned: dict[str, Any] = field(default_factory=dict)


def _shown(details: CatalogChange) -> Callable[[], Awaitable[CatalogChange]]:
    async def describe() -> CatalogChange:
        return details

    return describe


#: The diff text one approval carries in all, counted as it is stored (JSON,
#: where a CJK character takes six bytes). The request sits in Redis while it
#: waits, up to ``max_pending`` of them per user, and the app reads every one
#: whenever the list changes; 32 KB is some 800 diff lines, more than anyone
#: reads in a dialog, and keeps a user's waiting list near 160 KB at most.
#: Once published, the skill page compares versions under a larger cap.
APPROVAL_DIFF_CAP = 32 * 1024


def _stored_size(text: str) -> int:
    return len(json.dumps(text))


async def _diff(
    old: Awaitable[Mapping[str, diff.File]], new: Awaitable[Mapping[str, diff.File]], *, a: str, b: str
) -> list[FileChange]:
    before, after = await asyncio.gather(old, new)
    entries, _ = await asyncio.to_thread(
        diff.compare, before, after, a=a, b=b, cap=APPROVAL_DIFF_CAP, size=_stored_size
    )
    return [FileChange.model_validate(e) for e in entries]


async def _version_files(item_id: str | None, version: int | None) -> dict[str, diff.File]:
    if item_id is None or version is None:
        return {}
    return await diff.archive_files(await version_archive(item_id, version))


def _side(version: int | None) -> str:
    return "none" if version is None else f"v{version}"


def _named(org: bool, ids: list[str], names: Mapping[str, str]) -> AudienceSide:
    return AudienceSide(org=org, teams=[names.get(t, t) for t in ids])


def _audience(viewer: Viewer, item: Mapping[str, Any]) -> tuple[AudienceSide, dict[str, Any]]:
    """Who the item's live version reaches, as the dialog names it, and as
    the write expects it: a version made live reaches the audience the OK
    was given for, not one widened while the request waited."""
    org, ids = bool(item["audience_org"]), list(item["audience_team_ids"])
    names = {**item["audience_team_names"], **viewer.team_names}
    return _named(org, ids, names), audience.as_expected(org, ids)


async def _maintained(
    viewer: Viewer, item_id: str, stated: Stated = None, *, changed: str = "changed"
) -> dict[str, Any]:
    item, _ = await views.visible_item(viewer, item_id)
    rights.require_maintain(viewer, item)
    require_unchanged(item, stated, kind=changed)
    return item


async def publish_change(
    viewer: Viewer, content: publish.Content, note: str, draft: bool, stated: Stated = None
) -> Change:
    """Publishing ``content`` as the next version of the skill of its name:
    each file against what is live, and how it goes out."""
    item = await publish.precheck(viewer, content, stated)
    item_id = item["item_id"] if item else None
    live = item["live_version"] if item else None
    replaced = item["draft_version"] if item else None
    # A draft reaches only its publisher, and a new skill no one.
    reaches, bound = _audience(viewer, item) if item and not draft else (None, {})

    async def describe() -> CatalogChange:
        return PublishChange(
            new=item is None, draft=draft, note=note, replaces_draft=replaced, audience=reaches,
            diff=await _diff(
                _version_files(item_id, live), diff.archive_files(content.archive),
                a=_side(live), b="new",
            ),
        )

    return Change(
        item_id=item_id,
        name=content.name,
        doing=f"publishing {content.name}",
        describe=describe,
        expected={
            "last_version": item["last_version"] if item else 0,
            "live_version": live,
            "draft_version": replaced,
            **bound,
        },
        pinned={"content": content.content_hash, "note": note, "draft": draft},
    )


async def live_change(viewer: Viewer, item_id: str, version: int, stated: Stated = None) -> Change:
    """Making ``version`` live: the draft promoted, or a rollback."""
    item = await _maintained(viewer, item_id, stated)
    await versions.require_version(item_id, version)
    live, draft = item["live_version"], item["draft_version"]
    if version == live:
        raise CatalogRefusal(409, "already_live", f"{item['name']} v{version} is already live.")
    reaches, bound = _audience(viewer, item)

    async def describe() -> CatalogChange:
        return LiveChange(
            version=version, live_now=live, rollback=live is not None and version < live,
            audience=reaches,
            diff=await _diff(
                _version_files(item_id, live), _version_files(item_id, version),
                a=_side(live), b=f"v{version}",
            ),
        )

    return Change(
        item_id=item_id,
        name=item["name"],
        doing=f"making {item['name']} v{version} live",
        describe=describe,
        expected={"live_version": live, "draft_version": draft, **bound},
    )


async def unpublish_change(viewer: Viewer, item_id: str, stated: Stated = None) -> Change:
    item = await _maintained(viewer, item_id, stated)
    live = item["live_version"]
    if live is None:
        raise CatalogRefusal(409, "not_live", f"{item['name']} has nothing live.")
    return Change(
        item_id=item_id,
        name=item["name"],
        doing=f"unpublishing {item['name']}",
        describe=_shown(VersionChange(kind="unpublish", version=live)),
        expected={"live_version": live},
    )


async def discard_change(viewer: Viewer, item_id: str, stated: Stated = None) -> Change:
    item = await _maintained(viewer, item_id, stated)
    draft = item["draft_version"]
    if draft is None:
        raise CatalogRefusal(409, "no_draft", f"{item['name']} has no draft.")
    return Change(
        item_id=item_id,
        name=item["name"],
        doing=f"discarding {item['name']}'s draft",
        describe=_shown(VersionChange(kind="discard", version=draft)),
        expected={"draft_version": draft},
    )


async def maintainer_add_change(viewer: Viewer, item_id: str, email: str) -> Change:
    item = await _maintained(viewer, item_id)
    (person,) = await maintainers.members(viewer, [email])
    return Change(
        item_id=item_id,
        name=item["name"],
        doing=f"adding a maintainer to {item['name']}",
        describe=_shown(MaintainerChange(
            kind="maintainer_add", email=person.get("email") or email,
            person_name=person.get("name"),
        )),
        pinned={"person": person["user_id"]},
    )


async def maintainer_remove_change(viewer: Viewer, item_id: str, user_id: str) -> Change:
    item = await _maintained(viewer, item_id)
    current = {m["user_id"]: m for m in await db.list_maintainers(item_id)}
    maintainers.refuse_change(current, (), [user_id])
    person = current[user_id]
    return Change(
        item_id=item_id,
        name=item["name"],
        doing=f"removing a maintainer from {item['name']}",
        describe=_shown(MaintainerChange(
            kind="maintainer_remove", email=person.get("email"), person_name=person.get("name"),
        )),
    )


async def ask_change(viewer: Viewer, item_id: str, org: bool, ids: list[str], note: str) -> Change:
    """Asking the admins for a wider audience."""
    item = await _maintained(viewer, item_id)
    wanted = audience.team_ids(ids)
    requests.refuse_ask(viewer, item, org, wanted)
    names = viewer.team_names
    return Change(
        item_id=item_id,
        name=item["name"],
        doing=f"asking the admins to deploy {item['name']}",
        describe=_shown(AskChange(org=org, teams=[names[t] for t in wanted], note=note.strip())),
    )


async def audience_change(
    viewer: Viewer, item_id: str, org: bool, ids: list[str], stated: Stated = None
) -> Change:
    """Setting who the skill reaches."""
    item, _ = await views.visible_item(viewer, item_id)
    require_unchanged(item, stated, kind="audience_changed")
    move = audience.move(viewer, item, org, ids)
    return Change(
        item_id=item_id,
        name=item["name"],
        doing=f"changing who gets {item['name']}",
        describe=_shown(AudienceChange(
            before=_named(*move.before, move.names), after=_named(move.org, move.ids, move.names),
        )),
        expected=audience.as_expected(*move.before),
    )


async def dismiss_change(viewer: Viewer, request_id: str) -> Change:
    item_id = await db.request_item(request_id)
    if item_id is None or not viewer.deployer:
        raise not_found()
    item, _ = await views.visible_item(viewer, item_id)
    open_now = {r["request_id"]: r for r in await db.list_open_requests(item_id)}
    requests.refuse_dismiss(viewer, open_now, [request_id])
    found = open_now[request_id]
    return Change(
        item_id=item_id,
        name=item["name"],
        doing=f"dismissing a request for {item['name']}",
        describe=_shown(DismissChange(requested_by=found["requested_by_name"], note=found["note"])),
    )
