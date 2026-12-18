"""An item's maintainers: added by exact email among the organization's
active members, removed by id, never down to none. A change of several
people commits whole or not at all."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from src.server.database import org_catalog as db
from src.server.database import user as users_db
from src.server.services import account
from src.server.services.activity import Action
from src.server.services.org_catalog import rights, views
from src.server.services.org_catalog.edit import editing
from src.server.services.org_catalog.errors import CatalogRefusal
from src.server.services.org_catalog.rights import Viewer


async def _active(viewer: Viewer, person: dict[str, Any] | None) -> bool:
    active = await account.active_in(person["user_id"], viewer.org_id) if person else False
    if active is None:
        raise account.AccountUnknown()
    return active


async def members(viewer: Viewer, emails: Sequence[str]) -> list[dict[str, Any]]:
    """The active members of the viewer's organization these addresses
    name, each once; refused naming every address that names none."""
    people: dict[str, dict[str, Any]] = {}
    outside = []
    for email in emails:
        person = await users_db.user_by_email(email)
        if not await _active(viewer, person):
            outside.append(email)
        else:
            assert person is not None
            people.setdefault(person["user_id"], person)
    if outside:
        raise CatalogRefusal(
            400, "not_in_org",
            f"No account in your organization has the email address {', '.join(outside)}.",
            emails=outside,
        )
    return list(people.values())


async def members_by_id(viewer: Viewer, user_ids: Sequence[str]) -> list[dict[str, Any]]:
    """The people these ids name, each once, while each is still an active
    member of the viewer's organization: for ids already resolved from what
    the user was shown, refused rather than resolved again."""
    people: dict[str, dict[str, Any]] = {}
    gone = []
    for user_id in dict.fromkeys(user_ids):
        person = await users_db.get_user(user_id)
        if not await _active(viewer, person):
            gone.append((person or {}).get("email") or user_id)
        else:
            assert person is not None
            people[user_id] = {k: person.get(k) for k in ("user_id", "name", "email")}
    if gone:
        raise CatalogRefusal(
            400, "not_in_org", f"No longer in your organization: {', '.join(gone)}.", emails=gone
        )
    return list(people.values())


def refuse_change(
    current: Mapping[str, Any], adding: Iterable[str], remove: Sequence[str]
) -> None:
    """Refuse removing someone who does not maintain the item and leaving it
    with no maintainer. ``current`` is its maintainers by id, ``adding`` the
    ids being added; the write runs it on the held item's maintainers and
    the approval dialog's preview (``changes``) on the item as it reads it."""
    if any(user_id not in current for user_id in remove):
        raise CatalogRefusal(404, "not_a_maintainer", "That person does not maintain this skill.")
    if not (current.keys() | set(adding)) - set(remove):
        raise CatalogRefusal(409, "last_maintainer", "A skill keeps at least one maintainer.")


async def change(
    viewer: Viewer,
    item_id: str,
    *,
    add: Sequence[str] = (),
    add_ids: Sequence[str] = (),
    remove: Sequence[str] = (),
) -> None:
    """Add the people ``add`` emails and ``add_ids`` ids name and remove the
    maintainers ``remove`` ids name, in one transaction: any refusal changes
    nothing. Whether the item is there for the viewer (404) and theirs to
    maintain (403) is answered before anyone is looked up, so a refusal
    never tells whether an address names a member."""
    if add or add_ids:
        rights.require_maintain(viewer, (await views.visible_item(viewer, item_id))[0])
    adding = list(
        {p["user_id"]: p for p in [*await members(viewer, add), *await members_by_id(viewer, add_ids)]}
        .values()
    )
    async with editing(viewer, item_id) as edit:
        current = {m["user_id"]: m for m in await db.list_maintainers(item_id, conn=edit.tx.conn)}
        refuse_change(current, (p["user_id"] for p in adding), remove)
        for person in adding:
            if await edit.tx.add_maintainer(person["user_id"], viewer.user_id):
                edit.record(
                    Action.CATALOG_MAINTAINER_ADDED,
                    user_id=person["user_id"], name=person.get("name"), email=person.get("email"),
                )
        for user_id in dict.fromkeys(remove):
            await edit.tx.remove_maintainer(user_id)
            gone = current[user_id]
            edit.record(
                Action.CATALOG_MAINTAINER_REMOVED,
                user_id=user_id, name=gone["name"], email=gone["email"],
            )


async def add(viewer: Viewer, item_id: str, email: str) -> None:
    await change(viewer, item_id, add=[email])


async def remove(viewer: Viewer, item_id: str, user_id: str) -> None:
    await change(viewer, item_id, remove=[user_id])
