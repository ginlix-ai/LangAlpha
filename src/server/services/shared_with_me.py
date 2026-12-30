"""The files others share with a person: what is on their list.

A file shared with one of their teams is there on its own; one shared with the
whole organization, or with anyone, once they opened it. What they reach
themselves is left out, since it is in their own Drive or workspaces, and so is
what no longer opens for them, by the rule its link is opened by
(``app/share_access.resolve_link``). Being listed opens nothing: a file on the
list is still judged when it is opened.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass

from src.server.database import shared_with_me as rows
from src.server.database.drive.records import is_space_owner
from src.server.database.shared_with_me import SharedFile
from src.server.database.shared_workspaces import is_holder
from src.server.database.user import names_of
from src.server.database.workspace import get_workspace
from src.server.services.account import AccountUnknown, account_for, serves_public_links
from src.server.services.artifacts.drive_links import drive_on
from src.server.services.drive import service as drive
from src.server.services.member_grants import can_hold
from src.server.services.share_audience import (
    ORGANIZATION,
    admits_member,
    audience_name,
    link_audience,
)
from src.server.services.shared_workspaces.access import verdict, workspace_access

#: The most files the list holds, the last published first.
LISTED = 200
#: Rows read at a time: a full list and the one more that says it was cut.
_PAGE = LISTED + 1
#: Each may read the database or the account service, so a long list of many
#: owners takes no more of either than this.
_ASKED_AT_ONCE = 8


@dataclass(frozen=True)
class Listed:
    file: SharedFile
    audience_name: str | None
    #: Who shared it, for a members' link to one person's file; a public link
    #: names nobody.
    shared_by: str | None


class _Judged[K]:
    """What ``ask`` says of each key, asked once however many files turn on it."""

    def __init__(self, ask: Callable[[K], Awaitable[bool]]) -> None:
        self._ask = ask
        self._said: dict[K, bool] = {}
        self._room = asyncio.Semaphore(_ASKED_AT_ONCE)

    async def of(self, keys: Iterable[K]) -> dict[K, bool]:
        new = [key for key in dict.fromkeys(keys) if key not in self._said]
        self._said.update(zip(new, await asyncio.gather(*map(self._one, new))))
        return self._said

    async def _one(self, key: K) -> bool:
        async with self._room:
            return await self._ask(key)


def _opened_by(f: SharedFile) -> tuple[str, str | None, str | None]:
    return f.owner_id, f.audience, f.audience_team_id


async def listed(user_id: str) -> tuple[list[Listed], bool]:
    """The person's list, and whether it was cut at ``LISTED``. Raises
    ``AccountUnknown`` or the Drive's ``unavailable`` rather than leave out a
    file it cannot tell about."""
    account = await account_for(user_id)
    if account is None:
        raise AccountUnknown()
    spaces = await drive.open_spaces(user_id)

    async def opens(key: tuple[str, str | None, str | None]) -> bool:
        owner_id, stored, team_id = key
        if link_audience(stored) == ORGANIZATION:
            return can_hold(user_id) and await admits_member(user_id, owner_id, team_id)
        return await serves_public_links(owner_id)

    async def on(owner_id: str) -> bool:
        return await drive_on(owner_id, user_id)

    async def outside(workspace_id: str) -> bool:
        reach = await verdict(workspace_access(await get_workspace(workspace_id), user_id))
        if reach == "unknown":
            raise AccountUnknown()
        return reach == "not"

    admitted, drives, elsewhere = _Judged(opens), _Judged(on), _Judged(outside)

    async def eligible(page: list[SharedFile]) -> list[SharedFile]:
        opening, drive_is_on, not_in = await asyncio.gather(
            admitted.of(map(_opened_by, page)),
            drives.of(f.owner_id for f in page if f.workspace_id is None),
            elsewhere.of(f.workspace_id for f in page if f.workspace_id and is_holder(f.owner_id)),
        )
        return [
            f for f in page
            if opening[_opened_by(f)]
            and (drive_is_on[f.owner_id] if f.workspace_id is None else not_in.get(f.workspace_id, True))
        ]

    # A page at a time: any number of rows may name files that no longer open.
    files: list[SharedFile] = []
    after = None
    while len(files) <= LISTED:
        page = await rows.candidates(
            user_id,
            team_ids=account.team_ids,
            reached_spaces=[s.space_id for s in spaces],
            after=after,
            limit=_PAGE,
        )
        files += await eligible(page)
        if len(page) < _PAGE:
            break
        after = page[-1]
    shown = files[:LISTED]
    people = {
        f.owner_id for f in shown
        if f.audience and not is_holder(f.owner_id) and not is_space_owner(f.owner_id)
    }
    names = await names_of(sorted(people))
    return [
        Listed(
            f,
            audience_name(account, f.audience, f.audience_team_id),
            names.get(f.owner_id) if f.audience else None,
        )
        for f in shown
    ], len(files) > LISTED
