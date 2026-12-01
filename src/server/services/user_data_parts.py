"""What a pack keeps of a user, as the server asks about it.

A pack may keep things of a user's own beside the profile, such as the
things they follow. The server asks the running packs here wherever those
count: whether the user keeps anything yet, which completes an onboarding
begun before the profile form, each pack's section of the Chief of Staff's
``<activity>`` block, and the files it adds to the profile folder
(``profile_files``). A pack that does not run is asked nothing.
"""

from __future__ import annotations

from collections.abc import Awaitable, Mapping
from typing import TYPE_CHECKING, Any, Protocol

import src.packs as packs

if TYPE_CHECKING:
    from ptc_agent.agent.backends.db_json_route import DbJsonFile


class UserData(Protocol):
    """One pack's answers about a user."""

    async def holds_any(self, user_id: str) -> bool:
        """Whether the user keeps anything of the pack's yet."""

    async def activity(self, user_id: str) -> str:
        """The pack's section of the ``<activity>`` block, ``""`` for none.
        Raises on a read that fails, since a block missing a section would
        be taken for the whole of it."""

    def profile_files(self) -> Mapping[str, DbJsonFile[Any, Any, Any]]:
        """The files the pack adds to the profile folder, by the names its
        ``ServerPart.profile_files`` gives; asked only of a pack that names
        some."""


def _running() -> tuple[UserData, ...]:
    return tuple(make() for _, make in packs.declared("user_data").running)


async def holds_any(user_id: str) -> bool:
    """True when any running pack says so, asked in pack order."""
    for data in _running():
        if await data.holds_any(user_id):
            return True
    return False


def activity_sections(user_id: str) -> tuple[Awaitable[str], ...]:
    """Each running pack's ``<activity>`` section, in pack order, to await
    beside the block's own reads."""
    return tuple(data.activity(user_id) for data in _running())
