"""Viewers and a stand-in item transaction for the catalog tests.

The database layer is not under test here: ``FakeTx`` is what
``database.org_catalog.ItemWrite`` hands a service, recording what the
service asked it to do.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any

from src.server.services.account_contract import Account, Org, Team
from src.server.services.features import Member
from src.server.services.org_catalog.rights import Viewer
from src.server.services.policy import ORG_LIBRARY_PUBLISH, Policy

ORG = "org-a"
USER = "user-1"
ITEM = "99999999-2222-4333-8444-555555555555"


def viewer(
    *,
    admin: bool = False,
    teams: tuple[tuple[str, str], ...] = (),
    can_publish: bool = True,
    user_id: str = USER,
) -> Viewer:
    """A member of ``org-a``; ``teams`` are ``(id, role)`` pairs and the team's
    name is its id uppercased."""
    org = Org(ORG, "Acme", admin=admin)
    account = Account(org=org, teams=tuple(Team(t, t.upper(), role) for t, role in teams))
    denied = frozenset() if can_publish else frozenset({ORG_LIBRARY_PUBLISH})
    return Viewer(user_id, Member(account, org, Policy(denied=denied)))


def item(**overrides: Any) -> dict[str, Any]:
    """An item row as ``database.org_catalog`` reads one for a viewer."""
    row: dict[str, Any] = {
        "item_id": ITEM,
        "org_id": ORG,
        "kind": "skill",
        "name": "dcf",
        "live_version": None,
        "draft_version": None,
        "last_version": 0,
        "last_hash": None,
        "audience_org": False,
        "audience_team_ids": [],
        "audience_team_names": {},
        "open_request": False,
        "maintainer": False,
    }
    row.update(overrides)
    return row


class FakeTx:
    """An ``ItemWrite`` that keeps score instead of writing. ``item`` says
    whether the writer maintains it, as the held row does."""

    def __init__(
        self,
        row: dict[str, Any] | None = None,
        *,
        created: bool = False,
        next_version: int = 1,
    ) -> None:
        self.item = row if row is not None else item()
        self.created = created
        self.next_version = next_version
        self.conn = object()
        self.calls: list[tuple[str, Any]] = []

    @property
    def item_id(self) -> str:
        return self.item["item_id"]

    async def add_version(self, **kwargs: Any) -> int:
        self.calls.append(("add_version", kwargs))
        return self.next_version

    async def set_pointers(self, **kwargs: Any) -> None:
        self.calls.append(("set_pointers", kwargs))

    async def set_audience(self, **kwargs: Any) -> None:
        self.calls.append(("set_audience", kwargs))

    async def add_maintainer(self, user_id: str, added_by: str) -> bool:
        self.calls.append(("add_maintainer", (user_id, added_by)))
        if user_id == added_by:
            # Only a publisher adds themselves: they are the writer.
            self.item["maintainer"] = True
        return True

    async def remove_maintainer(self, user_id: str) -> bool:
        self.calls.append(("remove_maintainer", user_id))
        return True

    async def add_request(self, **kwargs: Any) -> str:
        self.calls.append(("add_request", kwargs))
        return "req-1"

    async def settle_request(self, request_id: str, by: str) -> bool:
        self.calls.append(("settle_request", (request_id, by)))
        return True

    async def settle_covered(self, by: str) -> list[str]:
        self.calls.append(("settle_covered", by))
        return []

    async def event(self, action: str, actor_id: str, *, version: int | None = None, detail=None):
        self.calls.append(("event", (action, actor_id, version, detail)))

    def named(self, name: str) -> list[Any]:
        """The arguments of each call of ``name``, in order."""
        return [args for call, args in self.calls if call == name]


def holding(tx: FakeTx | None):
    """A stand-in for ``write_item`` / ``write_item_by_name`` yielding ``tx``,
    with the arguments it was opened with kept on ``opened``."""
    opened: list[tuple[tuple, dict]] = []

    @asynccontextmanager
    async def write(*args, **kwargs):
        opened.append((args, kwargs))
        yield tx

    write.opened = opened  # type: ignore[attr-defined]
    return write
