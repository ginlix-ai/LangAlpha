"""Who may do what with the catalog, in one place.

A member of an organization with ``org_library`` on is in the catalog;
anyone else is answered 404, as for a route that does not exist. Org admins
come from the account's org role (contract 6), team admins from its teams.
Maintainers are rows of the item. A write reads the account fresh
(``recheck``) and checks maintainership again inside its transaction, so a
right lost while a computer's request waited for the user's OK is not used.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from src.server.database import org_catalog as db
from src.server.services.features import Member, org_member
from src.server.services.org_catalog.errors import CatalogRefusal, not_found
from src.server.services.policy import ORG_LIBRARY_PUBLISH

FEATURE = "org_library"
#: The rule's own act names the knowledge base, which it also gates.
PUBLISH_ACT = "Publishing a skill to the organization"


@dataclass(frozen=True)
class Viewer:
    """A member of an organization in the catalog, as the request read them."""

    user_id: str
    member: Member

    @property
    def org_id(self) -> str:
        return self.member.org.id

    @property
    def admin(self) -> bool:
        return self.member.org.admin

    @property
    def team_ids(self) -> frozenset[str]:
        return self.member.account.team_ids

    @property
    def team_names(self) -> dict[str, str]:
        return {t.id: t.name for t in self.member.account.teams}

    @property
    def admin_team_ids(self) -> frozenset[str]:
        return frozenset(t.id for t in self.member.account.teams if t.role == "admin")

    @property
    def deploy_team_ids(self) -> frozenset[str]:
        """The teams this viewer may put in or take out of an audience. An
        org admin may name only the teams their account lists: langalpha
        has no list of the organization's teams."""
        return self.team_ids if self.admin else self.admin_team_ids

    @property
    def deployer(self) -> bool:
        return self.admin or bool(self.admin_team_ids)

    @property
    def can_create(self) -> bool:
        return self.member.policy.allows(ORG_LIBRARY_PUBLISH)

    def require_create(self) -> None:
        self.member.policy.require(ORG_LIBRARY_PUBLISH, PUBLISH_ACT)


async def viewer_for(user_id: str, *, recheck: bool = False) -> Viewer:
    """The caller in the catalog; 404 when they are not in it, 503 while
    their account cannot be read."""
    member = await org_member(user_id, FEATURE, recheck=recheck)
    if member is None:
        raise not_found()
    return Viewer(user_id, member)


async def roles(user_id: str) -> frozenset[str]:
    """The roles a user holds over the catalog, as the ``org_catalog``
    audience source answers them (``src.server.builtin.org``):
    ``org_admin``, ``team_admin``, ``catalog_maintainer`` (of at least one
    item). Empty outside the catalog. A failed read raises, and the source's
    caller takes it as unknown, which withholds what the roles would give."""
    try:
        viewer = await viewer_for(user_id)
    except CatalogRefusal as refusal:
        if refusal.status != 404:
            raise
        return frozenset()
    held = set()
    if viewer.admin:
        held.add("org_admin")
    if viewer.admin_team_ids:
        held.add("team_admin")
    if await db.maintains_any(user_id, viewer.org_id):
        held.add("catalog_maintainer")
    return frozenset(held)


# Each rule below reads an item as ``database.org_catalog`` reads one for the
# viewer: ``maintainer`` says whether they maintain it.


def may_maintain(viewer: Viewer, item: Mapping[str, Any]) -> bool:
    """Publish a version, make one live, discard the draft, unpublish,
    manage maintainers and ask for an audience; and see the draft."""
    return bool(item["maintainer"]) or viewer.admin


def may_read_version(viewer: Viewer, item: Mapping[str, Any], version: Mapping[str, Any]) -> bool:
    """A version that has never been live (the draft, or one discarded or
    passed over) is its maintainers' alone; ``version`` is a row of
    ``database.org_catalog.list_versions``."""
    return version["went_live_at"] is not None or may_maintain(viewer, item)


def require_maintain(viewer: Viewer, item: Mapping[str, Any]) -> None:
    if not may_maintain(viewer, item):
        raise CatalogRefusal(403, "not_maintainer", "Only this item's maintainers can do that.")


def may_see(viewer: Viewer, item: Mapping[str, Any]) -> bool:
    """Every member sees what is live; maintainers and deployers also see
    what is not (the waiting list)."""
    return item["live_version"] is not None or bool(item["maintainer"]) or viewer.deployer


def waiting(item: Mapping[str, Any]) -> bool:
    empty = not item["audience_org"] and not item["audience_team_ids"]
    return (item["last_version"] > 0 and empty) or bool(item.get("open_request"))


def require_audience_change(
    viewer: Viewer,
    before: tuple[bool, frozenset[str]],
    after: tuple[bool, frozenset[str]],
) -> None:
    """Refuse unless the viewer may move the audience from ``before`` to
    ``after`` (each ``(org, team_ids)``). An org admin may set anything; a
    team admin may add or remove only teams they admin and leaves the whole
    organization and other teams as they are."""
    if not viewer.deployer:
        raise CatalogRefusal(403, "not_deployer", "Only an organization or team admin can deploy.")
    (org_before, teams_before), (org_after, teams_after) = before, after
    if viewer.admin:
        if unknown := (teams_after - teams_before) - viewer.team_ids:
            raise CatalogRefusal(
                400, "unknown_team", "You can add only teams you belong to.",
                team_ids=sorted(unknown),
            )
        return
    if org_after != org_before:
        raise CatalogRefusal(
            403, "not_org_admin", "Only an organization admin can deploy to the whole organization."
        )
    if outside := (teams_before ^ teams_after) - viewer.admin_team_ids:
        raise CatalogRefusal(
            403, "not_team_admin", "You can deploy only to teams you admin.",
            team_ids=sorted(outside),
        )


def may_dismiss(viewer: Viewer, request: Mapping[str, Any]) -> bool:
    """An org admin dismisses any request; a team admin one for teams alone
    that names a team they admin. A request for the whole organization is
    an org admin's, whatever teams it also names."""
    if viewer.admin:
        return True
    return not request["org"] and bool(set(request["team_ids"]) & viewer.admin_team_ids)
