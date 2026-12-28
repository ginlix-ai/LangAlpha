"""The catalog skills that reach a member, and the rule they bring: each takes
its name from the member's own skills, account and workspace tier alike.

The skill bundle (``user_skills.materialize``), the workspace reconciler and
the skills listing each read one :class:`CatalogDelivery` and ask it, so the
rule is written once."""

from __future__ import annotations

import logging
from collections.abc import Iterable
from dataclasses import dataclass
from functools import cached_property
from typing import Any

from src.server.database import org_catalog as db
from src.server.services.account import AccountUnknown
from src.server.services.features import org_member
from src.server.services.org_catalog.rights import FEATURE

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CatalogDelivery:
    """The catalog skills that reach one member, one row per name.

    A row carries what the bundle reads off a user-tier row (``name``,
    ``description``, ``content_hash``, the archive, ``workspace_id`` None: a
    catalog skill rides the user tier) plus the item and version delivered.
    No archive bytes: a view reads those on a miss.
    """

    rows: tuple[dict[str, Any], ...] = ()
    #: False while the account cannot be read, which says nothing about what
    #: the organization has.
    known: bool = True

    @cached_property
    def names(self) -> frozenset[str]:
        return frozenset(r["name"] for r in self.rows)

    def get(self, name: str) -> dict[str, Any] | None:
        return next((r for r in self.rows if r["name"] == name), None)

    def may_hold(self, name: str) -> bool:
        """Whether ``name`` could be a catalog skill's: asked before dropping
        what the user chose for it, which nothing brings back."""
        return not self.known or name in self.names

    def take(
        self, own: Iterable[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Split the member's ``own`` rows into those kept and those whose
        name a catalog skill takes, each in the order given."""
        kept: list[dict[str, Any]] = []
        shadowed: list[dict[str, Any]] = []
        for r in own:
            (shadowed if r["name"] in self.names else kept).append(r)
        return kept, shadowed


NO_CATALOG = CatalogDelivery()


async def catalog_delivery(user_id: str) -> CatalogDelivery:
    """The catalog skills that reach ``user_id``. Empty outside the catalog,
    and while the account cannot be read: a turn then goes without the
    organization's skills rather than fail."""
    try:
        member = await org_member(user_id, FEATURE)
    except AccountUnknown:
        logger.warning("[org_catalog] account unknown; no catalog skills this turn (user=%s)", user_id)
        return CatalogDelivery(known=False)
    if member is None:
        return NO_CATALOG
    rows = await db.delivered_versions(
        member.org.id, user_id, member.account.team_ids, admin=member.org.admin
    )
    return CatalogDelivery(
        tuple(
            {
                "name": r["name"],
                "description": r["description"],
                "content_hash": r["content_hash"],
                "archive_key": r["archive_key"],
                "archive_bytes": r["archive_bytes"],
                "file_count": r["file_count"],
                "workspace_id": None,
                "catalog_item_id": r["catalog_item_id"],
                "catalog_version": r["catalog_version"],
                "catalog_draft": r["catalog_draft"],
            }
            for r in rows
        )
    )

