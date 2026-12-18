"""Changing the organization's skill catalog: publishing, making a version
live, unpublishing, discarding a draft, maintainers, audience requests and
who a skill reaches (``la admin catalog``)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from fastapi import Request
from pydantic import BaseModel

from src.server.dependencies.cli_approval import core
from src.server.dependencies.cli_approval.core import Ask, _ask
from src.server.dependencies.principal import CliCall, Principal
from src.server.services.org_catalog import rights
from src.server.services.org_catalog.changes import Change
from src.server.services.org_catalog.rights import Viewer


@dataclass(frozen=True)
class Approved:
    """The change the user approved, and the caller's rights as they stood
    once the OK was given, which the write runs under."""

    viewer: Viewer
    change: Change


def _query(request: Request) -> dict[str, Any]:
    params = request.query_params
    return {k: (v if len(v := params.getlist(k)) > 1 else v[0]) for k in params}


async def catalog_change(
    request: Request,
    principal: Principal,
    kind: str,
    plan: Callable[[Viewer], Awaitable[Change]],
    *,
    viewer: Viewer,
    body: BaseModel | None = None,
) -> Approved | None:
    """Before a computer's token changes the catalog, which changes what
    reaches the organization's members: ``plan`` reads the change as it
    stands for ``viewer`` and refuses what the write would, and runs again
    after the OK, with the rights read afresh, so a right lost while the
    request waited is not used; the OK holds only while the item still is
    what the dialog showed. The request is what its path, query and
    ``body`` say, beside the item's state and whatever else the change pins.
    None for any other caller, which is not asked and runs nothing here."""
    last: list[Approved] = []

    async def build(call: CliCall | None) -> Ask:
        now = await rights.viewer_for(principal.user_id, recheck=True) if last else viewer
        change = await plan(now)
        last[:] = [Approved(now, change)]

        async def details() -> dict[str, Any]:
            return (await change.describe()).model_dump(mode="json")

        return _ask(
            "catalog_change",
            kind=kind,
            path={k: str(v) for k, v in request.path_params.items()},
            query=_query(request),
            body=body,
            target={"id": change.item_id, "name": change.name},
            details=details,
            # Nested, so neither can stand in for the other's key. The
            # organization too: a new skill has no item yet, so an OK given
            # in one organization would otherwise publish in the next.
            acts_on={
                "org": now.org_id,
                "item": change.item_id,
                "expected": change.expected,
                "pinned": change.pinned,
            },
            waiting=f"approve {change.doing}",
            declined=change.doing,
        )

    await core.gate(request, principal, build)
    return last[0] if last else None
