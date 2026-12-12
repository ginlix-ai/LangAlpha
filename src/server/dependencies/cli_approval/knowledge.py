"""Publishing to and unpublishing from an organization's or a team's
knowledge base."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from fastapi import Request

from src.server.database.drive.records import Space
from src.server.dependencies.cli_approval import core
from src.server.dependencies.cli_approval.core import Ask, _ask
from src.server.dependencies.principal import CliCall, Principal
from src.server.models.knowledge import PublishIn

#: An entry's publishes, oldest first, as the route reads them (``to_change``).
Rows = list[dict[str, Any]]
Reread = Callable[[], Awaitable[Rows]]


def _read_then_reread(rows: Rows, reread: Reread) -> Reread:
    """The rows the route read, for the ask, then a read of them again each
    time after, for the check after the OK: an update or unpublish while the
    request is held moves the entry's count, and the OK given for the count
    it had does not carry over."""
    first = [rows]

    async def read() -> Rows:
        return first.pop() if first else await reread()

    return read


async def knowledge_publish(
    request: Request,
    principal: Principal,
    space: Space,
    body: PublishIn,
    *,
    source_kind: str,
    source_label: str | None,
    update: Rows | None,
    reread: Reread | None,
) -> None:
    """Before a computer's token publishes to a knowledge base, which every
    member of its organization or team then reads, once the route found
    nothing that would refuse it. ``source_kind`` comes from the route, since
    an update from the stored source sends none in its body; ``source_label``
    is the Drive path or the thread's title the app shows; ``update`` holds
    the publishes of the entry an update changes, whose publish count it
    acts on, and ``reread`` reads them again for the check after the OK, so
    a publish of it while the request waits needs a new OK. The route has
    refused a thread of a shared workspace first (``refuse_shared``)."""
    entry = _read_then_reread(update, reread) if update and reread else None

    async def build(call: CliCall | None) -> Ask:
        row = (await entry())[-1] if entry is not None else None
        return _ask(
            "knowledge_publish",
            path={"space": space.space_id},
            body=body,
            target={"id": space.space_id, "name": space.name, "folder": space.folder},
            details={
                "scope": space.kind,
                "source_kind": source_kind,
                "source": source_label,
                "title": body.title,
                "update_of": row["root_entry_id"] if row else None,
                "update_title": row["title"] if row else None,
            },
            acts_on={"seq": row["seq"]} if row else None,
            waiting="approve publishing to the knowledge base",
            declined="publishing to the knowledge base",
        )

    await core.gate(request, principal, build)


async def knowledge_unpublish(
    request: Request,
    principal: Principal,
    space: Space,
    rows: Rows,
    reread: Reread,
) -> None:
    """Before a computer's token unpublishes an entry it may change, which
    takes it from every member's knowledge base. ``rows`` are its publishes
    as the route read them, and ``reread`` reads them again for the check
    after the OK, so an update while the request waits needs a new OK."""
    entry = _read_then_reread(rows, reread)

    async def build(call: CliCall | None) -> Ask:
        row = (await entry())[-1]
        root = str(row["root_entry_id"])
        return _ask(
            "knowledge_unpublish",
            path={"space": space.space_id, "root": root},
            target={"id": root, "name": row["title"]},
            details={"scope": space.kind, "name": space.name, "folder": space.folder},
            acts_on={"seq": row["seq"]},
            waiting="approve unpublishing this knowledge base entry",
            declined="unpublishing this knowledge base entry",
        )

    await core.gate(request, principal, build)
