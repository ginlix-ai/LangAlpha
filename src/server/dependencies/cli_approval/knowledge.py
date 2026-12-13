"""Publishing to and unpublishing from an organization's or a team's
knowledge base."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from fastapi import Request

from src.server.database.drive.records import Space
from src.server.dependencies.cli_approval import core
from src.server.dependencies.cli_approval.core import Ask, _ask
from src.server.dependencies.principal import CliCall, Principal
from src.server.models.knowledge import PublishIn

#: An entry's publishes, oldest first, as the route reads them (``to_change``).
Rows = list[dict[str, Any]]


@dataclass(frozen=True)
class Checked[S]:
    """What a route read and checked before it asks, and acts on: the
    knowledge base as the caller reaches it, the publishes of the entry an
    update or an unpublish changes, and a publish's source with how the app
    shows it. ``source_space_id`` is the Drive space the source resolved to:
    its ref may be a team's folder name, which another team can come to hold."""

    space: Space
    rows: Rows | None = None
    source: S | None = None
    source_kind: str | None = None
    source_label: str | None = None
    source_space_id: str | None = None


async def _gate[S](
    request: Request,
    principal: Principal,
    checked: Checked[S],
    check: Callable[[], Awaitable[Checked[S]]],
    ask: Callable[[Checked[S]], Ask],
) -> Checked[S]:
    """``core.gate`` asking about ``checked``, the route's own checks, and
    running ``check`` again for the build after the OK; returns what the
    route then acts on. The OK may come long after the checks: the caller
    may have left the team, lost a manager's say over the entry, the entry
    been published again (its ``seq``), or the path an update names come to
    name another entry, and the OK does not carry over."""
    unread = [checked]
    last = [checked]

    async def build(call: CliCall | None) -> Ask:
        last[0] = unread.pop() if unread else await check()
        return ask(last[0])

    await core.gate(request, principal, build)
    return last[0]


async def knowledge_publish[S](
    request: Request,
    principal: Principal,
    body: PublishIn,
    checked: Checked[S],
    check: Callable[[], Awaitable[Checked[S]]],
) -> Checked[S]:
    """Before a computer's token publishes to a knowledge base, which every
    member of its organization or team then reads, once the route found
    nothing that would refuse it (``checked``, its ``rows`` those of the
    entry an update changes, whose publish count it acts on). ``source_kind``
    comes from the route, since an update from the stored source sends none
    in its body; ``source_label`` is the Drive path or the thread's title the
    app shows. The route has refused a thread of a shared workspace first
    (``refuse_shared``)."""

    def ask(now: Checked[S]) -> Ask:
        space = now.space
        row = now.rows[-1] if now.rows else None
        acts_on: dict[str, Any] = {}
        if row:
            # The entry, not only its count: a path names another entry once
            # one at it is unpublished and another published there.
            acts_on |= {"root": row["root_entry_id"], "seq": row["seq"]}
        if now.source_space_id:
            # The space, not the name the body gives it: a team's folder name
            # moves to another team once it is renamed.
            acts_on["source_space"] = now.source_space_id
        return _ask(
            "knowledge_publish",
            path={"space": space.space_id},
            body=body,
            target={"id": space.space_id, "name": space.name, "folder": space.folder},
            details={
                "scope": space.kind,
                "source_kind": now.source_kind,
                "source": now.source_label,
                "title": body.title,
                "update_of": row["root_entry_id"] if row else None,
                "update_title": row["title"] if row else None,
            },
            acts_on=acts_on or None,
            waiting="approve publishing to the knowledge base",
            declined="publishing to the knowledge base",
        )

    return await _gate(request, principal, checked, check, ask)


async def knowledge_unpublish[S](
    request: Request,
    principal: Principal,
    checked: Checked[S],
    check: Callable[[], Awaitable[Checked[S]]],
) -> Checked[S]:
    """Before a computer's token unpublishes an entry it may change, which
    takes it from every member's knowledge base. ``checked.rows`` are its
    publishes as the route read them."""

    def ask(now: Checked[S]) -> Ask:
        space = now.space
        assert now.rows
        row = now.rows[-1]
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

    return await _gate(request, principal, checked, check, ask)
