"""Changing an item: held for the change, checked against the rows it
commits with, and recorded.

Every change goes through :func:`editing`, or :func:`locked` for the
console, which acts for the organization: the item's row stays locked for
the transaction, so the rights are checked against what the change commits
with. Each act :meth:`Edit.record` notes is written to the item's history in
that transaction, and sent to the organization's activity log once it
commits.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any, Literal

from src.server.database import org_catalog as db
from src.server.database.org_catalog import ItemWrite
from src.server.services import activity
from src.server.services.activity import Action
from src.server.services.org_catalog import rights
from src.server.services.org_catalog.errors import CatalogRefusal, not_found
from src.server.services.org_catalog.rights import Viewer

Need = Literal["maintain", "see"]


def stored(action: Action) -> str:
    """An act's name in the item's history: the activity log's, unprefixed
    (``moved`` is the migration's own)."""
    return action.removeprefix("catalog.")


class Edit:
    """One change to a held item: ``tx`` writes it, ``actor_id`` makes it."""

    def __init__(self, tx: ItemWrite, actor_id: str) -> None:
        self.tx = tx
        self.actor_id = actor_id
        # The history says only that a computer made it; the activity log
        # carries which one, as every row of a computer's request does.
        self._from_computer = bool(activity.request_origin(actor_id))
        self._acts: list[tuple[Action, int | None, dict[str, Any], dict[str, Any]]] = []

    @property
    def item(self) -> dict[str, Any]:
        return self.tx.item

    def record(
        self,
        action: Action,
        *,
        version: int | None = None,
        logged: Mapping[str, Any] | None = None,
        **detail: Any,
    ) -> None:
        """Note an act of this change. ``logged`` is the activity log's
        detail where the history's nests: the log keeps scalars and flat
        lists."""
        self._acts.append((action, version, detail, dict(detail if logged is None else logged)))

    async def _write(self) -> None:
        via = {"via": "computer"} if self._from_computer else {}
        for action, version, detail, _ in self._acts:
            await self.tx.event(
                stored(action), self.actor_id, version=version, detail={**detail, **via}
            )

    def _log(self) -> None:
        for action, version, _, logged in self._acts:
            logged = {**logged, "skill": self.item["name"]}
            if version is not None:
                logged["version"] = version
            activity.record(
                self.actor_id, action, resource=("catalog_item", self.tx.item_id), detail=logged
            )


@asynccontextmanager
async def held(
    write: AbstractAsyncContextManager[ItemWrite | None],
    actor_id: str,
    *,
    missing: Callable[[], None] | None = None,
) -> AsyncIterator[Edit]:
    """The item ``write`` holds, for a change by ``actor_id``; 404 when it
    holds none, after ``missing`` has had its say."""
    async with write as tx:
        if tx is None:
            if missing is not None:
                missing()
            raise not_found()
        edit = Edit(tx, actor_id)
        yield edit
        await edit._write()
    edit._log()


def require_unchanged(
    item: Mapping[str, Any], expected: Mapping[str, Any] | None, *, kind: str = "changed"
) -> None:
    """Refuse (409 ``kind``) when the held item no longer holds what the
    caller acted on: ``expected`` maps its columns to the values they had
    then, a list compared as a set. None expects nothing, as a caller that
    read nothing first."""
    if not expected:
        return

    def same(have: Any, want: Any) -> bool:
        if isinstance(want, (list, tuple, set, frozenset)):
            return set(have) == set(want)
        return have == want

    if not all(same(item[column], want) for column, want in expected.items()):
        raise CatalogRefusal(409, kind, "This skill changed since you looked.")


@asynccontextmanager
async def editing(
    viewer: Viewer,
    item_id: str,
    need: Need = "maintain",
    *,
    expected: Mapping[str, Any] | None = None,
    changed: str = "changed",
) -> AsyncIterator[Edit]:
    """Hold the item for the viewer's change. 404 when the organization has
    no such item or the viewer may not see it; then the right ``need``
    names: ``maintain``, or ``see`` for a change with a rule of its own (an
    audience, a request's dismissal); then that it still holds ``expected``
    (:func:`require_unchanged`, refused as ``changed``)."""
    write = db.write_item(item_id, viewer.org_id, user_id=viewer.user_id)
    async with held(write, viewer.user_id) as edit:
        if not rights.may_see(viewer, edit.item):
            raise not_found()
        if need == "maintain":
            rights.require_maintain(viewer, edit.item)
        require_unchanged(edit.item, expected, kind=changed)
        yield edit


def locked(org_id: str, item_id: str, actor_id: str) -> AbstractAsyncContextManager[Edit]:
    """Hold the organization's item for a change made in its name, which
    no viewer's rights decide (the console's)."""
    return held(db.write_item(item_id, org_id), actor_id)
