"""Work a pack keeps waiting on something the server can take away.

A pack may hold work that hangs off a thread, a turn or a connection and that
nothing settles once that is gone. The server tells the running packs here
when it takes one away, at the point and in the transaction it does so, so a
rollback takes the pack's change with it. A pack that does not run is told
nothing.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Protocol

import src.packs as packs


class PendingWork(Protocol):
    """One pack's answers, a method per thing the server takes away.

    ``conn`` is the connection the server's own write runs on, inside its
    transaction.
    """

    async def thread_deleted(self, thread_id: str, *, conn: Any) -> None:
        """The thread is about to be deleted, under its mutation fence."""

    async def turns_cut(self, thread_id: str, from_turn: int, *, conn: Any) -> None:
        """An edit or regenerate is about to delete the turns from
        ``from_turn`` on, whose rows the pack can still read."""

    async def connection_changed(self, user_id: str, server: str, *, conn: Any) -> None:
        """The user's sign-in to ``server`` was replaced or given up, so the
        account behind it may be another."""

    async def approval_turned_on(
        self, user_id: str, modes: Sequence[str], *, server: str | None, conn: Any
    ) -> None:
        """Calls in ``modes`` at ``server`` (every server when None) now ask
        the user first, where they did not."""

    async def call_cut_off(self, user_id: str, message_id: str, tool_call_id: str) -> None:
        """A call left waiting on the user was answered as cancelled, so no
        answer will reach it."""

    async def awaits_app_answer(self, thread_id: str) -> bool:
        """Whether an answer to the thread's pending interrupt would decide
        something only the app may decide."""


def _running() -> tuple[PendingWork, ...]:
    return tuple(make() for _, make in packs.declared("pending_work").running)


async def thread_deleted(thread_id: str, *, conn: Any) -> None:
    for work in _running():
        await work.thread_deleted(thread_id, conn=conn)


async def turns_cut(thread_id: str, from_turn: int, *, conn: Any) -> None:
    for work in _running():
        await work.turns_cut(thread_id, from_turn, conn=conn)


async def connection_changed(user_id: str, server: str, *, conn: Any) -> None:
    for work in _running():
        await work.connection_changed(user_id, server, conn=conn)


async def approval_turned_on(
    user_id: str, modes: Sequence[str], *, server: str | None, conn: Any
) -> None:
    for work in _running():
        await work.approval_turned_on(user_id, modes, server=server, conn=conn)


async def call_cut_off(user_id: str, message_id: str, tool_call_id: str) -> None:
    for work in _running():
        await work.call_cut_off(user_id, message_id, tool_call_id)


async def awaits_app_answer(thread_id: str) -> bool:
    """True when any running pack says so."""
    for work in _running():
        if await work.awaits_app_answer(thread_id):
            return True
    return False
