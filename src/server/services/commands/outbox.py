"""What a handed-off command's job left in its outbox, as its finalize stores it.

Code on the computer publishes by writing lines to its job's outbox, since it
has no way to the server of its own. For a command handed off past its call,
the watcher's settle reads them when the job ends and hands them to the one
running pack that takes them (``ServerPart.command_outbox``), which checks
them and returns what the finalize stores with the command's end, in its
transaction, so only the finalize that wins stores it, once. With no pack
taking them nothing is stored, and the command ends as one that published
nothing.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from typing import TYPE_CHECKING, Any, Protocol

import src.packs as packs

if TYPE_CHECKING:
    from harness.core.sandbox.jobs.protocol import Outbox

#: Stores a staged outbox on the finalize's connection, inside a savepoint of
#: its own; raises when it cannot.
OutboxStore = Callable[[Any], Awaitable[None]]


class StagedOutbox(Protocol):
    """One job's outbox, checked and not yet stored.

    ``report`` is the row's ``outbox_report`` once stored, which the
    command's notice carries; ``entries`` the row's ``outbox_layers``, which
    its caption draws. ``unsaved_report`` replaces the report, with no
    entries, when the store fails, and ``label`` names what was stored in the
    log line that says so.
    """

    @property
    def report(self) -> str | None: ...

    @property
    def entries(self) -> Sequence[Any] | None: ...

    @property
    def unsaved_report(self) -> str | None: ...

    @property
    def label(self) -> str: ...

    async def prepare(self) -> OutboxStore | None:
        """Work done before the finalize's transaction opens, since it can
        take a while; the store to run inside it, None for nothing to store."""

    def emit(self) -> None:
        """Tell the live stream what was stored; only after the commit."""


class CommandOutboxTaker(Protocol):
    async def stage(self, outbox: Outbox, workspace_id: str | None) -> StagedOutbox | None:
        """Check what the job left for the workspace it ran for; None when it
        left nothing. Never raises: the job has ended either way, so what went
        wrong goes in the report."""


def _taker() -> CommandOutboxTaker | None:
    # ``load_packs`` refuses a second taker.
    for _, make in packs.declared("command_outbox").running:
        return make()
    return None


async def stage(outbox: Outbox, workspace_id: str | None) -> StagedOutbox | None:
    """What the finalize stores of a job's outbox; None when no running pack
    takes it or the job left nothing."""
    taker = _taker()
    if taker is None:
        return None
    return await taker.stage(outbox, workspace_id)
