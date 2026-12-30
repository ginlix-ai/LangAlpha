"""Usage of the model calls a thread has made for it outside any turn: a
compaction, its title, a suggested message, a bot's notes.

No run is open to hold such a call, so it lands on a usage row of its own,
marked ``between_turns`` with what it was for (``persist_between_turns``).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, NamedTuple

if TYPE_CHECKING:
    from src.utils.tracking.per_call_token_tracker import PerCallTokenTracker

logger = logging.getLogger(__name__)

#: Whose replies a call beside them is charged with. Beside a reply on an
#: account of the user's own it is recorded and charged nothing, whichever
#: credential it ran on: they were never told of a charge.
_CHARGED = frozenset({"credits", "server_key"})


def charged_beside(reply_payer: str | None) -> bool:
    """Whether a call is charged beside a reply ``reply_payer`` paid for."""
    return reply_payer in _CHARGED


class BetweenTurns(NamedTuple):
    """What a call outside any turn is for."""

    thread_id: str
    #: Its mark on the usage row, which readers group by.
    verb: str
    #: Who paid for the reply it goes with (``Payer``). None, for one nobody
    #: could tell, charges nothing.
    reply_payer: str | None


@asynccontextmanager
async def tracked_calls(
    thread_id: str, write: Callable[[list, str], Coroutine[Any, Any, None]]
) -> AsyncIterator[PerCallTokenTracker]:
    """Hand the model calls made inside to ``write`` once they end, with how
    the work ended (a usage row's ``status``). They find the token tracker a
    turn gets on the runnable config around them. Yields the tracker, whose
    records the caller may read as the calls end."""
    from langchain_core.callbacks import BaseCallbackManager
    from langchain_core.runnables.config import var_child_runnable_config

    from src.server.services.runs.coordinator import protected_finalize
    from src.utils.tracking import TokenTrackingManager

    tracker = TokenTrackingManager.initialize_tracking(thread_id=thread_id)
    ambient = var_child_runnable_config.get() or {}
    callbacks = ambient.get("callbacks")
    if isinstance(callbacks, BaseCallbackManager):
        callbacks = callbacks.copy()
        callbacks.add_handler(tracker)
    else:
        callbacks = [*(callbacks or ()), tracker]
    token = var_child_runnable_config.set({**ambient, "callbacks": callbacks})
    status = "error"
    try:
        yield tracker
        status = "completed"
    except asyncio.CancelledError:
        status = "cancelled"
        raise
    finally:
        var_child_runnable_config.reset(token)
        if records := tracker.get_per_call_records():
            # A Stop landing here still owes the calls that answered.
            await protected_finalize(write(records, status), f"usage-{thread_id}")


async def write_calls(
    *,
    thread_id: str,
    workspace_id: str,
    recorded_as: str,
    verb: str,
    records: list,
    status: str,
    charged: bool = True,
    traced: bool = True,
) -> None:
    """The usage row of ``records``, on the account ``recorded_as``. A row
    that cannot be written is logged: the work it is for stands."""
    from src.server.services.persistence.usage import persist_between_turns

    if not await persist_between_turns(
        thread_id=thread_id,
        workspace_id=workspace_id,
        user_id=recorded_as,
        verb=verb,
        records=records,
        status=status,
        charged=charged,
        traced=traced,
        # The calls' own billing types, for when pricing fails and the row
        # falls back to the hint, as a turn's falls back to its key's.
        is_byok=not any(r.get("billing_type", "platform") == "platform" for r in records),
    ):
        logger.error(
            "[usage] %s row not written for thread_id=%s; %d record(s) are unrecoverable",
            verb, thread_id, len(records),
        )


@asynccontextmanager
async def recorded(use: BetweenTurns, user_id: str, *, traced: bool) -> AsyncIterator[None]:
    """Record the model calls made inside as ``use``, under the account the
    thread's turns are recorded as. A failure to costs the work nothing."""

    async def write(records: list, status: str) -> None:
        from src.server.services.shared_workspaces.turn import TurnIdentity
        from src.server.services.thread_agent import thread_route

        try:
            row, route = await thread_route(use.thread_id, user_id)
            identity = await TurnIdentity.of(user_id, route.owner_id)
            await write_calls(
                thread_id=use.thread_id,
                workspace_id=str(row["workspace_id"]),
                recorded_as=identity.recorded_as,
                verb=use.verb,
                records=records,
                status=status,
                charged=charged_beside(use.reply_payer),
                traced=traced,
            )
        except Exception:
            # The thread was deleted meanwhile, say.
            logger.warning("[usage] %s not recorded for thread_id=%s", use.verb, use.thread_id, exc_info=True)

    async with tracked_calls(use.thread_id, write):
        yield
