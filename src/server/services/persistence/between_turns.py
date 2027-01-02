"""Usage of the model calls a thread has made for it outside any turn: a
compaction, its title, a suggested message, a bot's notes, a wakeup's check.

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
    from src.utils.tracking.tool_usage import ToolUsageTracker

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
    thread_id: str,
    write: Callable[[list, str], Coroutine[Any, Any, None]],
    *,
    tools: ToolUsageTracker | None = None,
) -> AsyncIterator[PerCallTokenTracker]:
    """Hand the model calls made inside to ``write`` once they end, with how
    the work ended (a usage row's ``status``). They find the token tracker a
    turn gets on the runnable config around them. Yields the tracker, whose
    records the caller may read as the calls end. With ``tools`` the web calls
    made inside are counted on it, and alone are enough to write."""
    from langchain_core.callbacks import BaseCallbackManager
    from langchain_core.runnables.config import var_child_runnable_config

    from src.server.services.runs.coordinator import protected_finalize
    from src.utils.tracking.per_call_token_tracker import PerCallTokenTracker
    from src.utils.tracking.tool_usage import get_tool_tracker, set_tool_tracker

    tracker = PerCallTokenTracker()
    ambient = var_child_runnable_config.get() or {}
    callbacks = ambient.get("callbacks")
    if isinstance(callbacks, BaseCallbackManager):
        callbacks = callbacks.copy()
        callbacks.add_handler(tracker)
    else:
        callbacks = [*(callbacks or ()), tracker]
    token = var_child_runnable_config.set({**ambient, "callbacks": callbacks})
    outer_tools = get_tool_tracker()
    if tools is not None:
        set_tool_tracker(tools)
    status = "error"
    try:
        yield tracker
        status = "completed"
    except asyncio.CancelledError:
        status = "cancelled"
        raise
    finally:
        var_child_runnable_config.reset(token)
        if tools is not None:
            set_tool_tracker(outer_tools)
        records = tracker.get_per_call_records()
        if records or (tools is not None and tools.usage):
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
    tool_usage: dict[str, int] | None = None,
    charged: bool = True,
    traced: bool = True,
) -> None:
    """The usage row of ``records`` and the web calls in ``tool_usage``, on
    the account ``recorded_as``. A row that cannot be written is logged: the
    work it is for stands."""
    from src.server.services.persistence.usage import persist_between_turns

    if not await persist_between_turns(
        thread_id=thread_id,
        workspace_id=workspace_id,
        user_id=recorded_as,
        verb=verb,
        records=records,
        tool_usage=tool_usage,
        status=status,
        charged=charged,
        traced=traced,
        # The calls' own billing types, for when pricing fails and the row
        # falls back to the hint, as a turn's falls back to its key's.
        is_byok=bool(records) and not any(r.get("billing_type", "platform") == "platform" for r in records),
    ):
        logger.error(
            "[usage] %s row not written for thread_id=%s; %d record(s) are unrecoverable",
            verb, thread_id, len(records),
        )


async def _write_for_sender(thread_id: str, user_id: str, *, verb: str, **row: Any) -> None:
    """``write_calls`` on the account the thread's turns by ``user_id`` are
    recorded as. A failure to costs the work nothing."""
    from src.server.services.shared_workspaces.turn import TurnIdentity
    from src.server.services.thread_agent import thread_route

    try:
        meta, route = await thread_route(thread_id, user_id)
        identity = await TurnIdentity.of(user_id, route.owner_id)
        await write_calls(
            thread_id=thread_id, workspace_id=str(meta["workspace_id"]), recorded_as=identity.recorded_as,
            verb=verb, **row,
        )
    except Exception:
        # The thread was deleted meanwhile, say.
        logger.warning("[usage] %s not recorded for thread_id=%s", verb, thread_id, exc_info=True)


@asynccontextmanager
async def charged(thread_id: str, user_id: str, *, verb: str) -> AsyncIterator[None]:
    """Charge the model calls and the web calls made inside as a turn's are,
    on one row marked ``verb``: a call on the user's own key costs no credits,
    a web call does. Work that fails or is cut off still owes what it used."""
    from src.utils.tracking.tool_usage import ToolUsageTracker

    tools = ToolUsageTracker(thread_id)

    async def write(records: list, status: str) -> None:
        await _write_for_sender(
            thread_id, user_id, verb=verb, records=records, tool_usage=tools.get_summary(),
            status=status, traced=False,
        )

    async with tracked_calls(thread_id, write, tools=tools):
        yield


@asynccontextmanager
async def recorded(use: BetweenTurns, user_id: str, *, traced: bool) -> AsyncIterator[None]:
    """Record the model calls made inside as ``use``, charged only beside a
    reply that was (``charged_beside``)."""

    async def write(records: list, status: str) -> None:
        await _write_for_sender(
            use.thread_id, user_id, verb=use.verb, records=records, status=status,
            charged=charged_beside(use.reply_payer), traced=traced,
        )

    async with tracked_calls(use.thread_id, write):
        yield
