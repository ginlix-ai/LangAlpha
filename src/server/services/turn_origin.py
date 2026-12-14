"""Who started a turn, as the turn knows it (``harness.agent.wire.TurnOrigin``).

Computed once where the turn's context is built, from its request, and read
from there by the run line and by ``message_agent`` (``agent_messages.send``),
which names the threads an origin makes reachable and who the message is from.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING

from harness.agent.wire import TurnOrigin
from src.server.contracts.automation_keys import SAVED_FROM_THREAD_KEY

if TYPE_CHECKING:
    from src.server.models.chat import ChatRequest

logger = logging.getLogger(__name__)

#: What the run line adds to a hand-off whose dispatching thread is told when
#: the turn ends. It names ``message_agent``, so it is supplied only where
#: that tool is bound.
REPORTS_BACK_CLAUSE = (
    "That thread is told when this turn ends, unless your last step is a "
    "message_agent to it."
)

#: The ``configurable`` key a turn's origin reaches its tools under.
CONFIG_KEY = "turn_origin"


def message_agent_bound(*, own_data: bool) -> bool:
    """Whether the main agent of a turn is given ``message_agent``: not in a
    shared workspace, where other members write what steers this agent
    (``agent_runtime/part.py``)."""
    return own_data


def reports_back_wired(request: ChatRequest) -> bool:
    """Whether the thread that handed this turn off is told when it ends.

    The hand-off names its thread in ``origin_home_thread_id`` only when it
    reserved a report-back (``slot.wired`` in the dispatch), and the field is
    the server's own (``_SERVER_ONLY_FIELDS``), so no client can claim it.
    """
    origin = request.origin
    return bool(
        origin is not None
        and origin.type == "agent"
        and origin.id
        and request.origin_home_thread_id == origin.id
    )


async def read_saved_from_thread(request: ChatRequest, user_id: str) -> str | None:
    """The thread an automation's turn was saved from, for its run line; None
    for any other turn, and when the read fails, which drops only that clause."""
    from src.server.database import automation as auto_db

    origin = request.origin
    if origin is None or origin.type != "automation" or not origin.id:
        return None
    try:
        metadata = await auto_db.get_automation_metadata(origin.id, user_id)
    except Exception:
        logger.warning(
            "[TURN] saved-from thread read failed for automation %s",
            origin.id,
            exc_info=True,
        )
        return None
    saved_from = metadata.get(SAVED_FROM_THREAD_KEY)
    return saved_from if isinstance(saved_from, str) and saved_from else None


async def origin_thread_handles(
    request: ChatRequest, saved_from: str | None, user_id: str
) -> dict[str, str]:
    """The handles of the threads a turn's run line names: the one an
    agent sent it from, or the one its automation was saved from. Empty for
    none; one without a handle shows by its id.

    Only a thread ``user_id`` may see shows by its handle: a session states
    its own turn's origin, so the thread it names may be anyone's, and a
    handle's words come from its title."""
    origin = request.origin
    agent_thread = origin.id if origin is not None and origin.type == "agent" else None
    ids = [str(t) for t in (agent_thread, saved_from) if t]
    found = await asyncio.gather(*(_visible_handle(user_id, t) for t in ids))
    return {t: handle for t, handle in zip(ids, found) if handle}


async def _visible_handle(user_id: str, thread_id: str) -> str | None:
    """The handle of ``thread_id`` if ``user_id`` may see it; None when not,
    and when the read fails, which shows the thread by its id."""
    from src.server.services.thread_handles import resolve

    try:
        found = await resolve(user_id, thread_id)
    except Exception:
        logger.warning("[TURN] origin thread handle read failed", exc_info=True)
        return None
    return found.handle if found is not None else None


def turn_origin(
    request: ChatRequest,
    *,
    saved_from: str | None = None,
    own_data: bool = True,
    handles: dict[str, str] | None = None,
) -> TurnOrigin | None:
    """The origin of the turn ``request`` starts; None for a person's turn.
    ``saved_from`` is :func:`read_saved_from_thread`'s answer, ``handles``
    :func:`origin_thread_handles`'."""
    origin = request.origin
    if origin is None:
        return None
    agent = origin.type == "agent"
    automation = origin.type == "automation"
    handles = handles or {}
    return TurnOrigin(
        kind=origin.type,
        agent=origin.agent,
        thread_id=origin.id if agent else None,
        thread_handle=handles.get(str(origin.id)) if agent and origin.id else None,
        name=origin.name if automation else None,
        saved_from=saved_from if automation else None,
        saved_from_handle=handles.get(str(saved_from)) if automation and saved_from else None,
        reports_back=(
            REPORTS_BACK_CLAUSE
            if reports_back_wired(request) and message_agent_bound(own_data=own_data)
            else None
        ),
    )
