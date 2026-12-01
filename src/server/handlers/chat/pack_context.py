"""What the running packs read off a chat request for its turn.

A request can carry something only a pack understands, such as a selection
made on one of its views. Each running pack's ``ServerPart.chat_context``
reads it where the turn reads its other contexts, so a part that does not
hold is refused at the same point, and says what it adds: metadata on the
query row, a reminder on the user's message, and the environment of the
turn's sandbox jobs. With no pack running the request's fields still
validate and nothing reads them.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import src.packs as packs

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ChatTurnContext:
    """What one pack adds to a turn from its request.

    ``metadata`` is merged into the query row, which the chat reads back to
    show the message as it was sent; ``reminder`` is appended to the user's
    message; ``job_env`` reaches every Bash and ExecuteCode job of the turn,
    a subagent's included, and never the prompt.
    """

    metadata: Mapping[str, Any] = field(default_factory=dict)
    reminder: str | None = None
    job_env: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ChatContexts:
    """What the running packs add, merged: ``reminders`` holds one place per
    running pack that reads requests, in pack order, None where it has none."""

    metadata: dict[str, Any]
    reminders: tuple[str | None, ...]
    job_env: dict[str, str]


def read(request: Any) -> ChatContexts:
    """Asks the running packs in pack order; raises what a pack raises for a
    part of the request that does not hold."""
    named = dict(packs.declared("chat_context_keys").running)
    metadata: dict[str, Any] = {}
    reminders: list[str | None] = []
    job_env: dict[str, str] = {}
    for pack_name, read_context in packs.declared("chat_context").running:
        context = read_context(request)
        reminders.append(context.reminder if context is not None else None)
        if context is None:
            continue
        keys = frozenset(named.get(pack_name, ()))
        # A key the pack did not name could be another pack's, or the
        # server's own, so it is never written.
        for into, added in ((metadata, context.metadata), (job_env, context.job_env)):
            for key, value in added.items():
                if key in keys:
                    into[key] = value
                else:
                    logger.warning(
                        "Dropped the chat context key %r: the pack %r does not name it",
                        key,
                        pack_name,
                    )
    return ChatContexts(metadata=metadata, reminders=tuple(reminders), job_env=job_env)
