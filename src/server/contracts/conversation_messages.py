"""A message a bot posted in its own conversation, as the server records it.

The ``send_message`` call is the record: its ``text`` argument is the message,
and the tool's result carries an artifact of type ``CONVERSATION_MESSAGE``
when it posted there (``src/tools/messaging/conversation.py``). A send to a
chat app, or one the tool refused, carries none. The app reads the same two things
(``conversationMessage.ts``), so a reader here that takes a turn's posted
messages agrees with what the chat shows as the bot's reply.
"""

from __future__ import annotations

from typing import Any

#: The tool a bot posts with.
MESSAGE_TOOL = "send_message"

#: The artifact type of a message posted in the conversation.
CONVERSATION_MESSAGE = "conversation_message"


def marks_post(artifact: Any) -> bool:
    """Whether a ``send_message`` result's ``artifact`` says it posted in the
    conversation. The tool sets it only for a send with text and no target
    that it took, so the result alone answers this, as the live stream,
    which holds no call's arguments beside its result, needs."""
    return isinstance(artifact, dict) and artifact.get("type") == CONVERSATION_MESSAGE
