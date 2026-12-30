"""What persistent reasoning asks of a Responses request.

OpenAI's persistent mode answers with item types of its own beside the usual
ones: ``reasoning_deadline`` (the deadline the run works against),
``current_time_reminder`` (the time, stated to the model) and the hosted
clock's ``clock_call`` / ``clock_call_output``. The API refuses the next request
of a persistent thread that leaves them out, and refuses a request that is no
longer persistent while they are still in it.

langchain-openai keeps them on the message and sends them back in place. The
hook here does what only the request can know: a persistent call on the hosted
route gets the hosted clock tool, which the API requires beside the mode, and a
call that is not persistent goes out without these items.
"""

from __future__ import annotations

import functools
import logging
from typing import Any

logger = logging.getLogger(__name__)

PERSISTENT_ITEM_TYPES = frozenset(
    {"reasoning_deadline", "current_time_reminder", "clock_call", "clock_call_output"}
)

HOSTED_CLOCK = {"type": "clock"}


def is_persistent_item(block: Any) -> bool:
    return isinstance(block, dict) and block.get("type") in PERSISTENT_ITEM_TYPES


def is_hosted_persistent(payload: dict) -> bool:
    """Whether a Responses payload asks for the hosted persistent mode."""
    reasoning = payload.get("reasoning")
    experimental = reasoning.get("experimental") if isinstance(reasoning, dict) else None
    return isinstance(experimental, dict) and bool(experimental.get("persistent"))


def install() -> None:
    """Patch the request hook, once."""
    try:
        from langchain_openai.chat_models.base import BaseChatOpenAI
    except Exception as e:  # noqa: BLE001 - the SDK is optional at import time
        logger.warning(f"persistent items: langchain-openai unavailable: {e}")
        return

    payload_fn = BaseChatOpenAI._get_request_payload
    if not getattr(payload_fn, "_keeps_persistent_items", False):

        @functools.wraps(payload_fn)
        def _payload(self, input_, *, stop=None, **kwargs):
            payload = payload_fn(self, input_, stop=stop, **kwargs)
            items = payload.get("input")
            if not isinstance(items, list):
                return payload
            if is_hosted_persistent(payload):
                tools = list(payload.get("tools") or [])
                if not any(isinstance(t, dict) and t.get("type") == "clock" for t in tools):
                    payload["tools"] = [*tools, dict(HOSTED_CLOCK)]
            elif any(is_persistent_item(i) for i in items):
                payload["input"] = [i for i in items if not is_persistent_item(i)]
            return payload

        _payload._keeps_persistent_items = True
        BaseChatOpenAI._get_request_payload = _payload
