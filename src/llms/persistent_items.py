"""Persistent reasoning's own Responses items, kept on the message and sent back.

OpenAI's persistent mode answers with item types of its own beside the usual
ones: ``reasoning_deadline`` (the deadline the run works against),
``current_time_reminder`` (the time, stated to the model) and the hosted
clock's ``clock_call`` / ``clock_call_output``. The API refuses the next request
of a persistent thread that leaves them out, and refuses a request that is no
longer persistent while they are still in it.

langchain-openai 1.8 drops an item type it does not know at every step: the
parse of a whole response, the parse of a stream's ``output_item.done``, and the
replay into ``input``. Each of those keeps a fixed list of types verbatim, so
the patches here hand it these items dressed as one of them (``compaction``,
which it copies field for field) with their real type on a side key, and put the
type back on what comes out. Order is langchain's own: each item sits in the
message content where it arrived and goes back out at the same place.

The request hook then does what only the request can know: a persistent call
on the hosted route gets the hosted clock tool, which the API requires beside
the mode, and a call that is not persistent goes out without these items.
"""

from __future__ import annotations

import functools
import logging
from typing import Any

from langchain_core.messages import AIMessage

logger = logging.getLogger(__name__)

PERSISTENT_ITEM_TYPES = frozenset(
    {"reasoning_deadline", "current_time_reminder", "clock_call", "clock_call_output"}
)

#: A type langchain-openai keeps verbatim on parse, stream and replay alike.
_CARRIER = "compaction"
#: Side key the real type rides on while dressed as the carrier.
_REAL_TYPE = "__persistent_item_type__"

HOSTED_CLOCK = {"type": "clock"}


def is_persistent_item(block: Any) -> bool:
    return isinstance(block, dict) and block.get("type") in PERSISTENT_ITEM_TYPES


def is_hosted_persistent(payload: dict) -> bool:
    """Whether a Responses payload asks for the hosted persistent mode."""
    reasoning = payload.get("reasoning")
    experimental = reasoning.get("experimental") if isinstance(reasoning, dict) else None
    return isinstance(experimental, dict) and bool(experimental.get("persistent"))


def carried(block: dict) -> dict:
    """``block`` dressed as a type langchain-openai replays field for field.
    The replay patch puts the real type back on the item sent."""
    return {**block, "type": _CARRIER, _REAL_TYPE: block["type"]}


def _dress_item(item: Any) -> Any:
    if getattr(item, "type", None) not in PERSISTENT_ITEM_TYPES:
        return item
    return item.model_copy(update={"type": _CARRIER, _REAL_TYPE: item.type})


def _undress_content(message: Any) -> None:
    content = getattr(message, "content", None)
    if not isinstance(content, list):
        return
    for block in content:
        if isinstance(block, dict) and _REAL_TYPE in block:
            block["type"] = block.pop(_REAL_TYPE)


def _dress_message(message: Any) -> Any:
    if not isinstance(message, AIMessage) or not isinstance(message.content, list):
        return message
    if not any(is_persistent_item(b) for b in message.content):
        return message
    content = [
        carried(b) if is_persistent_item(b) else b
        for b in message.content
    ]
    return message.model_copy(update={"content": content})


def install() -> None:
    """Patch the three langchain-openai steps and the request hook, once."""
    try:
        import langchain_openai.chat_models.base as base
        from langchain_openai.chat_models.base import BaseChatOpenAI
    except Exception as e:  # noqa: BLE001 - the SDK is optional at import time
        logger.warning(f"persistent items: langchain-openai unavailable: {e}")
        return

    parse = base._construct_lc_result_from_responses_api
    if not getattr(parse, "_keeps_persistent_items", False):

        @functools.wraps(parse)
        def _parse(response, *args, **kwargs):
            output = getattr(response, "output", None)
            if isinstance(output, list) and any(
                getattr(o, "type", None) in PERSISTENT_ITEM_TYPES for o in output
            ):
                response = response.model_copy(update={"output": [_dress_item(o) for o in output]})
            result = parse(response, *args, **kwargs)
            for generation in getattr(result, "generations", None) or ():
                _undress_content(generation.message)
            return result

        _parse._keeps_persistent_items = True
        base._construct_lc_result_from_responses_api = _parse

    chunk_fn = base._convert_responses_chunk_to_generation_chunk
    if not getattr(chunk_fn, "_keeps_persistent_items", False):

        @functools.wraps(chunk_fn)
        def _chunk(chunk, *args, **kwargs):
            item = getattr(chunk, "item", None)
            if (
                getattr(chunk, "type", None) == "response.output_item.done"
                and getattr(item, "type", None) in PERSISTENT_ITEM_TYPES
            ):
                chunk = chunk.model_copy(update={"item": _dress_item(item)})
            *indexes, generation = chunk_fn(chunk, *args, **kwargs)
            if generation is not None:
                _undress_content(generation.message)
            return (*indexes, generation)

        _chunk._keeps_persistent_items = True
        base._convert_responses_chunk_to_generation_chunk = _chunk

    replay = base._construct_responses_api_input
    if not getattr(replay, "_keeps_persistent_items", False):

        @functools.wraps(replay)
        def _replay(messages, *args, **kwargs):
            items = replay([_dress_message(m) for m in messages], *args, **kwargs)
            for item in items:
                if isinstance(item, dict) and _REAL_TYPE in item:
                    item["type"] = item.pop(_REAL_TYPE)
            return items

        _replay._keeps_persistent_items = True
        base._construct_responses_api_input = _replay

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
