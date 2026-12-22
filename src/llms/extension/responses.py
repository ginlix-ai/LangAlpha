"""ChatOpenAI for Responses endpoints that send raw reasoning or keep responses.

A provider in ``providers.json`` opts in to either half by itself:

``"raw_reasoning": true``
    The endpoint answers with the model's own reasoning
    (``response.reasoning_text.*``, a reasoning item's ``content``), as
    DeepSeek-compatible ones do. langchain-openai keeps it only when it does not
    stream. Here it is stored as it arrived and sent back the same way, since an
    endpoint may take an emptied item without complaint and answer without the
    context.

``"use_previous_response_id": true``
    The endpoint keeps responses, so a request may name the last one and send
    only what followed. The history held here stays the authority: the id is
    used only while it stands for exactly that history, and a request whose id
    the server no longer holds is sent again, once, in full. A model on the
    provider that cannot take the id sets the same key to false in its
    ``parameters``.

``use_previous_response_id`` relies on the endpoint storing responses, and
nothing here turns that on: ``store`` goes out as configured, and
``store: false`` turns the continuation off.

langchain-openai's own ``use_previous_response_id`` takes the newest
``resp_`` id in the history whatever wrote it and whatever changed since. After
a compaction, an edited message or a switch of model, the server would go on
from a conversation this side no longer has. So each stored reply is stamped
with a digest of the endpoint, the model and the whole history up to and
including it (:data:`CHAIN_KEY`), and the next request continues from the reply
only if its own history gives the same digest. The stamp lives on the message,
in the checkpoint, so whichever process takes the next turn can check it. The
digest reads the messages rather than the request built from them: building one
takes langchain-openai over 100 ms at 900 messages, which is the work a
continuation saves.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Iterator, Sequence
from contextlib import aclosing, closing
from typing import Any

from langchain_core.messages import AIMessage, BaseMessage
from openai.types.responses import ResponseReasoningSummaryTextDeltaEvent

from src.llms.content_utils import raw_reasoning_text
from src.llms.error_classification import is_missing_response
from src.llms.extension.responses_stream import ScopedResponsesStream
from src.llms.provider_compaction import is_compaction_request
from src.llms.reasoning_payload import EMPTY_REASONING_ITEM

logger = logging.getLogger(__name__)

#: ``response_metadata`` key of the digest a reply can be continued under.
CHAIN_KEY = "response_chain"

# Items paired by ``call_id``. Their own id only names the server's copy, and
# an API that finds the copy may insist on the reasoning item stored with it.
_CALL_ITEMS = frozenset({"function_call", "custom_tool_call"})

# A type langchain-openai replays field for field, and the side key an item's
# own type rides on while it goes through as one.
_CARRIER = "compaction"
_REAL_TYPE = "__carried_item_type__"


class ChatResponses(ScopedResponsesStream):
    """See the module docstring. Every request it sends in full carries its own
    history: no message or call is named by an id the server would have to look
    up, and reasoning goes only where the item holds it, encrypted or as text. A
    summary with neither is left out: it is not what the model thought, and an
    API reads its id as a reference to a response it may have dropped."""

    raw_reasoning: bool = False
    chain_responses: bool = False

    def _new_rescue(self):
        return _RawReasoning() if self.raw_reasoning else None

    def _get_request_payload(self, input_, *, stop=None, **kwargs):
        settings = {**self._default_params, **kwargs}
        if not self._use_responses_api(settings):
            return super()._get_request_payload(input_, stop=stop, **kwargs)
        messages = [_carry_raw(m) for m in self._convert_input(input_).to_messages()]
        # Upstream's stateless form, whatever is asked of the server: ``store``
        # is what selects it, so the real value goes back on afterwards.
        payload = super()._get_request_payload(messages, stop=stop, **{**kwargs, "store": False})
        if settings.get("store") is None:
            payload.pop("store", None)
        else:
            payload["store"] = settings["store"]
        payload["input"] = [_self_contained(item) for item in payload["input"]]
        return payload

    def _plan(self, messages: list[BaseMessage], kwargs: dict[str, Any]) -> tuple[list[tuple], Any]:
        """The requests to try in order, each ``(messages, kwargs, parent id)``,
        and the running digest of ``messages`` that :func:`_stamp` finishes with
        the reply. The digest is None for a response nothing may continue from."""
        attempts: list[tuple] = [(messages, kwargs, None)]
        settings = {**self._default_params, **kwargs}
        body = {**settings, **(settings.get("extra_body") or {})}
        if (
            not self.chain_responses
            or body.get("store") is False
            # The caller chose what the server is to read, nothing included.
            or not body.keys().isdisjoint(("previous_response_id", "conversation", "input"))
            or is_compaction_request(settings)
        ):
            return attempts, None
        # Where the SDK sends it, which an unset ``base_url`` leaves to the environment.
        endpoint = str(self.root_async_client.base_url)
        history = hashlib.sha256(json.dumps([endpoint, body.get("model")]).encode())
        # One past the newest reply, where what the server has not seen starts.
        new = next((i + 1 for i in reversed(range(len(messages))) if isinstance(messages[i], AIMessage)), 0)
        _hear(history, messages[:new])
        if 0 < new < len(messages):
            meta = messages[new - 1].response_metadata or {}
            parent = meta.get("id")
            if parent and meta.get(CHAIN_KEY) == history.hexdigest():
                attempts.insert(0, (messages[new:], {**kwargs, "previous_response_id": parent}, parent))
        _hear(history, messages[new:])
        return attempts, history

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        attempts, history = self._plan(messages, kwargs)
        for sent, settings, parent in attempts:
            try:
                result = super()._generate(sent, stop=stop, run_manager=run_manager, **settings)
            except Exception as e:
                if not _is_gone(e, parent):
                    raise
            else:
                _stamp(history, [result.generations[0].message])
                return result

    async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
        attempts, history = self._plan(messages, kwargs)
        for sent, settings, parent in attempts:
            try:
                result = await super()._agenerate(sent, stop=stop, run_manager=run_manager, **settings)
            except Exception as e:
                if not _is_gone(e, parent):
                    raise
            else:
                _stamp(history, [result.generations[0].message])
                return result

    def _stream(self, messages, stop=None, run_manager=None, **kwargs):
        attempts, history = self._plan(messages, kwargs)
        for sent, settings, parent in attempts:
            parts: list[Any] = []
            held: list[Any] = []
            with closing(super()._stream(sent, stop=stop, run_manager=run_manager, **settings)) as stream:
                try:
                    for chunk in stream:
                        parts.append(chunk.message)
                        if chunk.message.chunk_position == "last":
                            _stamp(history, parts)
                        held.append(chunk)
                        if parent is None or _says_something(chunk):
                            parent = None
                            yield from held
                            held.clear()
                except Exception as e:
                    if not _is_gone(e, parent):
                        raise
                    continue
            yield from held
            return

    async def _astream(self, messages, stop=None, run_manager=None, **kwargs):
        attempts, history = self._plan(messages, kwargs)
        for sent, settings, parent in attempts:
            parts: list[Any] = []
            held: list[Any] = []
            async with aclosing(super()._astream(sent, stop=stop, run_manager=run_manager, **settings)) as stream:
                try:
                    async for chunk in stream:
                        parts.append(chunk.message)
                        if chunk.message.chunk_position == "last":
                            _stamp(history, parts)
                        held.append(chunk)
                        if parent is None or _says_something(chunk):
                            parent = None
                            for ready in held:
                                yield ready
                            held.clear()
                except Exception as e:
                    if not _is_gone(e, parent):
                        raise
                    continue
            for ready in held:
                yield ready
            return


def _says_something(chunk: Any) -> bool:
    """Whether a chunk carries output, which is what rules out a second try. The
    ones before it carry only the new response's id, and are held until then so
    a refusal reported inside the stream leaves none of it in the reply."""
    return bool(chunk.message.content or chunk.message.tool_call_chunks)


def _is_gone(exc: Exception, parent: str | None) -> bool:
    """Whether the request failed for its parent response alone, which the
    whole history sent in its place cannot."""
    if parent is None or not is_missing_response(exc, parent):
        return False
    logger.info("The endpoint no longer holds the previous response; sending the full history")
    return True


def _stamp(history: Any, parts: list[Any]) -> None:
    """Mark a completed reply, given whole or as its chunks, as one the next
    request may continue from. A stream's mark rides on its last chunk."""
    if history is None:
        return
    reply = parts[0].__add__(parts[1:]) if len(parts) > 1 else parts[0]
    meta = reply.response_metadata
    if meta.get("id") and meta.get("status") == "completed":
        _hear(history, [reply])
        parts[-1].response_metadata[CHAIN_KEY] = history.hexdigest()


def _hear(history: Any, messages: Sequence[BaseMessage]) -> None:
    """Add what ``messages`` say to a running digest."""
    for m in messages:
        said = [
            # A stream's chunk names its type apart from the message it becomes.
            "ai" if isinstance(m, AIMessage) else m.type,
            getattr(m, "role", None) or m.additional_kwargs.get("__openai_role__"),
            m.response_metadata.get("id"),
            _as_said(m.content),
            getattr(m, "tool_calls", None),
            getattr(m, "tool_call_id", None),
        ]
        history.update(json.dumps(said, sort_keys=True, default=str).encode())


def _as_said(content: Any) -> list[Any]:
    """Message content without what this side adds for one request: the cache
    breakpoint, which moves to the newest message each time and turns its text
    into a block, and the placeholder reasoning a tool turn is padded with."""
    blocks = [content] if isinstance(content, str) else content
    return [
        {"type": "text", "text": b}
        if isinstance(b, str)
        else {k: v for k, v in b.items() if k != "prompt_cache_breakpoint"}
        for b in blocks
        if b and b != EMPTY_REASONING_ITEM
    ]


def _carry_raw(message: BaseMessage) -> BaseMessage:
    """``message`` with its raw reasoning dressed to survive upstream's
    stateless form, which keeps a reasoning item only for encrypted content.
    :func:`_self_contained` gives the item its own type back."""
    if not isinstance(message, AIMessage) or not isinstance(message.content, list):
        return message
    content = [
        {**b, "type": _CARRIER, _REAL_TYPE: b["type"]} if raw_reasoning_text(b) and not b.get("encrypted_content") else b
        for b in message.content
    ]
    return message.model_copy(update={"content": content})


def _self_contained(item: Any) -> Any:
    """An input item without what only the server that issued it, or only the
    merging of a stream, has a use for."""
    if not isinstance(item, dict):
        return item
    if _REAL_TYPE in item:
        item = {k: v for k, v in item.items() if k != _REAL_TYPE} | {"type": item[_REAL_TYPE]}
    if item.get("type") in _CALL_ITEMS:
        return {k: v for k, v in item.items() if k != "id"}
    if item.get("type") != "reasoning":
        return item
    item = {"summary": [], **item}
    if item.get("status") == "in_progress":
        # As the stream opened it. An item being sent back has finished.
        item["status"] = "completed"
    if isinstance(item.get("content"), list):
        item["content"] = [
            {k: v for k, v in part.items() if k != "index"} if isinstance(part, dict) else part
            for part in item["content"]
        ]
    return item


class _RawReasoning:
    """Keeps one stream's raw reasoning as the ``content`` it arrived as.

    A backend may stream an item's text as deltas, repeat it whole in the events
    that close the item, or send it only there, so each part, numbered by its
    ``content_index``, emits what it has not emitted yet. Text goes through
    upstream as the summary event it does understand, which leaves the block
    shape and the index bookkeeping upstream's, and is moved to ``content`` on
    the way out. It is placed at the indexes its item was given when it opened,
    so text arriving after the next item opened still lands on its own.
    """

    def __init__(self) -> None:
        self._at: dict[Any, Sequence[int]] = {}
        self._emitted: dict[tuple[Any, int], int] = {}

    def __call__(self, convert, event, *running, **kwargs):
        event_type = getattr(event, "type", None)
        item = getattr(event, "item", None)
        if event_type in ("response.output_item.added", "response.output_item.done"):
            if getattr(item, "type", None) != "reasoning":
                return convert(event, *running, **kwargs)
        elif event_type not in ("response.reasoning_text.delta", "response.reasoning_text.done"):
            return convert(event, *running, **kwargs)

        key = (item.id if item is not None else event.item_id) or event.output_index
        result = None
        if item is not None:
            bare = event.model_copy(update={"item": item.model_copy(update={"content": None})})
            running, result = self._place(convert, key, bare, running, kwargs)
        for part, text in self._unsent(key, event):
            delta = ResponseReasoningSummaryTextDeltaEvent.model_construct(
                type="response.reasoning_summary_text.delta",
                delta=text,
                item_id=event.item.id if item is not None else event.item_id,
                output_index=event.output_index,
                summary_index=part,
                sequence_number=event.sequence_number,
            )
            running, piece = self._place(convert, key, delta, running, kwargs)
            for block in piece.message.content:
                block["id"] = delta.item_id
                block["content"] = [{**p, "type": "reasoning_text"} for p in block.pop("summary")]
            result = piece if result is None else result + piece
        return (*running, result)

    def _place(self, convert, key, event, running, kwargs) -> tuple[Sequence[int], Any]:
        """Convert ``event`` on its own item's block, leaving the running
        indexes where they were unless it is what opens the item."""
        if key in self._at:
            return running, convert(event, *self._at[key], **kwargs)[-1]
        *at, piece = convert(event, *running, **kwargs)
        if piece is not None:
            self._at[key] = at
        return at, piece

    def _unsent(self, key: Any, event: Any) -> Iterator[tuple[int, str]]:
        if (item := getattr(event, "item", None)) is not None:
            parts = [(n, part.text) for n, part in enumerate(item.content or ())]
        elif event.type.endswith(".delta"):
            parts = [(event.content_index, event.delta)]
        else:
            parts = [(event.content_index, event.text)]
        for part, text in parts:
            emitted = self._emitted.get((key, part), 0)
            if not event.type.endswith(".delta"):
                text = text[emitted:]
            if text:
                self._emitted[key, part] = emitted + len(text)
                yield part, text
