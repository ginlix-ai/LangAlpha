"""One hook into how langchain-openai converts a Responses stream.

Its converter drops event families it has no branch for, silently, in its final
``else``. It is a module global taking no provider argument, so it is wrapped
once here and each client that needs an event rescued brings its own
:data:`Rescue`, raised only while its own stream is advanced: raw reasoning for
``ChatDashScope`` and ``ChatResponses``, each beside its client.

Two things are handled for every Responses backend, since neither can mean
anything else: a ``response.failed`` or ``error`` event, whose code upstream does
not read, and a response whose ``output`` is null, which upstream iterates.
"""

from __future__ import annotations

import contextvars
import functools
import logging
from collections.abc import Callable
from typing import Any

from langchain_openai import ChatOpenAI
from pydantic import BaseModel

logger = logging.getLogger(__name__)

#: Converts one event in the hook's place. Called with the converter it wraps,
#: then that converter's own arguments: the event, the running content, output
#: and sub indexes, and keywords. Returns what the converter does, the indexes
#: and the chunk or None.
Rescue = Callable[..., tuple]

# Set only while a client's own Responses stream is being advanced, which is
# exactly the window in which upstream calls the converter.
_stream_rescue: contextvars.ContextVar[Rescue | None] = contextvars.ContextVar(
    "responses_stream_rescue", default=None
)

# The provider writes this text, and it lands in a log line and in an exception
# a user can see, so a newline in it would forge a second log entry.
_MAX_PROVIDER_TEXT = 500


def _one_line(value) -> str | None:
    if value is None:
        return None
    return str(value)[:_MAX_PROVIDER_TEXT].replace("\r", "\\r").replace("\n", "\\n")


class ScopedResponsesStream(ChatOpenAI):
    """ChatOpenAI that raises its :data:`Rescue` while upstream advances its own
    stream, the only handle the hook has for telling one client's stream apart
    from any other Responses stream in the process.

    The overrides hook ``_stream``/``_astream`` and not the ``*_responses`` pair
    those dispatch to, which would read as the tighter choice and is in fact
    dead code: ``ChatOpenAI._stream`` reaches the Responses body through
    ``super()``, so an override of it on a subclass is never consulted. Nothing
    reports that, the scope simply never rises, which is why a test drives a
    real stream and asserts the converter sees it rather than calling the
    overrides here.
    """

    def _new_rescue(self) -> Rescue | None:
        """The rescue for one stream. One that keeps a record is built fresh
        here, so item ids are never compared across streams."""
        raise NotImplementedError

    def _stream(self, *args, **kwargs):
        rescue = self._new_rescue()
        stream = iter(super()._stream(*args, **kwargs))
        try:
            while True:
                # Set around the resume and never held across the ``yield``: a
                # generator body runs in its caller's context, so a scope still
                # set at the yield would stay set for the caller, and the next
                # plain OpenAI stream opened in that same context would be read
                # as this client's.
                token = _stream_rescue.set(rescue)
                try:
                    chunk = next(stream)
                except StopIteration:
                    return
                finally:
                    _stream_rescue.reset(token)
                yield chunk
        finally:
            # Reached on an abandoned stream too, where it is what propagates
            # the close into upstream's ``with`` and releases the response. Looked
            # up rather than called, because upstream returns this as an
            # ``Iterator``, and only the generator it happens to be has a close.
            close = getattr(stream, "close", None)
            if close is not None:
                close()

    async def _astream(self, *args, **kwargs):
        rescue = self._new_rescue()
        stream = super()._astream(*args, **kwargs).__aiter__()
        try:
            while True:
                # Same window as the sync twin above, and for the same reason.
                token = _stream_rescue.set(rescue)
                try:
                    chunk = await stream.__anext__()
                except StopAsyncIteration:
                    return
                finally:
                    _stream_rescue.reset(token)
                yield chunk
        finally:
            aclose = getattr(stream, "aclose", None)
            if aclose is not None:
                await aclose()


class ResponsesStreamFailedError(RuntimeError):
    """A Responses stream ended in ``response.failed`` or ``error``, quoting the provider.

    ``status_code`` is what the adapter concluded the failure is, and it is
    read ahead of the message: ``src.llms.error_classification`` prefers this
    attribute and only falls back to regex-matching a bare 4xx/5xx out of the
    text. Leaving it ``None`` is therefore how an adapter says "I do not know",
    which restores exactly that older guess rather than asserting a wrong one.

    ``body`` is the error as the provider sent it, under the name the SDKs keep
    theirs, so a refusal reads the same as one sent before the stream opened: a
    plan's limit can share its code with a rate limit and differ by its type.
    """

    # Reported inside an established stream, so the model-resilience middleware
    # skips the reasoning-strip escalation: that repair answers a request being
    # rejected before it runs, which by definition is not what happened here.
    mid_stream = True

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        status_code: int | None = None,
        body: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.body = body
        self.status_code = status_code


# Message tokens that make a coarse ``server_error`` permanent. DashScope
# reports an input-filter block with the same code it uses for real transient
# faults, so the code alone would send a turn through the full retry ladder for
# a verdict that will never change.
_TERMINAL_SERVER_ERROR_TOKENS = ("DataInspectionFailed",)


# The statuses OpenAI sends the same codes with when it refuses before the stream
# opens. A code's meaning must never be decided by a number that happens to sit
# in its own message ("quota is 400 tokens").
_FAILURE_STATUSES: dict[str | None, int] = {
    "rate_limit_exceeded": 429,
    "slow_down": 503,
    "server_is_overloaded": 503,
    "model_not_found": 404,
}


def _status_for_failure_code(code: str | None, message: str) -> int | None:
    """What a failed stream's error code means as an HTTP status, or None if unknown.

    The codes are the ones observed from DashScope, but this decides for every
    Responses backend, because the failure it feeds is not scoped to one. That
    holds up rather than merely not having broken yet: ``InvalidParameter`` is
    DashScope's own spelling and is not in the OpenAI SDK's error vocabulary at
    all, ``server_error`` turns permanent only on prose no other provider
    writes, and OpenAI's own codes mean the same wherever they appear.

    Anything unrecognised returns None, which leaves the older message-regex
    guess in ``src.llms.error_classification`` exactly as it was.
    """
    if code == "InvalidParameter":
        return 400
    if code == "server_error":
        if any(token in message for token in _TERMINAL_SERVER_ERROR_TOKENS):
            return 400
        return None
    return _FAILURE_STATUSES.get(code)


def _field(value: Any, name: str) -> Any:
    """A field of a model, or of the plain dict the SDK hands over where it
    could not validate one."""
    return value.get(name) if isinstance(value, dict) else getattr(value, name, None)


def _raise_failed(event: Any) -> None:
    """Surface a mid-stream failure with its code and what that means.

    The OpenAI SDK only raises for a top-level ``error`` key. ``response.failed``
    nests its error under ``response`` and an ``error`` event is the error
    itself, so both arrive here intact. langchain-openai would raise a plain
    ``ValueError``, which carries neither a status nor that the request was
    accepted. The event type is the whole signal, so a missing payload still
    raises.
    """
    failed = _field(event, "type") == "response.failed"
    error = _field(_field(event, "response"), "error") if failed else event
    code = _one_line(_field(error, "code"))
    message = _one_line(_field(error, "message")) or "no reason given"
    logger.warning("Responses stream failed: %s: %s", code, message)
    raise ResponsesStreamFailedError(
        f"Responses stream failed ({code}): {message}",
        code=code,
        status_code=_status_for_failure_code(code, message),
        body=error.model_dump() if isinstance(error, BaseModel) else error,
    )


def _fill_null_output(response: Any) -> None:
    """Give a response an empty ``output`` where the backend sent null.

    The ChatGPT Codex backend does on a stream's closing event, and upstream
    iterates it, so the turn would die on its last event. Everything in it has
    already arrived item by item.
    """
    if response is None or _field(response, "output") is not None:
        return
    if isinstance(response, dict):
        response["output"] = []
    else:
        response.output = []


def install_responses_stream_hook() -> None:
    """Wrap langchain-openai's two readers of a Responses answer, once: the
    converter of a stream's events and the parser of a whole response."""
    try:
        import langchain_openai.chat_models.base as base

        convert = base._convert_responses_chunk_to_generation_chunk
        parse = base._construct_lc_result_from_responses_api
    except (ImportError, AttributeError):
        # langchain_openai internals moved. Degrade to no hook rather than
        # breaking module import, which would take down every OpenAI client.
        logger.warning(
            "Responses stream hook not installed: "
            "langchain_openai's Responses converter is gone; "
            "models that send raw reasoning will stream without it, and a "
            "failed Responses stream will not say what its error code means"
        )
        return

    if getattr(convert, "_is_patched", False):
        return

    warned_dropped = False

    def _hooked(event, *args, **kwargs):
        event_type = getattr(event, "type", None)
        if event_type in ("response.failed", "error"):
            _raise_failed(event)
        if event_type in ("response.completed", "response.incomplete"):
            _fill_null_output(getattr(event, "response", None))
        rescue = _stream_rescue.get()
        result = (
            convert(event, *args, **kwargs)
            if rescue is None
            else rescue(convert, event, *args, **kwargs)
        )
        if event_type == "response.reasoning_text.delta" and event.delta and result[-1] is None:
            # Dropped in silence otherwise, and the only symptom would be a
            # model that stopped showing its thinking. Once per process: this
            # is reached once per reasoning token.
            nonlocal warned_dropped
            if not warned_dropped:
                warned_dropped = True
                logger.warning(
                    "Dropping raw reasoning from a Responses backend whose client "
                    "does not read it. If this model should show its thinking, "
                    "declare raw_reasoning on its provider."
                )
        return result

    _hooked._is_patched = True
    base._convert_responses_chunk_to_generation_chunk = _hooked

    @functools.wraps(parse)
    def _parse(response, *args, **kwargs):
        _fill_null_output(response)
        return parse(response, *args, **kwargs)

    base._construct_lc_result_from_responses_api = _parse
