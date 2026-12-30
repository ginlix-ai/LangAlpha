"""Model resilience middleware: retry with backoff, model fallback, SSE signals.

Replaces the stock langchain ``ModelRetryMiddleware`` + ``ModelFallbackMiddleware``
pair so that:

- non-retryable errors (bad request / auth / unknown model, or a crash in
  parsing the response) skip straight to the next fallback model instead of
  burning retries on a call that cannot succeed,
- a context overflow moves on only to a fallback with a larger window, and
  otherwise goes up to compaction, the one thing that makes the request
  smaller, when the stack has compaction,
- a call the model's Fast or Flex speed has no room for, or keeps failing,
  moves to the same model at standard speed, and the turn stays there,
- every retry and fallback switch is emitted as a custom stream event
  (``model_retry`` / ``model_fallback``) for the client to render, and
- on total exhaustion the PRIMARY model's exception is re-raised with the full
  attempt trace attached, so the user sees the error for the model they
  configured rather than the last fallback's.
"""

from __future__ import annotations

import asyncio
import math
import random
import time
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, NoReturn

import structlog
from langchain.agents.middleware.types import (
    AgentMiddleware,
    ExtendedModelResponse,
    ModelCallResult,
    ModelRequest,
    ModelResponse,
)
from langchain_core.messages import AIMessage, AnyMessage
from langgraph.types import Command

from harness.agent.middleware.utils import run_ids
from harness.agent.middleware.thinking_binding import (
    UNSENT_THINKING_KEY,
    UnsentThinkingState,
    unsent_thinking,
    without_thinking,
)

from src.config.cli import stamp_cli_calls
from src.llms.error_classification import (
    UnfinishedReplyError,
    extract_status_code,
    is_context_overflow,
    is_cut_stream,
    is_mid_stream_error,
    is_retryable_error,
    is_stalled_stream,
    refuses_input,
)
from src.llms.client_copy import (
    at_standard_speed,
    client_speed,
    refuses_its_speed,
    speed_can_run_out,
    without_fast,
)
from src.llms.provider_errors import is_terminal_refusal, read_refusal
from src.llms.input_transformations import (
    BY_DESIGN_DROPS,
    INPUT_TRANSFORMATIONS,
    REPEATED,
    thinking_drops,
)
from src.llms.model_identity import (
    CATALOG_EFFORT_KEY,
    CATALOG_MODEL_KEY,
    FALLBACK_KEY,
    api_model_id,
    catalog_model,
    client_effort,
)
from src.llms.provider_compaction import is_compaction_request
from src.llms.reasoning_payload import (
    is_unfinished_reply,
    strip_all_reasoning,
    strip_reasoning_references,
)
from src.observability.langsmith_run import stamp_run

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

logger = structlog.get_logger(__name__)

# Attribute attached to the primary exception on total exhaustion. Read by the
# server's ``_build_error_event`` to enrich the SSE error payload with the
# primary model name and the per-model attempt trace.
RESILIENCE_TRACE_ATTR = "__model_resilience__"

_ERROR_SUMMARY_MAX_CHARS = 300

# Why a speed refuses a call it has no room for, whether its status says so or
# an error inside a stream it had opened. Standard speed has limits of its own,
# so a Fast call moves there at once rather than waiting out a retry. A Flex
# one waits its retries out first: it was picked to cost less, not to be soon.
_NO_ROOM = frozenset({"overloaded", "rate_limited"})

_as_sent: ContextVar[bool] = ContextVar("model_resilience_as_sent", default=False)
_fallback: ContextVar[Any] = ContextVar("model_resilience_fallback", default=None)


def answering_as_fallback() -> bool:
    """Whether the model call in progress is a fallback answering for the
    primary, whose state the thread goes back to: what the primary's
    reasoning is bound to stays as it was (``SystemPinMiddleware``)."""
    return _fallback.get() is not None


def answering_for() -> Any:
    """The primary model a fallback is answering for, or None when the call
    in progress is the primary's own."""
    return _fallback.get()


@contextmanager
def _answering(index: int, primary: Any) -> Iterator[None]:
    token = _fallback.set(primary if index > 0 else None)
    try:
        yield
    finally:
        _fallback.reset(token)

_STRIP_ERROR_MAX_CHARS = 1000


@contextmanager
def as_sent() -> Iterator[None]:
    """Model calls made inside go to the primary as sent, retried but never
    moved to a fallback or stripped of reasoning: for an answer only that
    model reading that request can give, such as a summary of what only its
    provider can read."""
    token = _as_sent.set(True)
    try:
        yield
    finally:
        _as_sent.reset(token)


def _last_message_id(request: ModelRequest) -> str | None:
    """The newest message of the state the call was made from."""
    state = getattr(request, "state", None)
    messages = state.get("messages") if isinstance(state, dict) else None
    return getattr(messages[-1], "id", None) if messages else None


def _stripped_ids(sent: list[AnyMessage], stripped: list[AnyMessage]) -> list[str]:
    """The ids of the messages in ``sent`` the strip changed or removed."""
    kept = {id(message) for message in stripped}
    return [m.id for m in sent if id(m) not in kept and getattr(m, "id", None)]


def _keep_unsent(request: ModelRequest) -> ModelRequest:
    """``request`` with the messages sent without their reasoning sent so
    again, where no compaction view already did it."""
    messages = without_thinking(request.messages, unsent_thinking(getattr(request, "state", None)))
    return request if messages is request.messages else request.override(messages=messages)


def _report_drops(response: ModelResponse, model: str, sent: list[AnyMessage]) -> None:
    """Log and stamp the earlier thinking the API dropped before answering.

    One line per answer with any, so a thread's count is a sum over its own
    log lines and runs, whichever worker served each call. A block dropped
    again because the request still sends it counts as ``repeated``, judged
    against the newest answer in ``sent`` that carries the list, so the sum
    counts each loss once.
    """
    earlier = next(
        (
            m
            for m in reversed(sent)
            if isinstance(m, AIMessage)
            and INPUT_TRANSFORMATIONS in (getattr(m, "response_metadata", None) or {})
        ),
        None,
    )
    for message in getattr(response, "result", None) or ():
        counts = thinking_drops(message, earlier)
        if not counts:
            continue
        log = logger.info if set(counts) <= BY_DESIGN_DROPS | {REPEATED} else logger.warning
        thread_id, agent = run_ids()
        log(
            "[ModelResilience] earlier thinking dropped by the provider",
            model=model,
            thread_id=thread_id,
            agent=agent,
            **counts,
        )
        stamp_run(thinking_dropped=counts)


def _refuse_unfinished(response: Any) -> None:
    """Raise for an answer whose stream ended before its response did, so the
    loop retries it rather than the thread keeping it (``is_unfinished_reply``)."""
    result = getattr(getattr(response, "model_response", response), "result", None)
    if any(is_unfinished_reply(message) for message in result or ()):
        raise UnfinishedReplyError("the stream ended before the response completed")


def _summarize_error(exc: BaseException) -> str:
    text = str(exc) or type(exc).__name__
    return text[:_ERROR_SUMMARY_MAX_CHARS]


def _moved(req: ModelRequest, client: Any) -> ModelRequest:
    """``req`` on ``client``, the same model off the speed it ran. A setting
    built from the client it leaves (``compaction_settings``) can hold that
    speed, and would outrank what the new client asks for."""
    body = (req.model_settings or {}).get("extra_body") or {}
    if "speed" not in body:
        return req.override(model=client)
    kept = {key: value for key, value in body.items() if key != "speed"}
    return req.override(model=client, model_settings={**req.model_settings, "extra_body": kept})


@dataclass(slots=True)
class _Recovery:
    """One more attempt on the same candidate: back off, send a fixed request,
    or leave its Fast or Flex speed.

    ``request`` set means the payload was repaired rather than merely retried,
    which the caller records so it only escalates once per candidate.
    ``slowed`` is the request at standard speed, which starts the candidate's
    attempts over.
    """

    delay: float = 0.0
    request: ModelRequest | None = None
    slowed: ModelRequest | None = None


def _stamped(model: Any, key: str) -> str | None:
    """A fact ``LLM.get_llm()`` stamped in a client's metadata: the namespace
    fallback names are in, or who pays (``billing_type``). None for an
    unstamped client."""
    metadata = getattr(model, "metadata", None)
    value = metadata.get(key) if isinstance(metadata, dict) else None
    return value if isinstance(value, str) and value else None


def _window(model: Any) -> int | None:
    """The context window a client's profile declares, None when it declares none."""
    profile = getattr(model, "profile", None)
    window = profile.get("max_input_tokens") if isinstance(profile, dict) else None
    return window if isinstance(window, int) and window > 0 else None


def _mark(response: ModelResponse, marks: dict[str, str]) -> None:
    for msg in getattr(response, "result", None) or ():
        if isinstance(msg, AIMessage):
            msg.response_metadata = {**(msg.response_metadata or {}), **marks}
            stamp_cli_calls(msg)


def _distinct(fallbacks: list[tuple[str, Any]], primary: str | None) -> list[tuple[str, Any]]:
    """``fallbacks`` without ``primary`` and without a name listed twice.

    Moving to the model that just failed re-sends the same request to it, so
    the "fallback" is one more identical attempt that fails the same way.
    """
    seen = {primary} if primary else set()
    distinct = []
    for name, client in fallbacks:
        if name not in seen:
            seen.add(name)
            distinct.append((name, client))
    return distinct


def build_fallback_pairs(config: Any) -> list[tuple[str, Any]]:
    """Resolve ``(display_name, client)`` pairs for the configured fallbacks.

    Prefers the pre-resolved OAuth/BYOK-aware clients (with the parallel names
    list kept aligned by ``_resolve_fallback_clients``); falls back to
    resolving names via the platform manifest. A name with no usable key is
    skipped, as the chat path does: a fallback that cannot run must not stop
    the graph from building for the primary.
    """
    clients = getattr(config, "fallback_llm_clients", None)
    if clients is not None:
        names = getattr(config, "fallback_llm_names", None)
        if names and len(names) == len(clients):
            return list(zip(names, clients))
        return [(api_model_id(client) or type(client).__name__, client) for client in clients]

    fallback_names = getattr(config.llm, "fallback", None) or []
    if not fallback_names:
        return []
    from src.llms import get_llm_by_type

    pairs = []
    for name in fallback_names:
        try:
            pairs.append((name, get_llm_by_type(name)))
        except Exception as e:
            logger.warning(
                "[ModelResilience] Skipping unusable fallback model",
                model=name,
                error=str(e),
            )
    return pairs


@dataclass
class _AttemptRecord:
    model: str
    exc: Exception
    status_code: int | None
    attempts: int


class ModelResilienceMiddleware(AgentMiddleware):
    """Retry + fallback across models with client-visible progress events.

    One instance is shared across the main and subagent stacks, so all loop
    state is call-local. The exception is ``_slowed``, the clients whose speed
    the turn has left: an instance serves one turn, and a speed that failed one
    call would fail the next. Kept per client, not per model, since a subagent
    may run the same model on settings of its own.
    """

    state_schema = UnsentThinkingState

    def __init__(
        self,
        *,
        primary_name: str,
        primary_client: Any | None = None,
        fallbacks: list[tuple[str, Any]] | None = None,
        max_retries: int = 3,
        backoff_factor: float = 2.0,
        initial_delay: float = 1.0,
        max_delay: float = 60.0,
        jitter: bool = True,
        compacts_overflow: bool = False,
        stands_alone: Callable[[Any], bool] | None = None,
    ) -> None:
        super().__init__()
        self.primary_name = primary_name
        self.primary_client = primary_client
        # Repeats only; the model a request targets is dropped per request,
        # as the instance is shared into subagents on other models.
        self.fallbacks = _distinct(list(fallbacks or []), None)
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.initial_delay = initial_delay
        self.max_delay = max_delay
        self.jitter = jitter
        # Whether a compaction middleware outside this one takes an overflow.
        # Without one, nothing would make the request smaller, so an overflow
        # moves down the chain like any other refusal, where a fallback with a
        # longer window may take it.
        self.compacts_overflow = compacts_overflow
        # Whether a call on this model may take no fallback at all, judged per
        # call since the instance serves subagents on other models too.
        self.stands_alone = stands_alone
        #: The client that ran out, held so its id stays its own, and the one
        #: its calls go to instead.
        self._slowed: dict[int, tuple[Any, Any]] = {}
        #: The same for the fallbacks of a main agent that has left its speed,
        #: which leave theirs unasked: the turn said it finishes at Standard. A
        #: subagent that takes one of them still has it. None until then.
        self._main_slowed: dict[int, tuple[Any, Any]] | None = None

    # ------------------------------------------------------------------
    # Helpers

    def _catalog_name(self, request: ModelRequest) -> str | None:
        """The catalog name of the model ``request`` targets, None for an
        unstamped client. The instance is shared into subagent stacks, so the
        configured name is claimed only for a request on the primary client;
        a subagent's own client names itself."""
        if self.primary_client is None or request.model is self.primary_client:
            return self.primary_name
        return catalog_model(request.model)

    def _primary_display_name(self, request: ModelRequest) -> str:
        return (
            self._catalog_name(request)
            or api_model_id(request.model)
            or type(request.model).__name__
        )

    def _calculate_delay(self, retry_number: int) -> float:
        # Local copy of langchain.agents.middleware._retry.calculate_delay
        # (private module — not imported to survive library refactors).
        if self.backoff_factor == 0.0:
            delay = self.initial_delay
        else:
            delay = self.initial_delay * (self.backoff_factor**retry_number)
        delay = min(delay, self.max_delay)
        if self.jitter and delay > 0:
            jitter_amount = delay * 0.25
            delay += random.uniform(-jitter_amount, jitter_amount)
            delay = max(0, delay)
        return delay

    @staticmethod
    def _emit(payload: dict[str, Any]) -> None:
        try:
            from langgraph.config import get_stream_writer

            writer = get_stream_writer()
            if writer is not None:
                writer(payload)
        except Exception:
            # Stream writer is unavailable outside a streaming graph run
            # (tests, sync invocations); resilience must not depend on it.
            logger.debug("[ModelResilience] stream_writer unavailable, skipping event")

    def _emit_retry(
        self,
        model: str,
        attempt: int,
        exc: Exception,
        status_code: int | None,
        delay: float,
    ) -> None:
        # ``attempt`` counts calls that have failed so far; the retry about to
        # happen is attempt + 1 of max_retries + 1 total.
        self._emit(
            {
                "type": "model_retry",
                "model": model,
                "attempt": attempt,
                "max_retries": self.max_retries,
                "error": _summarize_error(exc),
                "status_code": status_code,
                "delay_seconds": round(delay, 2),
            }
        )

    def _emit_fallback(
        self,
        record: _AttemptRecord,
        to_model: str,
        to_client: Any,
        request: ModelRequest,
        *,
        from_is_primary: bool,
        from_speed: str | None = None,
    ) -> None:
        # Unlike retries, fallbacks must survive replay: push_ui_message
        # dual-writes the record to the custom stream (live SSE) and the
        # checkpointed ``ui`` channel, which replay projects per turn. The
        # turn's records keep no step, so the record names the message the
        # call followed, which replay places the notice after.
        props = {
            "from_model": record.model,
            "to_model": to_model,
            "from_is_primary": from_is_primary,
            "error": _summarize_error(record.exc),
            "status_code": record.status_code,
            "attempts_on_from": record.attempts,
        }
        # The model did not change, only how fast it runs.
        if from_speed is not None:
            props["from_speed"], props["to_speed"] = from_speed, "standard"
        # A switch can change who pays, so the notice says who pays for the
        # model it moved to.
        if (paid_by := _stamped(to_client, "billing_type")) is not None:
            props["to_paid_by"] = paid_by
            # The provider the call went through. A model the user added on a
            # sign-in may share its name with another provider's model, so the
            # name alone does not say which plan pays.
            if (provider := _stamped(to_client, "pricing_provider")) is not None:
                props["to_provider"] = provider
        try:
            from langgraph.graph.ui import push_ui_message

            after = _last_message_id(request)
            push_ui_message(
                name="model_fallback",
                props=props,
                metadata={"after_message_id": after} if after else None,
            )
        except Exception:
            # Runtime context is unavailable outside a graph run (tests, sync
            # invocations); resilience must not depend on it.
            logger.debug("[ModelResilience] ui emit unavailable, skipping fallback event")

    def _raise_exhausted(
        self, records: list[_AttemptRecord], raised: Exception | None = None
    ) -> NoReturn:
        """Raise ``raised``, else the primary's error, with the attempt trace."""
        primary = records[0]
        exc = raised or primary.exc
        trace = {
            "model": primary.model,
            "attempted_models": [
                {
                    "model": r.model,
                    "error": _summarize_error(r.exc),
                    "status_code": r.status_code,
                    "attempts": r.attempts,
                }
                for r in records
            ],
        }
        try:
            setattr(exc, RESILIENCE_TRACE_ATTR, trace)
        except Exception:
            # Exceptions with __slots__ reject arbitrary attributes; the
            # primary error still surfaces, just without the trace.
            pass
        logger.warning(
            "[ModelResilience] All models exhausted"
            if raised is None
            else "[ModelResilience] Context overflow, left to compaction",
            primary_model=primary.model,
            attempted=[r.model for r in records],
        )
        raise exc

    def _at_open_speed(self, request: ModelRequest, target: ModelRequest, name: str) -> ModelRequest:
        """``target``, the call ``request`` makes to candidate ``name``, at the
        speed it may run. Fast is the main agent's alone: a subagent's own
        model comes off it, and so does a fallback it takes. Whoever runs one
        leaves the speed for the turn once a call on it failed."""
        client = target.model
        if (left := self._slowed.get(id(client))) is not None:
            return _moved(target, left[1])
        if not self._is_main(request):
            moved = without_fast(client)
        elif self._main_slowed is None:
            moved = None
        else:
            kept = self._main_slowed.setdefault(id(client), (client, at_standard_speed(client)))
            moved = kept[1]
        return target if moved is None else _moved(target, moved)

    def _is_main(self, request: ModelRequest) -> bool:
        return self.primary_client is None or request.model is self.primary_client

    def _leave_speed(
        self, record: _AttemptRecord, req: ModelRequest, slowed: ModelRequest,
        *, from_is_primary: bool, main: bool,
    ) -> None:
        """Keeps the rest of the turn off a speed that failed a call, and says
        so in the transcript, since the composer still shows the speed picked."""
        self._slowed[id(req.model)] = (req.model, slowed.model)
        if main and self._main_slowed is None:
            self._main_slowed = {}
        self._emit_fallback(
            record, record.model, slowed.model, req,
            from_is_primary=from_is_primary, from_speed=client_speed(req.model),
        )

    def _hands_up(self, exc: Exception) -> bool:
        return self.compacts_overflow and is_context_overflow(exc)

    def _raise_overflow(self, records: list[_AttemptRecord], exc: Exception) -> NoReturn:
        """Hand an overflow up to compaction, which sits outside this middleware.

        Reached once no fallback with a larger window is left: one no larger
        is sent the same history and refuses it the same way, so the compacted
        request is the one worth sending, and it comes back through here with
        the whole chain. The overflow is what is raised even when another
        candidate failed otherwise, since it is the failure the compaction can
        act on.
        """
        self._raise_exhausted(records, exc)

    @staticmethod
    def _worth_trying(
        request: ModelRequest, candidate: tuple[str, Any | None], refused_at: float | None
    ) -> bool:
        """Whether ``candidate`` may take a request a window of ``refused_at``
        refused as too long; every candidate may before any overflow. A window
        that is not declared is not known to be larger."""
        if refused_at is None:
            return True
        window = _window(request.model if candidate[1] is None else candidate[1])
        return window is not None and window > refused_at

    def _next_tried(
        self,
        request: ModelRequest,
        candidates: list[tuple[str, Any | None]],
        index: int,
        refused_at: float | None,
    ) -> int | None:
        return next(
            (
                j
                for j in range(index + 1, len(candidates))
                if self._worth_trying(request, candidates[j], refused_at)
            ),
            None,
        )

    def _candidates(self, request: ModelRequest) -> list[tuple[str, Any | None]]:
        primary = (self._primary_display_name(request), None)
        # A compaction request asks the primary's provider for its own
        # summary; another model would answer it as a turn, and the caller
        # has a summarizer of its own to fall back to.
        if is_compaction_request(request.model_settings) or _as_sent.get():
            return [primary]
        if self.stands_alone is not None and self.stands_alone(request.model):
            return [primary]
        # A subagent on its own model may be one of the fallbacks.
        target = self._catalog_name(request)
        return [primary, *self._on_its_payer(request.model, _distinct(self.fallbacks, target))]

    def _on_its_payer(
        self, model: Any, fallbacks: list[tuple[str, Any]]
    ) -> list[tuple[str, Any]]:
        """A call falls back only onto a model the same party pays for, and a
        call a subscription pays for falls back nowhere.

        The user's own key moves to another of their keys, our credits to
        another model on credits, never across, whoever saved the list: who
        pays for a turn stays what the user chose. The turn's list was built
        for the main model, so a subagent on another payer's model filters it
        too. A subscription (a ChatGPT or Grok sign-in, or Claude Code)
        answers for itself: its limit or outage ends the call with its own
        card, and the user picks the next model, as Claude Code's plan limit
        always has.
        """
        billing = _stamped(model, "billing_type")
        if billing == "oauth":
            return []
        if billing is None:
            return fallbacks
        return [(name, client) for name, client in fallbacks
                if _stamped(client, "billing_type") == billing]

    def _classify(self, exc: Exception) -> tuple[int | None, bool]:
        status = extract_status_code(exc)
        # A used-up plan or balance arrives as a 429 like any burst limit, but
        # no retry in the next seconds gets past it: move on to the fallback.
        return status, not is_terminal_refusal(exc) and is_retryable_error(exc, status)

    @staticmethod
    def _escalate_reasoning(
        request: ModelRequest, *, references_only: bool = False
    ) -> ModelRequest | None:
        """Rebuild the request without any reasoning payload.

        ``references_only`` answers a server that could not find an item the
        input names: only reasoning sent by id alone can be missing, so that is
        all it strips, and the rest of the history keeps its reasoning. With no
        such item it strips everything, as for a 400.

        ``None`` when there is nothing to strip, so the caller never spends a
        call re-sending an identical request. Retrying in place is safe: a
        request-validation 400 is raised while creating the stream, before any
        chunk is emitted or any token billed.

        Deliberately does *not* also disable thinking. Measured against
        api.anthropic.com across enabled, adaptive and interleaved modes:
        replaying an assistant turn whose thinking block was stripped is
        accepted while thinking is on. Disabling it would buy nothing and
        would mask genuine config 400s — ``max_tokens`` below
        ``thinking.budget_tokens`` succeeds once thinking is off, turning a
        surfaced error into a silently thinking-free answer.
        """
        messages = request.messages
        if references_only:
            messages = strip_reasoning_references(messages)
        if messages is request.messages:
            messages = strip_all_reasoning(messages)
        if messages is request.messages:
            return None
        return request.override(messages=messages)

    def _decide(
        self, exc: Exception, attempts: int, req: ModelRequest, *, escalated: bool
    ) -> tuple[int | None, _Recovery | None]:
        """What to do about a failed attempt, shared by the sync and async loops.

        ``None`` means give up on this candidate. A reasoning-payload 400 is the
        one non-retryable status worth another call: the provider rejected the
        history's reasoning blocks, and the same request without them can
        succeed. So is a 404 naming the request's ``input``, an item there the
        server does not hold, which strips only the reasoning sent by id.
        Detected structurally, the status plus "we did send reasoning", rather
        than by matching provider error prose, which drifts between API versions
        and fails silently when it does. The cost is
        one wasted call when an unrelated refusal coincides with reasoning in
        history, on a turn that is already failing anyway. An answer the strip
        bought is remembered for the thread, so the next call skips the wasted one.

        A mid-stream failure is excluded because that repair cannot apply to it.
        Stripping reasoning answers a request rejected during validation, before
        it ran; a provider that accepted the request, opened the stream and only
        then reported failure has already judged the payload fine, and re-sending
        bills the tokens it emitted a second time. Content rejected by an input
        filter is the case that made this concrete: every attempt is refused
        identically, so the call is pure latency before the fallback that works.

        A stream that went silent past its chunk bound gets one retry, not the
        full count, whether or not its first chunk had arrived: each attempt
        waits out the whole bound before failing, so the full count held one
        candidate for most of an hour before its fallback, and stalls seen in
        prod repeated at the same point on every attempt. A stream the server
        closed before its response finished gets one too: a cut that repeats on
        a fresh connection is the server's limit, and each attempt is billed.

        A context overflow gets nothing, with compaction or without: the same
        request is over the window on every attempt, with or without its
        reasoning, and a provider's summary read as its text instead is no
        smaller for certain. Whether the chain then moves on or hands it to
        compaction is the loop's call.

        A speed that fails for want of room, or for good, leaves the model at
        standard speed to try before another model is, and so does one the
        provider refuses by name. Any other refusal of the request or the
        account is not about speed, so it is no reason to.
        """
        status, retryable = self._classify(exc)
        if is_context_overflow(exc):
            return status, None
        missing_item = status == 404 and refuses_input(exc)
        retry = (
            retryable
            and attempts <= self.max_retries
            and not (attempts > 1 and (is_stalled_stream(exc) or is_cut_stream(exc)))
        )
        standard = at_standard_speed(req.model)
        if standard is not None:
            refusal = read_refusal(exc)
            unserved = refuses_its_speed(req.model, exc, status) and not missing_item
            full = (
                client_speed(req.model) == "fast"
                and refusal is not None and refusal.reason in _NO_ROOM
            )
            given_up = retryable and (full or not retry) and speed_can_run_out(req.model)
            if unserved or given_up:
                return status, _Recovery(slowed=_moved(req, standard))
        if retry:
            return status, _Recovery(delay=self._calculate_delay(attempts - 1))
        if (
            not escalated
            and (status == 400 or missing_item)
            and not is_mid_stream_error(exc)
            # A 400 that names the account (Anthropic's low credit balance,
            # DashScope's overdue account) refuses the stripped request too.
            and not is_terminal_refusal(exc)
            and not _as_sent.get()
        ):
            stripped = self._escalate_reasoning(req, references_only=missing_item)
            if stripped is not None:
                logger.warning(
                    "[ModelResilience] retrying without reasoning after a refused request",
                    status=status,
                    model=api_model_id(req.model) or type(req.model).__name__,
                    thread_id=run_ids()[0],
                    error=(str(exc) or type(exc).__name__)[:_STRIP_ERROR_MAX_CHARS],
                )
                return status, _Recovery(request=stripped)
        return status, None

    def _answered(
        self,
        response: ModelResponse,
        name: str,
        fallback: Any | None,
        request: ModelRequest,
        stripped: list[str],
    ) -> ModelCallResult:
        """The answer, stamped with the model that wrote it, and with the
        strip it took kept for the thread's later requests
        (``UnsentThinkingState``). Only the request's own model keeps one: a
        fallback refusing another model's reasoning says nothing about what
        the primary reads."""
        _report_drops(response, name, request.messages)
        if fallback is None:
            catalog, client = self._catalog_name(request), request.model
            marks = {}
        else:
            catalog, client = name, fallback
            marks = {FALLBACK_KEY: name}
        if catalog:
            marks[CATALOG_MODEL_KEY] = catalog
            if effort := client_effort(client):
                marks[CATALOG_EFFORT_KEY] = effort
        _mark(response, marks)
        if fallback is not None or not stripped:
            return response
        return ExtendedModelResponse(
            model_response=response, command=Command(update={UNSENT_THINKING_KEY: set(stripped)})
        )

    # ------------------------------------------------------------------
    # Hooks

    def wrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], ModelResponse],
    ) -> ModelCallResult:
        # Sync twin of awrap_model_call. Unused in production (the graph is
        # only driven async) — time.sleep here would stall an event loop.
        request = _keep_unsent(request)
        candidates = self._candidates(request)
        records: list[_AttemptRecord] = []
        # The largest window that refused the request as too long (infinite
        # when it declared none), and the refusal compaction is handed.
        refused_at: float | None = None
        overflow: Exception | None = None

        for index, (name, client) in enumerate(candidates):
            if not self._worth_trying(request, candidates[index], refused_at):
                continue
            target = request if client is None else request.override(model=client)
            req = self._at_open_speed(request, target, name)
            attempts = 0
            escalated = False
            stripped: list[str] = []
            while True:
                attempts += 1
                try:
                    with _answering(index, request.model):
                        response = handler(req)
                    _refuse_unfinished(response)
                    return self._answered(response, name, client, request, stripped)
                except Exception as exc:
                    status, recovery = self._decide(
                        exc, attempts, req, escalated=escalated
                    )
                    if recovery is None:
                        records.append(_AttemptRecord(name, exc, status, attempts))
                        if self._hands_up(exc):
                            overflow = exc
                            refused_at = max(refused_at or 0, _window(req.model) or math.inf)
                        break
                    if recovery.slowed is not None:
                        self._leave_speed(
                            _AttemptRecord(name, exc, status, attempts), req, recovery.slowed,
                            from_is_primary=index == 0, main=self._is_main(request),
                        )
                        req, attempts = recovery.slowed, 0
                        continue
                    self._emit_retry(name, attempts, exc, status, recovery.delay)
                    if recovery.request is not None:
                        stripped = _stripped_ids(req.messages, recovery.request.messages)
                        req, escalated = recovery.request, True
                    elif recovery.delay > 0:
                        time.sleep(recovery.delay)
                    continue
            following = self._next_tried(request, candidates, index, refused_at)
            if following is not None:
                to_model, to_client = candidates[following]
                self._emit_fallback(
                    records[-1],
                    to_model,
                    to_client,
                    request,
                    from_is_primary=index == 0,
                )

        if overflow is not None:
            self._raise_overflow(records, overflow)
        return self._raise_exhausted(records)

    async def awrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelCallResult:
        request = _keep_unsent(request)
        candidates = self._candidates(request)
        records: list[_AttemptRecord] = []
        # The largest window that refused the request as too long (infinite
        # when it declared none), and the refusal compaction is handed.
        refused_at: float | None = None
        overflow: Exception | None = None

        for index, (name, client) in enumerate(candidates):
            if not self._worth_trying(request, candidates[index], refused_at):
                continue
            target = request if client is None else request.override(model=client)
            req = self._at_open_speed(request, target, name)
            attempts = 0
            escalated = False
            stripped: list[str] = []
            while True:
                attempts += 1
                try:
                    with _answering(index, request.model):
                        response = await handler(req)
                    _refuse_unfinished(response)
                    return self._answered(response, name, client, request, stripped)
                except Exception as exc:
                    status, recovery = self._decide(
                        exc, attempts, req, escalated=escalated
                    )
                    if recovery is None:
                        records.append(_AttemptRecord(name, exc, status, attempts))
                        if self._hands_up(exc):
                            overflow = exc
                            refused_at = max(refused_at or 0, _window(req.model) or math.inf)
                        break
                    if recovery.slowed is not None:
                        self._leave_speed(
                            _AttemptRecord(name, exc, status, attempts), req, recovery.slowed,
                            from_is_primary=index == 0, main=self._is_main(request),
                        )
                        req, attempts = recovery.slowed, 0
                        continue
                    self._emit_retry(name, attempts, exc, status, recovery.delay)
                    if recovery.request is not None:
                        stripped = _stripped_ids(req.messages, recovery.request.messages)
                        req, escalated = recovery.request, True
                    elif recovery.delay > 0:
                        await asyncio.sleep(recovery.delay)
                    continue
            following = self._next_tried(request, candidates, index, refused_at)
            if following is not None:
                to_model, to_client = candidates[following]
                self._emit_fallback(
                    records[-1],
                    to_model,
                    to_client,
                    request,
                    from_is_primary=index == 0,
                )

        if overflow is not None:
            self._raise_overflow(records, overflow)
        return self._raise_exhausted(records)
