"""Per-token stream forwarding from a subagent's astream into its task streams."""

import time
from collections.abc import Mapping
from functools import lru_cache
from types import MappingProxyType
from typing import Any

import structlog
from langchain_core.messages import AIMessage, BaseMessage

from harness.agent.middleware.background_subagent.registry import (
    BackgroundTaskRegistry,
)
from harness.agent.middleware.background_subagent.outcomes import Outcome
from harness.agent.parts import AgentPart, merge_by_part
from harness.agent.parts import installed as installed_parts
from src.llms.content_utils import ReasoningSpacer
from src.llms.content_normalizer import normalize_text_content, thought_progress
from src.llms.reply_end import early_end

logger = structlog.get_logger(__name__)


# Custom-mode events forwarded from a subagent's astream as-is, keyed on
# ``type``. ``provenance`` is forwarded so a subagent's data-access records
# (web/file/MCP sources) reach the main turn; ``forward_custom`` stamps them
# with the ``task:{task_id}`` agent_id for correct subagent attribution.
_ALLOWED_CUSTOM_EVENT_TYPES = frozenset({"context_window", "provenance"})

# Artifacts forwarded from a subagent's astream, keyed on ``artifact_type``,
# with the payload keys each keeps; the installed parts add theirs. A
# file_operation is a path-only ping: the client only needs which path
# changed to refresh its file panel and memory views, and the written
# content would bloat the per-task buffer.
_OWN_FORWARDED_ARTIFACTS: Mapping[str, tuple[str, ...]] = MappingProxyType(
    {"file_operation": ("operation", "file_path", "sandbox_path", "error")}
)


@lru_cache(maxsize=8)
def _forwarded_artifacts(parts: tuple[AgentPart, ...]) -> Mapping[str, tuple[str, ...]]:
    # Keyed on the parts themselves: every forwarded event reads this, so a
    # process that installs once works it out once.
    added = merge_by_part(
        "forwarded artifact type",
        (
            (part.name, part.forwarded_artifacts())
            for part in parts
            if part.forwarded_artifacts is not None
        ),
        taken=dict.fromkeys(_OWN_FORWARDED_ARTIFACTS, "the agent"),
    )
    return MappingProxyType(
        {**_OWN_FORWARDED_ARTIFACTS, **{kind: tuple(keys) for kind, keys in added.items()}}
    )


def forwarded_artifacts() -> Mapping[str, tuple[str, ...]]:
    """The payload keys a subagent's lane keeps, by artifact type."""
    return _forwarded_artifacts(installed_parts())


class _SubagentTokenForwarder:
    """Forward per-token ``messages``-mode chunks from subagent.astream into
    captured-event records on the registry.

    Mirrors the main streaming handler's reasoning lifecycle: a ``start``
    reasoning_signal fires when a thought opens, ``complete`` fires on
    transition to text or a tool call, or on message_id change. Without this, the
    frontend's reasoning UI never opens (it gates on the start signal).

    Tool-call/tool-call-result events still come from the capture
    middleware in ``event_capture.py``: those are post-call discrete
    signals, not stream-able token deltas.
    """

    def __init__(
        self,
        registry: BackgroundTaskRegistry,
        tool_call_id: str,
        agent_id: str,
    ) -> None:
        self.registry = registry
        self.tool_call_id = tool_call_id
        self.agent_id = agent_id
        self._reasoning_active = False
        self._reasoning_tokens = 0
        # The last message seen writing a tool call.
        self._calling: str | None = None
        self._last_msg_id: str | None = None
        self._reasoning_spacer = ReasoningSpacer()
        # Whitespace-only reasoning deltas seen before the reasoning section
        # opened, held until visible reasoning follows.
        self._reasoning_whitespace_held = ""

    def _signal_record(self, msg_id: str, content: str, **data: Any) -> dict[str, Any]:
        return {
            "event": "message_chunk",
            "data": {
                "agent": self.agent_id,
                "id": msg_id,
                "role": "assistant",
                "content": content,
                "content_type": "reasoning_signal",
                **data,
            },
            "ts": time.time(),
        }

    def _chunk_record(
        self,
        msg_id: str,
        text: str,
        content_type: str,
        finish_reason: str | None = None,
    ) -> dict[str, Any]:
        return {
            "event": "message_chunk",
            "data": {
                "agent": self.agent_id,
                "id": msg_id,
                "role": "assistant",
                "content": text,
                "content_type": content_type,
                "finish_reason": finish_reason,
            },
            "ts": time.time(),
        }

    def _error_record(self, message: str, error_type: str) -> dict[str, Any]:
        return {
            "event": "error",
            "data": {
                "agent": self.agent_id,
                "message": message,
                "error_type": error_type,
            },
            "ts": time.time(),
        }

    async def forward(
        self,
        message_chunk: BaseMessage,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        # Drop tool-node inner LLM chunks (e.g. WebFetch's extraction model):
        # the tool's user-facing output arrives via the tool_call_result event
        # written separately by ``SubagentToolResultCaptureMiddleware`` (see
        # ``event_capture.py``). Forwarding the inner model's AI chunks would
        # leak the extraction prompt's CoT to the per-task channel.
        #
        # The caller at ``_arun_subagent_streaming`` only invokes ``forward``
        # for chunks streamed via ``stream_mode=["messages"]`` from inside the
        # subagent's own subgraph, whose ToolMessage returns land on the
        # separate event-capture path. So an unconditional drop on
        # ``langgraph_node == "tools"`` is correct here, where in
        # ``sse_producer`` it would clobber ToolMessage content.
        if metadata is not None and metadata.get("langgraph_node") == "tools":
            return
        # Only the subagent's own model output is prose. langchain answers a
        # malformed tool call from the model node itself, so that error
        # ToolMessage, and the RemoveMessage rewriting the history around it,
        # reach this stream tagged ``model``.
        if not isinstance(message_chunk, AIMessage):
            return

        msg_id = message_chunk.id or f"sg-{self.tool_call_id}"

        # A new assistant message begins a fresh reasoning stream — drop any
        # carried-over reasoning section / held whitespace so
        # the first chunk of the new message isn't falsely prefixed.
        if self._last_msg_id is not None and msg_id != self._last_msg_id:
            self._reasoning_spacer.reset()
            self._reasoning_whitespace_held = ""

        # Reasoning content can ride on either ``content`` or
        # ``additional_kwargs.reasoning[_content]`` depending on provider.
        text, content_type = normalize_text_content(message_chunk.content)
        reasoning_kw = (
            message_chunk.additional_kwargs.get("reasoning_content")
            or message_chunk.additional_kwargs.get("reasoning")
        )
        if reasoning_kw and not text:
            r_text, _ = normalize_text_content(reasoning_kw)
            if r_text:
                text = r_text
                content_type = "reasoning"

        # New message id with reasoning still active → close out the old one.
        if (
            self._last_msg_id is not None
            and msg_id != self._last_msg_id
            and self._reasoning_active
        ):
            await self._close_reasoning(self._last_msg_id)

        progress = thought_progress(message_chunk.content)
        if progress is not None:
            if progress.silent and not self._reasoning_active:
                await self._open_reasoning(msg_id)
            if progress.tokens and self._reasoning_active:
                self._reasoning_tokens += progress.tokens
                await self.registry.append_captured_event(
                    self.tool_call_id,
                    self._signal_record(msg_id, "progress", tokens=self._reasoning_tokens),
                )

        # Whitespace alone never opens a reasoning section (the client would
        # render an empty thought), but it is still text: hold it until visible
        # reasoning follows, and drop it if the reply turns to text instead.
        if text:
            held, self._reasoning_whitespace_held = self._reasoning_whitespace_held, ""
            if content_type == "reasoning":
                text = held + text
                if not self._reasoning_active and not text.strip():
                    self._reasoning_whitespace_held = text
                    text = None

        if text and content_type:
            # Inline reasoning lifecycle — start on first reasoning chunk,
            # complete on transition to text.
            if content_type == "reasoning" and not self._reasoning_active:
                await self._open_reasoning(msg_id)
            elif content_type == "text" and self._reasoning_active:
                await self._close_reasoning(msg_id)

            if content_type == "reasoning":
                text = self._reasoning_spacer.space(message_chunk.content, text)

            await self.registry.append_captured_event(
                self.tool_call_id,
                self._chunk_record(msg_id, text, content_type),
            )

        if getattr(message_chunk, "tool_call_chunks", None) or getattr(message_chunk, "tool_calls", None):
            self._calling = msg_id
            if self._reasoning_active:
                await self._close_reasoning(msg_id)

        # A reply that stopped short says so on its card, until the task writes
        # on. One with a call always does: its result says it did not run.
        if (end := early_end(message_chunk.response_metadata)) and self._calling != msg_id:
            if self._reasoning_active:
                await self._close_reasoning(msg_id)
            await self.registry.append_captured_event(
                self.tool_call_id, self._chunk_record(msg_id, "", "text", finish_reason=end)
            )

        self._last_msg_id = msg_id

    async def _open_reasoning(self, msg_id: str) -> None:
        self._reasoning_active, self._reasoning_tokens = True, 0
        await self.registry.append_captured_event(
            self.tool_call_id, self._signal_record(msg_id, "start")
        )

    async def _close_reasoning(self, msg_id: str) -> None:
        self._reasoning_active = False
        self._reasoning_spacer.reset()
        await self.registry.append_captured_event(
            self.tool_call_id, self._signal_record(msg_id, "complete")
        )

    async def forward_custom(self, data: Any) -> None:
        """Forward a whitelisted ``custom``-mode event to the per-task buffer.

        Only the shapes ``_ALLOWED_CUSTOM_EVENT_TYPES`` and
        ``forwarded_artifacts()`` name pass, each stamped with the
        stable ``task:{task_id}`` agent_id so the per-task consumer and
        frontend can route it. Everything else (show_widget and the like)
        drops: it would bloat the per-task buffer and Redis stream, and a
        payload with ``type: "message_chunk"`` would spoof a real subagent SSE
        event on the frontend.
        """
        if not isinstance(data, dict):
            return
        kind = data.get("artifact_type")
        forwarded = forwarded_artifacts()
        if isinstance(kind, str) and kind in forwarded:
            payload = data.get("payload")
            if not isinstance(payload, dict):
                payload = {}
            event = "artifact"
            body = {
                "artifact_type": kind,
                "artifact_id": data.get("artifact_id"),
                "agent": self.agent_id,
                "timestamp": data.get("timestamp"),
                "status": data.get("status"),
                "payload": {
                    k: payload[k]
                    for k in forwarded[kind]
                    if k in payload
                },
            }
        elif (event := data.get("type")) in _ALLOWED_CUSTOM_EVENT_TYPES:
            # Nothing shows a subagent's summary count, so the buffer never
            # keeps it.
            if data.get("action") == "summary_progress":
                return
            body = {k: v for k, v in data.items() if k != "type"}
            body["agent"] = self.agent_id
        else:
            return
        await self.registry.append_captured_event(
            self.tool_call_id, {"event": event, "data": body, "ts": time.time()}
        )

    async def forward_error(self, exc: BaseException) -> None:
        """Spill an ``error`` SSE record so per-task SSE consumers can
        distinguish a crashed subagent from a clean completion.

        Without this, both success and failure terminate the per-task stream
        with only the ``subagent_stream_end`` sentinel — leaving downstream
        trackers (the channel gateway's Slack/Discord/Feishu task tracker, the
        web frontend) unable to surface failure to the user.

        Best-effort: failures here are absorbed so they cannot mask the
        original exception, which is always re-raised by the caller.
        """
        try:
            await self.registry.append_captured_event(
                self.tool_call_id,
                self._error_record(
                    str(exc) or repr(exc), Outcome.from_exception(exc).error_type
                ),
            )
        except Exception:
            logger.warning(
                "subagent_error_event_write_failed",
                tool_call_id=self.tool_call_id,
                exc_info=True,
            )

    async def finalize(self) -> None:
        """Close any still-open reasoning lifecycle at astream-loop exit.

        The stream-end sentinel is NOT written here: content spills XADD with
        explicit ``{seq}-0`` ids and Redis rejects ids behind the sentinel's
        auto-generated (timestamp) id, so anything appended after the sentinel
        is silently lost. The run wrapper's terminal sequence
        (``_run_background_task``'s finally) writes it after the terminal meta
        and the unconsumed-steering sweep, keeping it the stream's last record.
        """
        if self._reasoning_active and self._last_msg_id is not None:
            await self.registry.append_captured_event(
                self.tool_call_id,
                self._signal_record(self._last_msg_id, "complete"),
            )
            self._reasoning_active = False

