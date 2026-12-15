"""The model behind a turn's reply, shared by the live producer and replay."""

from collections.abc import Iterable
from typing import Any, NotRequired, TypedDict

from langchain_core.messages import AIMessage, ToolMessage

from src.llms.model_identity import CATALOG_EFFORT_KEY, CATALOG_MODEL_KEY, FALLBACK_KEY
from src.server.contracts.conversation_messages import MESSAGE_TOOL, marks_post
from src.server.utils.assistant_content import visible_ai_content


class ReplyModel(TypedDict):
    id: str
    effort: NotRequired[str]


def _model(name: Any, effort: Any) -> ReplyModel | None:
    if not isinstance(name, str) or not name:
        return None
    model: ReplyModel = {"id": name}
    if isinstance(effort, str) and effort:
        model["effort"] = effort
    return model


class AnswerModel:
    """Follow committed main-lane messages, never attempted fallback switches.

    A bot's last successful post is its reply even if it worked on afterwards.
    Otherwise use the last prose, ignoring tool-only steps and reasoning.
    """

    def __init__(self) -> None:
        self.reply: ReplyModel | None = None
        self._has_post = False
        self._sends: dict[str, ReplyModel | None] = {}
        self._streaming = False
        self._partial: ReplyModel | None = None

    def streamed_prose(
        self, message: AIMessage, metadata: dict[str, Any]
    ) -> dict[str, ReplyModel | None]:
        """Send the writer with the first visible text and each change of writer."""
        if self._has_post:
            return {}
        writer = self._writer(message) or _model(
            metadata.get("manifest_model"), metadata.get("reasoning_effort")
        )
        if self._streaming and writer == self._partial:
            return {}
        self._streaming = True
        self._partial = writer
        return {"reply_model": writer}

    @staticmethod
    def _writer(message: AIMessage) -> ReplyModel | None:
        # Before every answer carried a catalog stamp, only fallbacks named their writer.
        meta = message.response_metadata
        return _model(meta.get(CATALOG_MODEL_KEY) or meta.get(FALLBACK_KEY), meta.get(CATALOG_EFFORT_KEY))

    def settled_metadata(self, *, status: str) -> dict[str, ReplyModel | None]:
        # A null writer clears the tentative label on an unstamped partial.
        if self._streaming and status in ("cancelled", "error"):
            return {"reply_model": self._partial}
        return {"reply_model": self.reply} if self.reply else {}

    def observe(self, message: Any) -> None:
        if isinstance(message, ToolMessage):
            if message.tool_call_id not in self._sends:
                return
            sender = self._sends.pop(message.tool_call_id)
            if marks_post(message.artifact):
                self._has_post = True
                self._streaming = False
                self.reply = sender
        elif isinstance(message, AIMessage):
            model = self._writer(message)
            text, _, _ = visible_ai_content(message)
            if not self._has_post and text and text.strip():
                self.reply = model
                self._streaming = False
            for call in message.tool_calls:
                if call["name"] == MESSAGE_TOOL and (call_id := call.get("id")):
                    self._sends[call_id] = model


def reply_model_fields(
    row: dict[str, Any] | None, messages: Iterable[Any] = ()
) -> dict[str, ReplyModel | None]:
    """Trust the same settled writer as run_end. Only reconstruct older rows.

    A checkpoint may name a writer without its effort. The admitted effort
    belongs to that writer only if the same model started the run.
    """
    metadata = (row or {}).get("metadata")
    meta = metadata if isinstance(metadata, dict) else {}
    saved = meta.get("reply_model")
    # An explicit null clears a tentative label. Only absent fields need reconstruction.
    if saved is None and "reply_model" in meta:
        return {"reply_model": None}
    answer = _model(saved.get("id"), saved.get("effort")) if isinstance(saved, dict) else None
    if not answer and messages:
        tracker = AnswerModel()
        for message in messages:
            tracker.observe(message)
        answer = tracker.reply
    admitted = _model(meta.get("llm_model"), meta.get("reasoning_effort"))
    if answer and admitted and answer["id"] == admitted["id"]:
        answer = {**admitted, **answer}
    model = answer or admitted
    return {"reply_model": model} if model else {}
