"""Tool calls a model streams, named as they are written.

Every provider streams a call in pieces: its name and id once, then its
arguments as JSON text cut anywhere. LangChain's adapters hand each piece over
as a ``tool_call_chunks`` entry, whatever the wire shape (OpenAI Responses
items, Claude content blocks, Chat Completions deltas, Gemini parts). Each
piece goes to the client as it arrives, named, so the client can draw a call
being written. The finished calls go out from the message the model node
commits: that message is what the graph runs, so no join of the pieces here
can disagree with it, however the stream ended.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Hashable, NamedTuple

from langchain_core.messages import AIMessage
from langchain_core.messages.tool import ToolCallChunk


@dataclass
class _Due:
    message_id: str
    call_ids: set[str] = field(default_factory=set)
    # The message's finish, kept to go out after its calls.
    finish: Any = None


class Committed(NamedTuple):
    lane: str
    message_id: str
    # What ``finish`` kept, or None for a stream that named no finish.
    finish: Any


class StreamedToolCalls:
    """The calls each agent lane is writing, and the streamed message whose
    calls are still to come from its commit. A lane runs one model call at a
    time, so a message another left due in it died before a retry or a
    fallback, and never commits."""

    def __init__(self) -> None:
        # The call each index is writing, to name a piece that carries no
        # name: (message id, name, call id).
        self._writing: dict[tuple[str, Hashable], tuple[str, str | None, str | None]] = {}
        # Each lane's streamed message with a named call: its id, and its
        # calls' ids. A commit is found by either: OpenAI Responses streams a
        # call's pieces under LangChain's run id, and commits it under the
        # response's id, which only its first chunk carried.
        self._due: dict[str, _Due] = {}

    def add(self, lane: str, message_id: str, pieces: list[ToolCallChunk]) -> list[dict[str, Any]]:
        """Each of a chunk's pieces, named as its call."""
        named = [self._named(lane, message_id, piece) for piece in pieces]
        if any(piece["name"] for piece in named):
            due = self._due.get(lane)
            if due is None or due.message_id != message_id:
                due = self._due[lane] = _Due(message_id)
            due.call_ids.update(piece["id"] for piece in named if piece["id"])
        return named

    def _named(self, lane: str, message_id: str, piece: ToolCallChunk) -> dict[str, Any]:
        index = piece.get("index")
        key = (lane, 0 if index is None else index)
        name, call_id = piece.get("name"), piece.get("id")
        writing = self._writing.get(key)
        # Another message's call, or a new id at this index, is a new call.
        # A piece of the same call joins it as LangChain joins it into the
        # message the graph runs: its name runs on, its first id stays.
        if writing and writing[0] == message_id and not (call_id and writing[2] and call_id != writing[2]):
            name, call_id = (writing[1] or "") + (name or "") or None, writing[2] or call_id
        self._writing[key] = (message_id, name, call_id)
        return {"name": name, "args": piece.get("args") or "", "id": call_id, "index": index, "type": "tool_call_chunk"}

    def finish(self, lane: str, message_id: str, *, failed: bool, finish: Any) -> bool:
        """Close the lane's pieces. Whether the message ends in calls, and
        so keeps ``finish`` to go out after them, from its commit: a failed
        model call commits none, and a message that streamed none (a
        fallback's plain answer) leaves the dead one nothing to commit."""
        self._done_writing(lane)
        due = self._due.get(lane)
        if due is not None and (failed or due.message_id != message_id):
            del self._due[lane]
            return False
        if due is None:
            return False
        due.finish = finish
        return True

    def committed(self, message: AIMessage) -> Committed | None:
        """A committed message whose calls are due, once."""
        # A rejected call names its message as well as one the graph runs.
        call_ids = {call["id"] for call in [*message.tool_calls, *message.invalid_tool_calls] if call["id"]}
        # Its own id first: providers number call ids per message (call_0),
        # so two lanes can stream the same one.
        lane = next((lane for lane, due in self._due.items() if due.message_id == message.id), None)
        if lane is None:
            lane = next((lane for lane, due in self._due.items() if due.call_ids & call_ids), None)
        if lane is None:
            return None
        due = self._due.pop(lane)
        # Its pieces are done, though its stream may have named no finish.
        self._done_writing(lane)
        return Committed(lane, due.message_id, due.finish)

    def _done_writing(self, lane: str) -> None:
        for key in [key for key in self._writing if key[0] == lane]:
            del self._writing[key]
