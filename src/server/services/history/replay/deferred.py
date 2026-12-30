"""A settled task's transcript, left off the replay until a reader opens it.

A subagent's frames are most of a research thread's replay, and the thread
shows only a row for each: how many calls it made, what they cost, and the
line it closed on. ``defer_task_frames`` leaves the transcript frames of
settled tasks out of a finished page, with one ``task_frames_omitted`` frame
for each task a turn ran in their place, and ``read_task_frames`` answers
exactly the frames left out. Both read the turn's own replay lines, so a task
opened later draws as it would have drawn whole.

The page is chosen, by turns and by bytes, before anything is left out, so it
holds the same turns either way. A running task keeps its frames: its reader
joins them to the live stream.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

from src.server.database.conversation.replay_rows import ThreadRows
from src.server.services.history.replay.borrowed import ThreadPage, read_thread_page
from src.server.services.history.replay.lines import FLAG_TASK, Line, line_of
from src.server.services.history.task_status import TERMINAL_TASK_STATUSES

# The row reads the first line of prose out of this, cut to its own width.
_CLOSING_TEXT_CHARS = 2000


def _is_transcript(event: str, data: dict[str, Any]) -> bool:
    """Whether the frame is only the opened task's to show. The thread itself
    reads the rest: a turn's sources, a workflow's progress, the tokens."""
    if event in ("provenance", "workflow_lifecycle"):
        return False
    return not (event == "context_window" and data.get("action") == "token_usage")


def _transcript_frames(lines: list[Line]) -> Iterator[tuple[int, str, dict[str, Any]]]:
    """Each task transcript frame's index in ``lines``, its lane and its data."""
    for i, line in enumerate(lines):
        # Most lines are the main agent's, and are not decoded to learn it.
        if '"agent": "task:' not in line.data_json:
            continue
        data = json.loads(line.data_json)
        agent = data.get("agent")
        if (
            isinstance(agent, str)
            and agent.startswith("task:")
            and data.get("turn_index") is not None
            and _is_transcript(line.event, data)
        ):
            yield i, agent, data


@dataclass
class _Omitted:
    """What the thread shows of the frames left out."""

    call_ids: set[str] = field(default_factory=set)
    #: The prose since the run's last tool call.
    closing: list[str] = field(default_factory=list)
    frames: int = 0

    def add(self, event: str, data: dict[str, Any]) -> None:
        self.frames += 1
        if event == "tool_calls":
            self.call_ids.update(
                str(call["id"]) for call in data.get("tool_calls") or [] if call.get("id")
            )
            self.closing.clear()
        elif event in ("user_message", "steering_delivered"):
            # Another run of the task opens here, or an instruction the run
            # answers in a message of its own.
            self.closing.clear()
        elif (
            event == "message_chunk"
            and data.get("role") == "assistant"
            and data.get("content_type") == "text"
            and isinstance(data.get("content"), str)
        ):
            self.closing.append(data["content"])

    def line(self, agent: str, data: dict[str, Any]) -> Line:
        return line_of(
            {
                "event": "task_frames_omitted",
                "data": {
                    "agent": agent,
                    "thread_id": data.get("thread_id"),
                    "turn_index": data["turn_index"],
                    "response_id": data.get("response_id"),
                    # What a read back must hold: fewer, or another response's,
                    # is not the transcript this frame stands for.
                    "frame_count": self.frames,
                    "tool_call_count": len(self.call_ids),
                    "closing_text": "".join(self.closing).strip()[:_CLOSING_TEXT_CHARS],
                },
            }
        )


def _settled_lanes(lines: list[Line]) -> set[str]:
    """The lanes of tasks the page's cards were stamped settled. A card whose
    status could not be read settles nothing."""
    settled: set[str] = set()
    for line in lines:
        if FLAG_TASK not in line.flags:
            continue
        payload = json.loads(line.data_json).get("payload") or {}
        if payload.get("status") in TERMINAL_TASK_STATUSES:
            settled.add(f"task:{payload.get('task_id')}")
    return settled


def _without_settled(lines: list[Line]) -> list[Line]:
    settled = _settled_lanes(lines)
    if not settled:
        return lines
    left_out: set[int] = set()
    # Keyed by turn as well: a page of older turns may hold the task's other
    # runs, and each is read back by the turn that ran it.
    omitted: dict[tuple[Any, str], tuple[int, dict[str, Any], _Omitted]] = {}
    for i, agent, data in _transcript_frames(lines):
        if agent not in settled:
            continue
        left_out.add(i)
        key = (data["turn_index"], agent)
        if key not in omitted:
            omitted[key] = (i, data, _Omitted())
        omitted[key][2].add(lines[i].event, data)
    # Each stands where its first frame did.
    stand_ins = {
        i: seen.line(agent, data) for (_, agent), (i, data, seen) in omitted.items()
    }
    return [
        stand_ins.get(i, line)
        for i, line in enumerate(lines)
        if i in stand_ins or i not in left_out
    ]


def defer_task_frames(page: ThreadPage) -> list[Line]:
    """The finished page in wire order, without its settled tasks'
    transcripts."""
    for part in page.parts:
        part.lines = _without_settled(part.lines)
    return page.lines()


async def read_task_frames(
    rows: ThreadRows, viewer: str, task_id: str, turn_index: int
) -> list[dict[str, Any]]:
    """The transcript frames the replay of ``turn_index`` holds for a task."""
    page = await read_thread_page(rows, viewer, before_turn=turn_index + 1, limit=1)
    # As the replay sent it: a line may still need its sender named.
    await page.finish()
    lane = f"task:{task_id}"
    # A turn no checkpoint covers joins the page of the one before it.
    return [
        {"event": part.lines[i].event, "data": data}
        for part in page.parts
        for i, agent, data in _transcript_frames(part.lines)
        if agent == lane and data["turn_index"] == turn_index
    ]
