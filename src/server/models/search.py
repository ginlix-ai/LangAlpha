"""Conversation search as the command palette reads it.

Every range is ``[start, end)`` in UTF-16 code units, the unit a JavaScript
string is indexed in, into the string beside it.
"""

from __future__ import annotations

from datetime import datetime
from typing import List, Literal, Optional

from pydantic import BaseModel


#: What was said where: a turn of a thread, what a background task of it
#: reported back, or a message or comment in a group chat.
Source = Literal["turn", "task", "post"]


class Author(BaseModel):
    """Someone other than the reader, or their bot in a group chat."""

    #: None for a person with no name.
    name: Optional[str] = None


class ThreadHit(BaseModel):
    thread_id: str
    #: The thread's title, or its first message (up to 120 characters) when
    #: it has none.
    title: str
    workspace_id: str
    workspace_name: str
    #: The automation that started the thread, if one did.
    automation_name: Optional[str] = None
    updated_at: datetime
    #: Pinned to the top of its workspace's threads.
    is_pinned: bool
    #: Whether the thread has a title of its own; ``title`` is otherwise its
    #: first message.
    has_title: bool
    #: Where the terms are in ``title``.
    match: List[List[int]]
    #: The thread's handle, None where threads have no handles.
    handle: Optional[str] = None
    #: The bot the thread belongs to, as the thread lists say it: its own
    #: conversation, or work it handed off. None on every other thread.
    bot_id: Optional[str] = None
    bot_role: Optional[Literal["conversation", "work"]] = None
    #: Archived threads are found too, after every live one.
    archived: bool = False


class TurnHit(BaseModel):
    """Something said in a thread. Hits holding the query's words as typed
    come first, then the newest; an archived thread's after the live ones'."""

    #: The thread it opens in. Searched for inside a fork, a turn the fork
    #: shows from its source is the fork's.
    thread_id: str
    #: A side chat's is its parent's, whose panel opens it.
    thread_title: str
    workspace_id: str
    workspace_name: str
    #: For a task, the turn that launched the run that reported; 0 for a post.
    turn_index: int
    #: Which side held every term: the one with the words as typed, else the
    #: user's message, preferred, or the agent's answer. A task's report and
    #: another's post are the agent's side; the reader's own post, the user's.
    side: Literal["user", "agent"]
    #: About 160 characters of that side around its first match, the words as
    #: typed before a lone one, cleaned of markdown, with ``…`` where text was
    #: cut away.
    snippet: str
    #: Where the terms are in ``snippet``.
    matches: List[List[int]]
    turn_at: datetime
    #: Whether the turn's thread is pinned to the top of its workspace.
    is_pinned: bool
    #: Whether the turn's thread has a title of its own; ``thread_title`` is
    #: otherwise its first message.
    has_title: bool
    #: The turn's thread's bot, as on ``ThreadHit``.
    bot_id: Optional[str] = None
    bot_role: Optional[Literal["conversation", "work"]] = None
    archived: bool = False
    source: Source = "turn"
    #: The message that says it, when it was sent while the turn was running:
    #: the ``request_key`` its bubble carries, or its place among the turn's
    #: that have none. None for the turn's own message and its answer.
    message_id: Optional[str] = None
    #: The task that reported, which ``/chat/t/{thread_id}/{task_id}`` opens,
    #: and its description.
    task_id: Optional[str] = None
    task_name: Optional[str] = None
    #: The group chat's message; for a comment, the message it sits under,
    #: whose comments hold it as ``comment_id``.
    post_id: Optional[str] = None
    comment_id: Optional[str] = None
    #: Who sent the message, or wrote the post, when it was not the reader.
    author: Optional[Author] = None
    #: The thread a side chat sits beside; None on every other thread.
    side_chat_of: Optional[str] = None


class FileHit(BaseModel):
    """A file in one of the user's workspaces, as its last backup holds it."""

    workspace_id: str
    workspace_name: str
    #: Relative to the workspace's folder.
    path: str
    name: str
    #: In bytes.
    size: int
    #: When the file last changed on its computer, else when it was backed up.
    modified_at: datetime
    #: Where the terms are in ``path``.
    match: List[List[int]]


class SearchCursors(BaseModel):
    #: Pass back with ``kinds`` set to that kind alone for the next page;
    #: None when the group has no more.
    threads: Optional[str] = None
    turns: Optional[str] = None
    files: Optional[str] = None


class SearchResponse(BaseModel):
    threads: List[ThreadHit]
    turns: List[TurnHit]
    #: Files whose name holds every term first, then those whose folders
    #: complete the match; newest first within each.
    files: List[FileHit]
    next_cursor: SearchCursors
    #: The kinds whose search took too long and came back empty; the others
    #: are whole. Every kind asked for timing out is a 503 instead.
    failed: List[Literal["threads", "turns", "files"]] = []
    #: The query searched in place of the one asked, which found nothing and
    #: had a word misspelt: what the hits hold, and what to send with a cursor.
    corrected: Optional[str] = None


class TurnPreview(BaseModel):
    thread_id: str
    title: str
    workspace_id: str
    workspace_name: str
    turn_index: int
    turn_at: datetime
    #: Each at most about 4000 characters, with ``…`` where text was cut: around
    #: the first match of the query given, else from the start. For a task,
    #: what it was asked and what it reported; for a post, the side it is on.
    user_text: str
    answer_text: str
    #: As on ``TurnHit``.
    source: Source = "turn"
    message_id: Optional[str] = None
    task_id: Optional[str] = None
    post_id: Optional[str] = None
    comment_id: Optional[str] = None
    author: Optional[Author] = None
